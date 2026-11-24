//! The usenet half of the control API: providers pushed by the parent, NZBs imported on
//! the request's thread, and their files served.

use super::api::{Failure, json, param, parse};
use super::streams::Streams;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex, Weak};
use std::thread;
use std::time::Duration;
use stream::{Reply, Request};
use torrent_engine::torrent::url::percent_decode;
use usenet_engine::usenet::fetch::ProviderConfig;
use usenet_engine::usenet::filetype::FileType;
use usenet_engine::usenet::holes::{Kind, Runs, Verdict};
use usenet_engine::usenet::import::{Listed, Listing};
use usenet_engine::usenet::layout::Layout;
use usenet_engine::usenet::nzb::{ContentHash, Nzb};
use usenet_engine::usenet::read::Check;
use usenet_engine::{Added, Engine, Error, Event, Opened, WINDOW};

#[derive(Default)]
pub struct Usenet {
    running: Mutex<Option<Running>>,
    releases: Mutex<HashMap<ContentHash, Arc<Held>>>,
    pub streams: Streams<(ContentHash, String)>,
    health: Arc<Mutex<HashMap<ContentHash, Health>>>,
}

/// What playing a release has found missing.
#[derive(Default)]
struct Health {
    verdict: Option<Verdict>,
    why: Option<&'static str>,
    /// Articles gone on every provider, kept with the release.
    missing: Runs,
    /// Articles lost another way, which a later provider may have.
    lost: u32,
}

struct Running {
    engine: Arc<Engine>,
    config: Config,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Config {
    providers: Vec<Provider>,
    /// Bytes for articles in flight and in memory.
    memory: Option<usize>,
    /// Articles a stream's read-ahead may keep in flight.
    prefetch_segments: Option<u32>,
    /// Seconds a player may take no bytes before its connection is dropped, for every
    /// stream served; zero for never.
    stream_idle_timeout: Option<u64>,
    /// Rewrite a Matroska file's lost bytes as Void elements; on when not given.
    matroska_hole_fill: Option<bool>,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Provider {
    id: String,
    host: String,
    port: u16,
    #[serde(default)]
    tls: bool,
    #[serde(default)]
    tls_skip_verify: bool,
    user: Option<String>,
    pass: Option<String>,
    connections: usize,
    /// Lower goes first; the list's order when not given.
    priority: Option<i32>,
    #[serde(default)]
    backup: bool,
    /// Commands in flight per connection.
    pipeline: Option<usize>,
}

/// An imported release in memory, until it is deleted or the configuration changes.
struct Held {
    listing: Listing,
    took: Duration,
    kept: bool,
    password: Option<String>,
    release: Arc<Opened>,
}

impl Usenet {
    pub fn route(&self, request: &Request, parts: &[&str], query: &str) -> Result<Reply, Failure> {
        match (request.method.as_str(), parts) {
            ("PUT", ["config"]) => {
                self.configure(parse(&request.body)?)?;
                Ok(json(200, &()))
            }
            ("GET", ["stats"]) => {
                let engine = self.engine()?;
                let providers: Vec<Value> = engine
                    .counters()
                    .map_err(failure)?
                    .into_iter()
                    .map(|(id, c)| {
                        json!({
                            "id": id,
                            "articles": c.articles,
                            "bytes": c.bytes,
                            "missing": c.missing,
                            "undecodable": c.undecodable,
                            "errors": c.errors,
                        })
                    })
                    .collect();
                let memory = engine.memory();
                Ok(json(
                    200,
                    &json!({
                        "memory": { "held": memory.held(), "budget": memory.budget() },
                        "releases": self.releases.lock().unwrap().len(),
                        "streams": self.streams.count(),
                        "providers": providers,
                    }),
                ))
            }
            ("POST", ["releases"]) => {
                let password = param(query, "password").map(|p| decode(p, true)).filter(|p| !p.is_empty());
                let (hash, held) = self.add(&request.body, password)?;
                Ok(json(200, &describe(hash, &held, self.health.lock().unwrap().get(&hash))))
            }
            ("GET", ["releases", hash]) => {
                let hash = release_hash(hash)?;
                let held = self.held(hash)?;
                Ok(json(200, &describe(hash, &held, self.health.lock().unwrap().get(&hash))))
            }
            ("DELETE", ["releases", hash]) => {
                let hash = release_hash(hash)?;
                self.health.lock().unwrap().remove(&hash);
                self.streams.close(|(h, _)| *h == hash);
                self.releases.lock().unwrap().remove(&hash);
                if let Ok(engine) = self.engine() {
                    engine.forget(hash);
                }
                Ok(json(200, &()))
            }
            ("GET" | "HEAD", ["releases", hash, "files", selector]) => {
                let hash = release_hash(hash)?;
                let held = self.held(hash)?;
                let key = (hash, decode(selector, false));
                // Found before the streams are locked: finding a file may fetch its size.
                let file = match self.streams.find(&key) {
                    Some(_) => None,
                    None => Some(held.file(&key.1)?),
                };
                let (window, fill) = self.stream_settings();
                let shared = self.streams.get(key, || {
                    let file = file.ok_or(Failure(409, "the stream just closed".into()))?;
                    let mut stream = held.release.stream(file.name, file.layout, file.checks);
                    stream.set_window(window);
                    if fill && file.matroska {
                        stream.fill_matroska();
                    }
                    Ok::<Box<dyn stream::Source>, Failure>(Box::new(stream))
                })?;
                Ok(Reply::Source(shared))
            }
            ("POST", ["releases", hash, "files", selector, "warm"]) => {
                let held = self.held(release_hash(hash)?)?;
                held.release.warm(held.file(&decode(selector, false))?.layout);
                Ok(json(200, &()))
            }
            _ => Err(Failure(404, "no such endpoint".into())),
        }
    }

    pub fn stop(&self) {
        self.streams.clear();
        self.releases.lock().unwrap().clear();
        self.running.lock().unwrap().take();
    }

    fn configure(&self, config: Config) -> Result<(), Failure> {
        if let Some(seconds) = config.stream_idle_timeout {
            stream::set_stall(Duration::from_secs(seconds));
        }
        let mut running = self.running.lock().unwrap();
        if let Some(running) = running.as_mut()
            && running.config.providers == config.providers
            && running.config.memory == config.memory
        {
            running.config = config;
            return Ok(());
        }
        // A change restarts the engine: its pools can't be swapped in place yet.
        self.streams.clear();
        self.releases.lock().unwrap().clear();
        running.take();
        let providers = config
            .providers
            .iter()
            .enumerate()
            .map(|(i, p)| ProviderConfig {
                id: p.id.clone(),
                host: p.host.clone(),
                port: p.port,
                tls: p.tls,
                tls_skip_verify: p.tls_skip_verify,
                user: p.user.clone(),
                pass: p.pass.clone(),
                connections: p.connections,
                priority: p.priority.unwrap_or(i as i32),
                backup: p.backup,
                pipeline: p.pipeline.unwrap_or(1),
            })
            .collect();
        let mut options = crate::usenet::options().map_err(|e| Failure(500, e.to_string()))?;
        if let Some(memory) = config.memory {
            options.memory = memory;
        }
        let engine = Arc::new(Engine::start(providers, options).map_err(|e| Failure(500, e.to_string()))?);
        if let Some(events) = engine.take_events() {
            let (health, engine) = (self.health.clone(), Arc::downgrade(&engine));
            let watching = thread::Builder::new()
                .name("usenet-events".into())
                .spawn(move || watch(events, &health, &engine));
            if let Err(e) = watching {
                log::warn!("no thread for the usenet engine's events: {e}");
            }
        }
        *running = Some(Running { engine, config });
        Ok(())
    }

    fn engine(&self) -> Result<Arc<Engine>, Failure> {
        let running = self.running.lock().unwrap();
        let running = running.as_ref().ok_or(Failure(409, "no usenet configuration".into()))?;
        Ok(running.engine.clone())
    }

    /// The read-ahead window, and whether Matroska damage is rewritten, for new streams.
    fn stream_settings(&self) -> (u32, bool) {
        let running = self.running.lock().unwrap();
        let config = running.as_ref().map(|r| &r.config);
        (
            config.and_then(|c| c.prefetch_segments).unwrap_or(WINDOW),
            config.and_then(|c| c.matroska_hole_fill).unwrap_or(true),
        )
    }

    /// Imports an NZB, or answers with the release already imported with that password.
    fn add(&self, body: &[u8], password: Option<String>) -> Result<(ContentHash, Arc<Held>), Failure> {
        let engine = self.engine()?;
        let nzb = Nzb::parse(body).map_err(|e| Failure::bad(&e.to_string()))?;
        let hash = nzb.hash;
        if let Some(held) = self.releases.lock().unwrap().get(&hash).filter(|h| h.password == password) {
            return Ok((hash, held.clone()));
        }
        let added = engine.add(nzb, body, password.as_deref()).map_err(failure)?;
        Ok((hash, self.hold(&engine, added)?))
    }

    /// A release in memory, or kept by the engine from before.
    fn held(&self, hash: ContentHash) -> Result<Arc<Held>, Failure> {
        if let Some(held) = self.releases.lock().unwrap().get(&hash) {
            return Ok(held.clone());
        }
        let engine = self.engine()?;
        let added = engine.stored(hash).map_err(failure)?.ok_or(Failure(404, "release not added".into()))?;
        self.hold(&engine, added)
    }

    fn hold(&self, engine: &Arc<Engine>, added: Added) -> Result<Arc<Held>, Failure> {
        let hash = added.hash;
        self.health.lock().unwrap().entry(hash).or_default().missing = Runs::from(&added.release.holes);
        let held = Arc::new(Held {
            password: added.release.keys().password().map(str::to_string),
            listing: added.listing,
            took: added.took,
            kept: added.kept,
            release: engine.open(added.release),
        });
        // A configuration change while importing stopped the engine this was opened on.
        let current = self.running.lock().unwrap().as_ref().is_some_and(|r| Arc::ptr_eq(&r.engine, engine));
        if !current {
            return Err(Failure(409, "the usenet configuration changed during the import".into()));
        }
        // Streams of the import with another password.
        self.streams.close(|(h, _)| *h == hash);
        self.releases.lock().unwrap().insert(hash, held.clone());
        if let Some(layout) = held.best() {
            held.release.warm(layout);
        }
        Ok(held)
    }
}

impl Held {
    /// The file a player will ask for when there is no choosing: the one playable file
    /// that isn't dwarfed by it, as a sample is. A season pack's episode is warmed when its
    /// stream is minted instead.
    fn best(&self) -> Option<Layout> {
        let files = &self.listing.files;
        let plain = files
            .iter()
            .filter(|f| servable(f) && f.exact && f.kind.is_media() && f.kind.streamable)
            .map(|f| (f.size, Some(Layout::posted(f.index, f.size))));
        let inner = files
            .iter()
            .flat_map(|f| &f.inner)
            .filter(|i| i.streamable() && i.kind.is_media())
            .map(|i| (i.size, i.layout.clone()));
        let playable: Vec<(u64, Option<Layout>)> = plain.chain(inner).collect();
        let largest = playable.iter().map(|(size, _)| *size).max()?;
        let mut rivals = playable.into_iter().filter(|(size, _)| size * 4 >= largest);
        match (rivals.next(), rivals.next()) {
            (Some((_, only)), None) => only,
            _ => None,
        }
    }

    /// A posted file by its index, or a file inside an archive by its path.
    fn file(&self, selector: &str) -> Result<File, Failure> {
        let matroska = |kind: &FileType| kind.format.as_deref() == Some("matroska");
        if let Ok(index) = selector.parse::<u32>()
            && let Some(f) = self.listing.files.iter().find(|f| f.index == index && servable(f))
        {
            let size = match f.exact {
                true => f.size,
                false => match self.release.posted_size(index).map_err(failure)? {
                    Some(size) => size,
                    None => return Err(Failure(409, "no article shows the file's size".into())),
                },
            };
            return Ok(File {
                name: f.name.as_deref().map_or_else(|| format!("file{index}"), short),
                layout: Layout::posted(f.index, size),
                checks: Vec::new(),
                matroska: matroska(&f.kind),
            });
        }
        let inner = self
            .listing
            .files
            .iter()
            .flat_map(|f| &f.inner)
            .find(|i| i.path == selector && i.streamable());
        let file = inner.and_then(|i| {
            Some(File {
                name: short(&i.path),
                layout: i.layout.clone()?,
                checks: i.checks.clone(),
                matroska: matroska(&i.kind),
            })
        });
        file.ok_or(Failure(404, "no such file".into()))
    }
}

/// A file of a release, as a stream of it needs.
struct File {
    name: String,
    layout: Layout,
    checks: Vec<Check>,
    matroska: bool,
}

/// Gathers what the engine reports about each release, keeping missing articles with it.
fn watch(events: Receiver<Event>, health: &Mutex<HashMap<ContentHash, Health>>, engine: &Weak<Engine>) {
    for event in events {
        let Event::Hole { release, file, segment, kind, failed } = event;
        let mut all = health.lock().unwrap();
        let h = all.entry(release).or_default();
        h.verdict = match failed {
            Some(_) => Some(Verdict::Failed),
            None => h.verdict.or(Some(Verdict::Degraded)),
        };
        h.why = h.why.or(failed);
        if kind != Kind::Missing {
            h.lost += 1;
            continue;
        }
        let before = h.missing.total();
        h.missing.add(file, segment, 1);
        if h.missing.total() != before {
            let runs = h.missing.runs().to_vec();
            drop(all);
            if let Some(engine) = engine.upgrade() {
                engine.keep_holes(release, &runs);
            }
        }
    }
}

/// A posted file served as it is: not an archive's.
fn servable(f: &Listed) -> bool {
    f.inner.is_empty() && f.error.is_none()
}

fn describe(hash: ContentHash, held: &Held, health: Option<&Health>) -> Value {
    let listing = &held.listing;
    let files: Vec<Value> = listing
        .files
        .iter()
        .map(|f| {
            let inner: Vec<Value> = f
                .inner
                .iter()
                .map(|i| {
                    json!({
                        "path": i.path,
                        "size": i.size,
                        "category": format!("{:?}", i.kind.category).to_lowercase(),
                        "format": i.kind.format,
                        "reason": i.reason.map(|r| r.as_str()),
                        "selector": (i.streamable() && i.layout.is_some()).then_some(&i.path),
                    })
                })
                .collect();
            json!({
                "index": f.index,
                "name": f.name,
                "size": f.size,
                "exact": f.exact,
                "category": format!("{:?}", f.kind.category).to_lowercase(),
                "format": f.kind.format,
                "error": f.error,
                "selector": servable(f).then(|| f.index.to_string()),
                "inner": inner,
            })
        })
        .collect();
    let damage = health.map(|h| {
        json!({
            "verdict": h.verdict,
            "why": h.why,
            "holes": h.missing.runs().iter().map(|r| [r.file, r.start, r.count]).collect::<Vec<_>>(),
            "lost": h.lost,
        })
    });
    json!({
        "hash": hash.to_string(),
        "importMs": held.took.as_millis() as u64,
        "kept": held.kept,
        "streamable": listing.streamable,
        "dead": listing.dead,
        "unavailable": listing.unavailable,
        "damage": damage,
        "files": files,
    })
}

fn failure(e: Error) -> Failure {
    let status = match e {
        Error::Nzb(_) => 400,
        Error::Fetch(_) => 502,
        Error::TimedOut => 504,
        Error::Stopped => 503,
    };
    Failure(status, e.to_string())
}

fn release_hash(text: &str) -> Result<ContentHash, Failure> {
    text.parse().map_err(|_| Failure::bad("bad release hash"))
}

/// `plus` reads `+` as a space, as a query does and a path doesn't.
fn decode(text: &str, plus: bool) -> String {
    String::from_utf8_lossy(&percent_decode(text, plus)).into_owned()
}

fn short(path: &str) -> String {
    path.rsplit(['/', '\\']).next().unwrap_or(path).to_string()
}
