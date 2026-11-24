//! The usenet half of the control API: providers pushed by the parent, NZBs imported on
//! the request's thread, and their files served.

use super::api::{Failure, json, param, parse};
use super::streams::Streams;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use stream::{Reply, Request};
use torrent_engine::torrent::url::percent_decode;
use usenet_engine::usenet::fetch::ProviderConfig;
use usenet_engine::usenet::import::{Listed, Listing};
use usenet_engine::usenet::layout::Layout;
use usenet_engine::usenet::nzb::{ContentHash, Nzb};
use usenet_engine::usenet::read::Check;
use usenet_engine::{Added, Engine, Error, Opened, WINDOW};

#[derive(Default)]
pub struct Usenet {
    running: Mutex<Option<Running>>,
    releases: Mutex<HashMap<ContentHash, Arc<Held>>>,
    pub streams: Streams<(ContentHash, String)>,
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
    window: u32,
}

impl Usenet {
    pub fn route(&self, request: &Request, parts: &[&str], query: &str) -> Result<Reply, Failure> {
        match (request.method.as_str(), parts) {
            ("PUT", ["config"]) => {
                self.configure(parse(&request.body)?)?;
                Ok(json(200, &()))
            }
            ("POST", ["releases"]) => {
                let password = param(query, "password").map(|p| decode(p, true)).filter(|p| !p.is_empty());
                let (hash, held) = self.add(&request.body, password)?;
                Ok(json(200, &describe(hash, &held)))
            }
            ("GET", ["releases", hash]) => {
                let hash = release_hash(hash)?;
                let held = self.held(hash)?;
                Ok(json(200, &describe(hash, &held)))
            }
            ("DELETE", ["releases", hash]) => {
                let hash = release_hash(hash)?;
                self.streams.close(|(h, _)| *h == hash);
                self.releases.lock().unwrap().remove(&hash);
                if let Ok((engine, _)) = self.engine() {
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
                let shared = self.streams.get(key, || {
                    let (name, layout, checks) = file.ok_or(Failure(409, "the stream just closed".into()))?;
                    let mut stream = held.release.stream(name, layout, checks);
                    stream.set_window(held.window);
                    Ok::<Box<dyn stream::Source>, Failure>(Box::new(stream))
                })?;
                Ok(Reply::Source(shared))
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
        let engine = Engine::start(providers, options).map_err(|e| Failure(500, e.to_string()))?;
        *running = Some(Running {
            engine: Arc::new(engine),
            config,
        });
        Ok(())
    }

    fn engine(&self) -> Result<(Arc<Engine>, u32), Failure> {
        let running = self.running.lock().unwrap();
        let running = running.as_ref().ok_or(Failure(409, "no usenet configuration".into()))?;
        Ok((running.engine.clone(), running.config.prefetch_segments.unwrap_or(WINDOW)))
    }

    /// Imports an NZB, or answers with the release already imported with that password.
    fn add(&self, body: &[u8], password: Option<String>) -> Result<(ContentHash, Arc<Held>), Failure> {
        let (engine, window) = self.engine()?;
        let nzb = Nzb::parse(body).map_err(|e| Failure::bad(&e.to_string()))?;
        let hash = nzb.hash;
        if let Some(held) = self.releases.lock().unwrap().get(&hash).filter(|h| h.password == password) {
            return Ok((hash, held.clone()));
        }
        let added = engine.add(nzb, body, password.as_deref()).map_err(failure)?;
        Ok((hash, self.hold(&engine, added, window)?))
    }

    /// A release in memory, or kept by the engine from before.
    fn held(&self, hash: ContentHash) -> Result<Arc<Held>, Failure> {
        if let Some(held) = self.releases.lock().unwrap().get(&hash) {
            return Ok(held.clone());
        }
        let (engine, window) = self.engine()?;
        let added = engine.stored(hash).map_err(failure)?.ok_or(Failure(404, "release not added".into()))?;
        self.hold(&engine, added, window)
    }

    fn hold(&self, engine: &Arc<Engine>, added: Added, window: u32) -> Result<Arc<Held>, Failure> {
        let hash = added.hash;
        let held = Arc::new(Held {
            password: added.release.keys().password().map(str::to_string),
            listing: added.listing,
            took: added.took,
            kept: added.kept,
            release: engine.open(added.release),
            window,
        });
        // A configuration change while importing stopped the engine this was opened on.
        let current = self.running.lock().unwrap().as_ref().is_some_and(|r| Arc::ptr_eq(&r.engine, engine));
        if !current {
            return Err(Failure(409, "the usenet configuration changed during the import".into()));
        }
        // Streams of the import with another password.
        self.streams.close(|(h, _)| *h == hash);
        self.releases.lock().unwrap().insert(hash, held.clone());
        Ok(held)
    }
}

impl Held {
    /// A posted file by its index, or a file inside an archive by its path.
    fn file(&self, selector: &str) -> Result<(String, Layout, Vec<Check>), Failure> {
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
            let name = f.name.as_deref().map_or_else(|| format!("file{index}"), short);
            return Ok((name, Layout::posted(f.index, size), Vec::new()));
        }
        let inner = self
            .listing
            .files
            .iter()
            .flat_map(|f| &f.inner)
            .find(|i| i.path == selector && i.streamable());
        match inner.and_then(|i| Some((short(&i.path), i.layout.clone()?, i.checks.clone()))) {
            Some(file) => Ok(file),
            None => Err(Failure(404, "no such file".into())),
        }
    }
}

/// A posted file served as it is: not an archive's.
fn servable(f: &Listed) -> bool {
    f.inner.is_empty() && f.error.is_none()
}

fn describe(hash: ContentHash, held: &Held) -> Value {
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
    json!({
        "hash": hash.to_string(),
        "importMs": held.took.as_millis() as u64,
        "kept": held.kept,
        "streamable": listing.streamable,
        "dead": listing.dead,
        "unavailable": listing.unavailable,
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
