//! The usenet half of the control API: providers pushed by the parent, NZBs imported on
//! the request's thread, and their files served.

mod config;
mod files;
mod health;
mod providers;
mod repairs;

use super::api::{Failure, archive_params, decode, json, param, parse};
use config::Config;
use files::{describe, file_stream};
use health::{Health, Notify, Repairing, Watcher};
use repairs::Repairs;
use super::streams::{Shared, Streams};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::mpsc::Receiver;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::thread;
use std::time::{Duration, Instant};
use stream::{Reply, Request};
use usenet_engine::usenet::fetch::ProviderConfig;
use usenet_engine::usenet::census::Snapshot;
use usenet_engine::usenet::holes::{Kind, Run, Runs, Verdict};
use usenet_engine::usenet::import::{Discs, Listing};
use usenet_engine::usenet::nzb::{ContentHash, Nzb};
use usenet_engine::repair::{Progress, Repaired, Stage};
use usenet_engine::{Added, Engine, Error, Event, Opened, WINDOW};

type Releases = Arc<Mutex<HashMap<ContentHash, Arc<Held>>>>;
type Healths = Arc<Mutex<HashMap<ContentHash, Health>>>;

/// How long a release nothing streams or checks stays in memory. A request after that
/// reads it back from the engine's store, or, with none, answers that it isn't added.
const IDLE_RELEASE: Duration = Duration::from_secs(5 * 60);

#[derive(Default)]
pub struct Usenet {
    running: Mutex<Option<Running>>,
    releases: Releases,
    pub streams: Arc<Streams<(ContentHash, String)>>,
    health: Healths,
    notify: OnceLock<Notify>,
    auto_repair: Arc<AtomicBool>,
    /// The last count of the kept releases' bytes, which takes a walk of their folders.
    kept: Mutex<Option<(Instant, (u64, u64))>>,
}

/// How long a count of the kept releases' bytes stands.
const KEPT_COUNTED: Duration = Duration::from_secs(60);

struct Running {
    engine: Arc<Engine>,
    config: Config,
    repairs: Repairs,
}

/// An imported release in memory, while it is used.
struct Held {
    listing: Listing,
    took: Duration,
    kept: bool,
    password: Option<String>,
    release: Arc<Opened>,
    used: Mutex<Instant>,
}

impl Held {
    fn touch(self: &Arc<Self>) -> Arc<Self> {
        *self.used.lock().unwrap() = Instant::now();
        self.clone()
    }
}

impl Usenet {
    pub fn route(&self, request: &Request, parts: &[&str], query: &str) -> Result<Reply, Failure> {
        match (request.method.as_str(), parts) {
            ("PUT", ["config"]) => {
                self.configure(parse(&request.body)?)?;
                Ok(json(200, &()))
            }
            ("DELETE", ["config"]) => {
                self.stop();
                Ok(json(200, &()))
            }
            // A provider as given, saved or not; neither touches the running engine.
            ("POST", ["providers", "test"]) => Ok(json(200, &providers::test(&parse(&request.body)?))),
            ("POST", ["providers", "speedtest"]) => Ok(json(200, &providers::speed_test(parse(&request.body)?)?)),
            ("GET", ["stats"]) => {
                let engine = self.engine()?;
                let (status, caching) = engine.status().map_err(failure)?;
                let providers: Vec<Value> = status
                    .into_iter()
                    .map(|p| {
                        let c = p.counters;
                        json!({
                            "id": p.id,
                            "state": p.state,
                            "open": p.open,
                            "ready": p.ready,
                            "working": p.working,
                            "allowed": p.allowed,
                            "busy": p.busy,
                            "queued": p.queued,
                            "tripped": p.tripped,
                            "rate": p.rate,
                            "lastDialError": p.last_dial_error,
                            "dialFailedMsAgo": p.dial_failed_ago.map(|d| d.as_millis() as u64),
                            "signedInMsAgo": p.signed_in_ago.map(|d| d.as_millis() as u64),
                            "articles": c.articles,
                            "bytes": c.bytes,
                            "missing": c.missing,
                            "undecodable": c.undecodable,
                            "errors": c.errors,
                            "zeroed": c.zeroed,
                            "busyMs": c.busy_ms,
                            "fetchMs": c.fetch_ms,
                            "ttfbMs": c.ttfb_ms,
                            "ttfbSamples": c.ttfb_samples,
                        })
                    })
                    .collect();
                let memory = engine.memory();
                Ok(json(
                    200,
                    &json!({
                        "memory": { "held": memory.held(), "budget": memory.budget() },
                        "cache": {
                            "memoryHits": caching.memory_hits,
                            "diskHits": caching.disk_hits,
                            "misses": caching.misses,
                            "diskBytes": caching.disk_bytes,
                            "diskArticles": caching.disk_articles,
                        },
                        "releases": self.releases.lock().unwrap().len(),
                        "streams": self.streams.count(),
                        "providers": providers,
                    }),
                ))
            }
            ("GET", ["disk"]) => {
                let engine = self.engine()?;
                let (_, caching) = engine.status().map_err(failure)?;
                let (nzbs, rebuilt) = {
                    let mut kept = self.kept.lock().unwrap();
                    match *kept {
                        Some((at, counted)) if at.elapsed() < KEPT_COUNTED => counted,
                        _ => {
                            let counted = engine.kept_bytes();
                            *kept = Some((Instant::now(), counted));
                            counted
                        }
                    }
                };
                Ok(json(200, &json!({ "cache": caching.disk_bytes, "nzbs": nzbs, "rebuilt": rebuilt })))
            }
            // What an NZB holds, without importing it; `keep=1` keeps it too.
            ("POST", ["identify"]) => {
                let nzb = Nzb::parse(&request.body).map_err(|e| Failure::bad(&e.to_string()))?;
                if param(query, "keep") == Some("1") {
                    self.engine()?.keep_nzb(&nzb, &request.body).map_err(|e| Failure(500, e.to_string()))?;
                }
                Ok(json(200, &identity(&nzb)))
            }
            ("POST", ["releases"]) => {
                let password = param(query, "password").map(|p| decode(p, true)).filter(|p| !p.is_empty());
                let (hash, held) = self.add(&request.body, password)?;
                Ok(json(200, &self.describe(hash, &held)))
            }
            ("GET", ["releases", hash]) => {
                let hash = release_hash(hash)?;
                let held = self.held(hash)?;
                Ok(json(200, &self.describe(hash, &held)))
            }
            ("DELETE", ["releases", hash]) => {
                let hash = release_hash(hash)?;
                if let Some(r) = self.health.lock().unwrap().remove(&hash).and_then(|h| h.repair) {
                    r.stop.store(true, Ordering::Relaxed);
                }
                self.streams.close(|(h, _)| *h == hash);
                self.releases.lock().unwrap().remove(&hash);
                if let Ok(engine) = self.engine() {
                    engine.forget(hash);
                }
                Ok(json(200, &()))
            }
            ("GET", ["releases", hash, "nzb"]) => {
                let nzb = self
                    .engine()?
                    .kept_nzb(release_hash(hash)?)
                    .map_err(|e| Failure(500, e.to_string()))?
                    .ok_or(Failure(404, "release not kept".into()))?;
                Ok(Reply::Body {
                    status: 200,
                    content_type: "application/x-nzb",
                    body: nzb,
                })
            }
            ("GET" | "HEAD", ["releases", hash, "files", selector]) => {
                let hash = release_hash(hash)?;
                let held = self.held(hash)?;
                let key = (hash, decode(selector, false));
                Ok(Reply::Source(file_stream(&self.streams, &held, key, self.stream_settings())?))
            }
            ("GET" | "HEAD", ["releases", hash, "archive"]) => {
                let hash = release_hash(hash)?;
                Ok(Reply::Source(Arc::new(self.archive(hash, query)?)))
            }
            // Rebuilds the release's lost articles from its PAR2 set, after any queued before.
            ("POST", ["releases", hash, "repair"]) => {
                let hash = release_hash(hash)?;
                self.held(hash)?;
                let repairs = self.running.lock().unwrap().as_ref().map(|r| r.repairs.clone());
                let repairs = repairs.ok_or(Failure(409, "no usenet configuration".into()))?;
                let queued = repairs.queue(hash, self.health.lock().unwrap().entry(hash).or_default());
                Ok(json(202, &json!({ "queued": queued })))
            }
            // Checks the release's articles again, all or `samples` of them.
            ("POST", ["releases", hash, "check"]) => {
                let hash = release_hash(hash)?;
                let held = self.held(hash)?;
                let samples = param(query, "samples").and_then(|s| s.parse().ok());
                let engine = self.engine()?;
                let mut health = self.health.lock().unwrap();
                let h = health.entry(hash).or_default();
                if let Some((running, _)) = h.census.take() {
                    engine.cancel_census(running);
                }
                h.census = Some((engine.census(&held.release, held.listing.targets(), samples), samples.is_some()));
                Ok(json(202, &()))
            }
            ("POST", ["releases", hash, "files", selector, "warm"]) => {
                let held = self.held(release_hash(hash)?)?;
                held.release.warm(held.file(&decode(selector, false))?.layout);
                Ok(json(200, &()))
            }
            _ => Err(Failure(404, "no such endpoint".into())),
        }
    }

    /// Where changes to releases' standing go, for engines started from now on.
    pub fn notify_with(&self, notify: Notify) {
        let _ = self.notify.set(notify);
    }

    /// Closes the streams nothing reads, then lets go of the releases nothing uses.
    pub fn sweep(&self) {
        self.streams.sweep();
        let health = self.health.lock().unwrap();
        self.releases.lock().unwrap().retain(|hash, held| {
            // Held by a request, a stream, or a census reading through the release.
            Arc::strong_count(held) > 1
                || Arc::strong_count(&held.release) > 1
                || health.get(hash).is_some_and(|h| h.census.is_some())
                || held.used.lock().unwrap().elapsed() < IDLE_RELEASE
        });
    }

    pub fn stop(&self) {
        self.streams.clear();
        self.releases.lock().unwrap().clear();
        self.running.lock().unwrap().take();
    }

    fn engine(&self) -> Result<Arc<Engine>, Failure> {
        let running = self.running.lock().unwrap();
        let running = running.as_ref().ok_or(Failure(409, "no usenet configuration".into()))?;
        Ok(running.engine.clone())
    }

    fn describe(&self, hash: ContentHash, held: &Held) -> Value {
        let running = self.health.lock().unwrap().get(&hash).and_then(|h| h.census.map(|(id, _)| id));
        // Asked of the reactor without the health lock, which its events thread takes.
        let progress = running
            .and_then(|id| self.engine().ok()?.census_snapshot(id))
            .map(|(s, _)| (s.sampled, s.total));
        describe(hash, held, self.health.lock().unwrap().get(&hash), progress)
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

    fn discs(&self) -> Discs {
        self.running.lock().unwrap().as_ref().map(|r| r.config.discs).unwrap_or_default()
    }

    /// Imports an NZB, or answers with the release already imported with that password.
    fn add(&self, body: &[u8], password: Option<String>) -> Result<(ContentHash, Arc<Held>), Failure> {
        let engine = self.engine()?;
        let nzb = Nzb::parse(body).map_err(|e| Failure::bad(&e.to_string()))?;
        let hash = nzb.hash;
        if let Some(held) = self.releases.lock().unwrap().get(&hash).filter(|h| h.password == password) {
            return Ok((hash, held.touch()));
        }
        let added = engine.add(nzb, body, password.as_deref(), self.discs()).map_err(failure)?;
        match added.kept {
            true => log::debug!("release {hash} read back from disk"),
            false => log::info!("release {hash} imported in {} ms", added.took.as_millis()),
        }
        Ok((hash, self.hold(&engine, added)?))
    }

    /// A release in memory, or kept by the engine from before.
    fn held(&self, hash: ContentHash) -> Result<Arc<Held>, Failure> {
        if let Some(held) = self.releases.lock().unwrap().get(&hash) {
            return Ok(held.touch());
        }
        let engine = self.engine()?;
        let added = engine.stored(hash, self.discs()).map_err(failure)?.ok_or(Failure(404, "release not added".into()))?;
        self.hold(&engine, added)
    }

    fn hold(&self, engine: &Arc<Engine>, added: Added) -> Result<Arc<Held>, Failure> {
        let hash = added.hash;
        let spot = self.running.lock().unwrap().as_ref().is_some_and(|r| r.config.spot_checks());
        {
            let mut health = self.health.lock().unwrap();
            let h = health.entry(hash).or_default();
            h.missing = Runs::from(&added.release.holes);
            if let Some(id) = added.census {
                h.census = Some((id, spot));
            }
        }
        let held = Arc::new(Held {
            password: added.release.keys().password().map(str::to_string),
            listing: added.listing,
            took: added.took,
            kept: added.kept,
            release: engine.open(added.release),
            used: Mutex::new(Instant::now()),
        });
        // A configuration change while importing stopped the engine this was opened on.
        let current = self.running.lock().unwrap().as_ref().is_some_and(|r| Arc::ptr_eq(&r.engine, engine));
        if !current {
            return Err(Failure(409, "the usenet configuration changed during the import".into()));
        }
        let kept = {
            let mut releases = self.releases.lock().unwrap();
            match releases.get(&hash) {
                // Another request read it back first: one copy in the reactor.
                Some(other) if other.password == held.password => other.touch(),
                other => {
                    // Streams of the import with another password.
                    if other.is_some() {
                        self.streams.close(|(h, _)| *h == hash);
                    }
                    releases.insert(hash, held.clone());
                    held.clone()
                }
            }
        };
        if let Some(id) = added.census {
            engine.census_reads(id, &kept.release);
        }
        if !Arc::ptr_eq(&kept, &held) {
            return Ok(kept);
        }
        // A season pack's episode is warmed when its stream is minted instead.
        if let Some(file) = usenet_engine::files::best(&held.listing).and_then(|s| held.file(&s).ok()) {
            held.release.warm(file.layout);
        }
        Ok(held)
    }
}

fn failure(e: Error) -> Failure {
    let status = match e {
        Error::Nzb(_) => 400,
        Error::Fetch(_) => 502,
        Error::NoSize => 409,
        Error::TimedOut => 504,
        Error::Stopped => 503,
    };
    Failure(status, e.to_string())
}

fn release_hash(text: &str) -> Result<ContentHash, Failure> {
    text.parse().map_err(|_| Failure::bad("bad release hash"))
}

fn identity(nzb: &Nzb) -> Value {
    let meta: serde_json::Map<String, Value> = nzb.meta.iter().map(|(k, v)| (k.clone(), v.as_str().into())).collect();
    json!({
        "hash": nzb.hash.to_string(),
        "meta": meta,
        "files": nzb.files.len(),
        "name": nzb.files.first().and_then(|f| f.name.as_deref()),
        "posted": nzb.files.iter().filter_map(|f| f.date).filter(|&d| d > 0).min(),
    })
}
