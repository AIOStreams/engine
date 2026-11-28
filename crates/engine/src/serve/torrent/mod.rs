//! The torrent half of the control API: the configuration the parent pushes, and the
//! torrents it adds, streams, keeps and scrapes.

mod config;

use super::api::{Failure, archive_params, json, param, parse};
use super::streams::{Shared, Streams};
use config::Config;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use stream::{Entry, Reply, Request, Tar};
use torrent_engine::torrent::{self, FileChoice, InfoHash, Metainfo, Source, StreamOptions, TorrentStats};
use torrent_engine::{Engine, Error};

/// The longest a request may wait for a torrent's metadata.
const MAX_WAIT: Duration = Duration::from_secs(60);
const SCRAPE_WITHIN: Duration = Duration::from_secs(5);

#[derive(Default)]
pub struct Torrents {
    running: Mutex<Option<Running>>,
    pub streams: Arc<Streams<(InfoHash, usize)>>,
    metadata: Arc<Metadata>,
    /// The last count of the downloads' and state's bytes, which takes a walk of their folders.
    stored: Mutex<Option<(Instant, (u64, u64))>>,
}

/// How long a count of the downloads' and state's bytes stands.
const STORED_COUNTED: Duration = Duration::from_secs(60);

struct Running {
    engine: Arc<Engine>,
    config: Config,
}

/// Wakes requests waiting for a torrent's metadata when any arrives.
#[derive(Default)]
struct Metadata {
    lock: Mutex<()>,
    arrived: Condvar,
}

impl Metadata {
    fn arrived(&self) {
        let _held = self.lock.lock().unwrap();
        self.arrived.notify_all();
    }
}

/// `length`, `private` and `files` are unknown until the metadata arrives.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Torrent {
    hash: String,
    name: Option<String>,
    length: Option<u64>,
    private: Option<bool>,
    files: Option<Vec<File>>,
    swarm: Option<Swarm>,
}

#[derive(Serialize)]
struct File {
    /// Its place in the torrent's file list, padding files included.
    index: usize,
    path: String,
    length: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Swarm {
    connected: usize,
    seeds: usize,
    down_rate: u64,
    up_rate: u64,
    downloaded: u64,
    uploaded: u64,
    seeding: bool,
    parked: bool,
    kept: Option<Kept>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Kept {
    pieces: u32,
    written: u32,
    completed: bool,
    /// Across runs, where the swarm's own counts are this run's.
    downloaded: u64,
    uploaded: u64,
    seeded_ms: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Status {
    torrents: usize,
    active: usize,
    streams: usize,
    connected: usize,
    down_rate: u64,
    up_rate: u64,
    /// Since the engine started, removed torrents included.
    downloaded: u64,
    uploaded: u64,
    wasted: u64,
    cache: Option<CacheStatus>,
}

#[derive(Serialize)]
struct CacheStatus {
    bytes: u64,
    budget: u64,
    torrents: u64,
    /// Bytes read back from it since the engine started.
    reads: u64,
}

#[derive(Serialize)]
struct Scraped {
    seeders: Option<u32>,
    leechers: Option<u32>,
    /// How it last went when played here.
    last: Option<&'static str>,
}

#[derive(Deserialize)]
struct Add {
    /// A magnet or an info hash.
    source: String,
    #[serde(default)]
    sources: Vec<String>,
}

#[derive(Deserialize, Default)]
struct Keep {
    /// All of them when not given.
    files: Option<Vec<usize>>,
}

#[derive(Deserialize)]
struct ScrapeRequest {
    torrents: Vec<Add>,
    /// Milliseconds.
    within: Option<u64>,
}

impl Torrents {
    pub fn route(&self, request: &Request, parts: &[&str], query: &str) -> Result<Reply, Failure> {
        Ok(match (request.method.as_str(), parts) {
            ("PUT", ["config"]) => {
                let started = self.configure(parse(&request.body)?)?;
                json(200, &BTreeMap::from([("started", started)]))
            }
            ("DELETE", ["config"]) => {
                self.stop();
                json(200, &())
            }
            ("GET", ["status"]) => json(200, &self.status()?),
            ("GET", ["disk"]) => {
                let engine = self.engine()?;
                let (downloads, metadata) = {
                    let mut stored = self.stored.lock().unwrap();
                    match *stored {
                        Some((at, counted)) if at.elapsed() < STORED_COUNTED => counted,
                        _ => {
                            let counted = engine.stored_bytes();
                            *stored = Some((Instant::now(), counted));
                            counted
                        }
                    }
                };
                let cache = engine.cache().map_or(0, |c| c.bytes);
                json(200, &serde_json::json!({ "cache": cache, "downloads": downloads, "metadata": metadata }))
            }
            ("GET", ["torrents"]) => {
                let list: Vec<Torrent> = self
                    .engine()?
                    .torrents()?
                    .into_iter()
                    .map(|(hash, stats)| torrent(hash, None, Some(stats)))
                    .collect();
                json(200, &list)
            }
            ("POST", ["torrents"]) => {
                let source = match request.header("content-type") {
                    Some("application/x-bittorrent") => Source::torrent(&request.body)?,
                    _ => {
                        let add: Add = parse(&request.body)?;
                        Source::parse(&add.source)?.sources(&add.sources)
                    }
                };
                let wait = param(query, "wait")
                    .and_then(|ms| ms.parse().ok())
                    .map_or(Duration::ZERO, Duration::from_millis)
                    .min(MAX_WAIT);
                let hash = match param(query, "keep") {
                    Some("1") => self.engine()?.add_kept(source)?,
                    _ => self.engine()?.add(source)?,
                };
                let meta = self.wait_for_metadata(hash, wait)?;
                json(200, &torrent(hash, meta.as_deref(), self.engine()?.stats(hash)?))
            }
            ("GET", ["torrents", hash]) => {
                let hash = info_hash(hash)?;
                let engine = self.engine()?;
                let stats = engine.stats(hash)?.ok_or(Failure(404, "torrent not added".into()))?;
                json(200, &torrent(hash, engine.metainfo(hash)?.as_deref(), Some(stats)))
            }
            ("DELETE", ["torrents", hash]) => {
                let hash = info_hash(hash)?;
                self.streams.close(|(h, _)| *h == hash);
                let engine = self.engine()?;
                match param(query, "files") {
                    Some("1") => engine.delete(hash)?,
                    _ => engine.remove(hash)?,
                }
                json(200, &())
            }
            ("POST", ["torrents", hash, "keep"]) => {
                let keep: Keep = match request.body.is_empty() {
                    true => Keep::default(),
                    false => parse(&request.body)?,
                };
                self.engine()?.keep(info_hash(hash)?, keep.files)?;
                json(200, &())
            }
            ("GET", ["torrents", hash, "metainfo"]) => {
                let meta = self
                    .engine()?
                    .metainfo(info_hash(hash)?)?
                    .ok_or(Failure(404, "no metadata yet".into()))?;
                Reply::Body {
                    status: 200,
                    content_type: "application/x-bittorrent",
                    body: meta.to_torrent(),
                }
            }
            ("GET" | "HEAD", ["torrents", hash, "files", index]) => {
                let index = index.parse().map_err(|_| Failure::bad("bad file index"))?;
                let engine = self.engine()?;
                Reply::Source(file_stream(&self.streams, &engine, info_hash(hash)?, index)?)
            }
            ("GET" | "HEAD", ["torrents", hash, "archive"]) => {
                Reply::Source(Arc::new(self.archive(info_hash(hash)?, query)?))
            }
            ("GET", ["torrents", hash, "files", index, "stats"]) => {
                let index = index.parse().map_err(|_| Failure::bad("bad file index"))?;
                let shared = self
                    .streams
                    .find(&(info_hash(hash)?, index))
                    .ok_or(Failure(404, "not streaming".into()))?;
                json(200, &stream::Source::stats(&*shared))
            }
            ("POST", ["scrape"]) => {
                let request: ScrapeRequest = parse(&request.body)?;
                let sources = request
                    .torrents
                    .iter()
                    .map(|t| Ok(Source::parse(&t.source)?.sources(&t.sources)))
                    .collect::<Result<Vec<Source>, Failure>>()?;
                let within = request
                    .within
                    .map_or(SCRAPE_WITHIN, Duration::from_millis)
                    .min(SCRAPE_WITHIN);
                let scraped: BTreeMap<String, Scraped> = self
                    .engine()?
                    .scrape(sources, within)?
                    .into_iter()
                    .map(|s| {
                        let scraped = Scraped {
                            seeders: s.counts.as_ref().map(|c| c.seeders),
                            leechers: s.counts.as_ref().map(|c| c.leechers),
                            last: s.last.map(|last| last.outcome.name()),
                        };
                        (s.hash.to_string(), scraped)
                    })
                    .collect();
                json(200, &scraped)
            }
            _ => return Err(Failure(404, "no such endpoint".into())),
        })
    }

    pub fn sweep(&self) {
        self.streams.sweep();
    }

    pub fn stop(&self) {
        self.streams.clear();
        if let Some(running) = self.running.lock().unwrap().take() {
            config::stop(running.engine);
        }
    }

    fn engine(&self) -> Result<Arc<Engine>, Failure> {
        let running = self.running.lock().unwrap();
        let running = running.as_ref().ok_or(Failure(409, "no torrent configuration".into()))?;
        Ok(running.engine.clone())
    }

    fn status(&self) -> Result<Status, Failure> {
        let engine = self.engine()?;
        let torrents = engine.torrents()?;
        let traffic = engine.traffic()?;
        Ok(Status {
            torrents: torrents.len(),
            active: torrents.iter().filter(|(_, s)| !s.parked).count(),
            streams: self.streams.count(),
            connected: torrents.iter().map(|(_, s)| s.connected).sum(),
            down_rate: torrents.iter().map(|(_, s)| s.down_rate).sum::<f64>() as u64,
            up_rate: torrents.iter().map(|(_, s)| s.up_rate).sum::<f64>() as u64,
            downloaded: traffic.downloaded,
            uploaded: traffic.uploaded,
            wasted: traffic.wasted,
            cache: engine.cache().map(|c| CacheStatus {
                bytes: c.bytes,
                budget: c.budget,
                torrents: c.torrents,
                reads: traffic.cache_reads,
            }),
        })
    }

    /// Every file in a tar, under the torrent's folder when it has one.
    fn archive(&self, hash: InfoHash, query: &str) -> Result<Tar, Failure> {
        let engine = self.engine()?;
        engine.stats(hash)?.ok_or(Failure(404, "torrent not added".into()))?;
        let meta = self
            .wait_for_metadata(hash, MAX_WAIT)?
            .ok_or(Failure(504, "no peers sent the torrent's details in time".into()))?;
        let (root, time) = archive_params(query, meta.name());
        let entries = meta
            .files()
            .iter()
            .enumerate()
            .filter(|(_, f)| !f.is_padding())
            .map(|(index, f)| {
                let path = f.path().join("/");
                let (streams, engine) = (self.streams.clone(), engine.clone());
                Entry {
                    path: match meta.is_single_file() {
                        true => path,
                        false => format!("{root}/{path}"),
                    },
                    length: f.length(),
                    open: Box::new(move || {
                        let shared = file_stream(&streams, &engine, hash, index).map_err(|e| io::Error::other(e.to_string()))?;
                        Ok(shared as Arc<dyn stream::Source>)
                    }),
                }
            })
            .collect();
        Ok(Tar::new(format!("{root}.tar"), time, entries))
    }

    /// The torrent's metadata once it arrives, or none after `wait`; the engine is
    /// asked afresh each time.
    fn wait_for_metadata(&self, hash: InfoHash, wait: Duration) -> Result<Option<Arc<Metainfo>>, Failure> {
        let deadline = Instant::now() + wait;
        let mut held = self.metadata.lock.lock().unwrap();
        loop {
            if let Some(meta) = self.engine()?.metainfo(hash)? {
                return Ok(Some(meta));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(None);
            }
            held = self.metadata.arrived.wait_timeout(held, left).unwrap().0;
        }
    }
}

impl From<Error> for Failure {
    fn from(e: Error) -> Failure {
        let status = match &e {
            Error::Torrent(torrent::Error::UnknownTorrent | torrent::Error::UnknownStream) => 404,
            Error::Torrent(_) => 400,
            Error::NoDownloadFolder => 409,
            Error::Stopped => 503,
        };
        Failure(status, e.to_string())
    }
}

impl From<torrent::Error> for Failure {
    fn from(e: torrent::Error) -> Failure {
        Failure::from(Error::Torrent(e))
    }
}

fn torrent(hash: InfoHash, meta: Option<&Metainfo>, stats: Option<TorrentStats>) -> Torrent {
    Torrent {
        hash: hash.to_string(),
        name: meta
            .map(|m| m.name().to_string())
            .or_else(|| stats.as_ref().and_then(|s| s.name.clone())),
        length: meta.map(Metainfo::length),
        private: meta.map(Metainfo::is_private),
        files: meta.map(|m| {
            m.files()
                .iter()
                .enumerate()
                .filter(|(_, f)| !f.is_padding())
                .map(|(index, f)| File {
                    index,
                    path: f.path().join("/"),
                    length: f.length(),
                })
                .collect()
        }),
        swarm: stats.map(|s| {
            let totals = s.totals.unwrap_or_default();
            Swarm {
                connected: s.connected,
                seeds: s.seeds,
                down_rate: s.down_rate as u64,
                up_rate: s.up_rate as u64,
                downloaded: s.downloaded,
                uploaded: s.uploaded,
                seeding: s.seeding,
                parked: s.parked,
                kept: s.kept.map(|k| Kept {
                    pieces: k.pieces,
                    written: k.written,
                    completed: k.completed,
                    downloaded: totals.downloaded,
                    uploaded: totals.uploaded,
                    seeded_ms: totals.seeding.as_millis() as u64,
                }),
            }
        }),
    }
}

fn file_stream(
    streams: &Streams<(InfoHash, usize)>,
    engine: &Engine,
    hash: InfoHash,
    index: usize,
) -> Result<Arc<Shared>, Error> {
    streams.get((hash, index), || {
        let options = StreamOptions {
            verified_only: false,
            ..StreamOptions::default()
        };
        let stream = engine.open(hash, FileChoice::Index(index), options)?;
        Ok::<Box<dyn stream::Source>, Error>(Box::new(stream))
    })
}

fn info_hash(text: &str) -> Result<InfoHash, Failure> {
    Ok(Source::parse(text)?.info_hash())
}
