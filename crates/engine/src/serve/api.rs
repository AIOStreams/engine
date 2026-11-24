use super::streams::Streams;
use super::usenet::Usenet;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};
use stream::{Handler, Reply, Request};
use torrent_engine::torrent::{self, FileChoice, InfoHash, Metainfo, Source, StreamOptions, TorrentStats};
use torrent_engine::{Engine, Error};

/// The longest a request may wait for a torrent's metadata.
const MAX_WAIT: Duration = Duration::from_secs(60);
const SCRAPE_WITHIN: Duration = Duration::from_secs(5);

/// The control API, for the process that started this one.
pub struct Api {
    /// None when the torrent engine is off.
    engine: Option<Weak<Engine>>,
    token: String,
    pub streams: Streams<(InfoHash, usize)>,
    pub usenet: Usenet,
    metadata: Mutex<()>,
    arrived: Condvar,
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
struct Kept {
    pieces: u32,
    written: u32,
    completed: bool,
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

impl Api {
    pub fn new(engine: Option<Weak<Engine>>, token: String) -> Api {
        Api {
            engine,
            token,
            streams: Streams::default(),
            usenet: Usenet::default(),
            metadata: Mutex::new(()),
            arrived: Condvar::new(),
        }
    }

    pub fn metadata_arrived(&self) {
        let _held = self.metadata.lock().unwrap();
        self.arrived.notify_all();
    }

    fn authorised(&self, request: &Request) -> bool {
        let given = request
            .header("authorization")
            .and_then(|h| h.strip_prefix("Bearer "))
            .unwrap_or("");
        given.len() == self.token.len()
            && given
                .bytes()
                .zip(self.token.bytes())
                .fold(0, |d, (a, b)| d | (a ^ b))
                == 0
    }

    fn route(&self, request: &Request) -> Result<Reply, Failure> {
        let (path, query) = request.path.split_once('?').unwrap_or((&request.path, ""));
        let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
        if let ["usenet", rest @ ..] = parts.as_slice() {
            return self.usenet.route(request, rest, query);
        }
        let engine = match &self.engine {
            Some(engine) => engine.upgrade().ok_or(Failure(503, "stopping".into()))?,
            None => return Err(Failure(503, "the torrent engine is off".into())),
        };
        self.torrents(&engine, request, &parts, query)
    }

    fn torrents(&self, engine: &Engine, request: &Request, parts: &[&str], query: &str) -> Result<Reply, Failure> {
        let method = request.method.as_str();
        Ok(match (method, parts) {
            ("GET", ["status"]) => json(200, &self.status(engine)?),
            ("GET", ["torrents"]) => {
                let list: Vec<Torrent> = engine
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
                let hash = engine.add(source)?;
                let meta = self.wait_for_metadata(engine, hash, wait)?;
                json(200, &torrent(hash, meta.as_deref(), engine.stats(hash)?))
            }
            ("GET", ["torrents", hash]) => {
                let hash = info_hash(hash)?;
                let stats = engine
                    .stats(hash)?
                    .ok_or(Failure(404, "torrent not added".into()))?;
                let meta = engine.metainfo(hash)?;
                json(200, &torrent(hash, meta.as_deref(), Some(stats)))
            }
            ("DELETE", ["torrents", hash]) => {
                let hash = info_hash(hash)?;
                self.streams.close(|(h, _)| *h == hash);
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
                engine.keep(info_hash(hash)?, keep.files)?;
                json(200, &())
            }
            ("GET", ["torrents", hash, "metainfo"]) => {
                let meta = engine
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
                let hash = info_hash(hash)?;
                Reply::Source(self.streams.get((hash, index), || {
                    let options = StreamOptions {
                        verified_only: false,
                        ..StreamOptions::default()
                    };
                    let stream = engine.open(hash, FileChoice::Index(index), options)?;
                    Ok::<Box<dyn stream::Source>, Error>(Box::new(stream))
                })?)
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
                let scraped: BTreeMap<String, Scraped> = engine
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

    fn status(&self, engine: &Engine) -> Result<Status, Error> {
        let torrents = engine.torrents()?;
        Ok(Status {
            torrents: torrents.len(),
            active: torrents.iter().filter(|(_, s)| !s.parked).count(),
            streams: self.streams.count(),
            connected: torrents.iter().map(|(_, s)| s.connected).sum(),
            down_rate: torrents.iter().map(|(_, s)| s.down_rate).sum::<f64>() as u64,
            up_rate: torrents.iter().map(|(_, s)| s.up_rate).sum::<f64>() as u64,
        })
    }

    fn wait_for_metadata(
        &self,
        engine: &Engine,
        hash: InfoHash,
        wait: Duration,
    ) -> Result<Option<Arc<Metainfo>>, Error> {
        let deadline = Instant::now() + wait;
        let mut held = self.metadata.lock().unwrap();
        loop {
            if let Some(meta) = engine.metainfo(hash)? {
                return Ok(Some(meta));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(None);
            }
            held = self.arrived.wait_timeout(held, left).unwrap().0;
        }
    }
}

impl Api {
    /// Answers a request that needs no token, such as one handed over with its socket.
    pub fn answer(&self, request: &Request) -> Reply {
        self.route(request).unwrap_or_else(|failure| failure.reply())
    }
}

impl Handler for Api {
    fn handle(&self, request: &Request) -> Reply {
        if !self.authorised(request) {
            return Failure(401, "wrong token".into()).reply();
        }
        self.answer(request)
    }
}

/// A status and why, answered as `{"error": why}`.
pub(super) struct Failure(pub(super) u16, pub(super) String);

impl Failure {
    pub(super) fn bad(why: &str) -> Failure {
        Failure(400, why.into())
    }

    fn reply(self) -> Reply {
        json(self.0, &BTreeMap::from([("error", self.1)]))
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
        swarm: stats.map(|s| Swarm {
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
            }),
        }),
    }
}

fn info_hash(text: &str) -> Result<InfoHash, Failure> {
    Ok(Source::parse(text)?.info_hash())
}

pub(super) fn parse<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<T, Failure> {
    serde_json::from_slice(body).map_err(|e| Failure(400, e.to_string()))
}

pub(super) fn param<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
}

pub(super) fn json(status: u16, value: &impl Serialize) -> Reply {
    Reply::Body {
        status,
        content_type: "application/json",
        body: serde_json::to_vec(value).unwrap_or_default(),
    }
}
