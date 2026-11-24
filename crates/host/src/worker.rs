use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, SyncSender};
use std::sync::{Arc, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use aiostreams_stream::{Route, Server};
use aiostreams_torrent_engine::torrent::{
    Config, Event, FileChoice, InfoHash, Profile, Source, StreamOptions, Verdict,
};
use aiostreams_torrent_engine::{Engine, Options, Stream};

use crate::message::{Message, Request, Scrape, Settings, TorrentSource};

const STATS_EVERY: Duration = Duration::from_millis(500);
/// How long the engine runs on with no stream open, for one opened again soon.
const IDLE: Duration = Duration::from_secs(600);
const SCRAPE_WITHIN: Duration = Duration::from_secs(5);

pub(crate) type Answer = SyncSender<Result<String, String>>;

pub(crate) enum Input {
    Request(Request),
    Event(Event),
    Emit(Message),
    Hold {
        key: String,
        torrent: TorrentSource,
        answer: Answer,
    },
    Release(String),
    Quit,
}

pub(crate) fn spawn(
    dir: PathBuf,
    profile: Profile,
    emit: Box<dyn Fn(Message) + Send>,
    inputs: (Sender<Input>, Receiver<Input>),
) -> std::io::Result<()> {
    let worker = Worker {
        dir,
        profile,
        emit,
        settings: None,
        running: None,
        streams: HashMap::new(),
        idle_since: None,
        inputs: inputs.0,
    };
    thread::Builder::new()
        .name("torrent-host".into())
        .spawn(move || worker.run(inputs.1))?;
    Ok(())
}
struct Running {
    engine: Arc<Engine>,
    server: Server,
    events: JoinHandle<()>,
}

/// Who opened a stream: the page, under its id, or the app itself under a key, which a
/// page loading again doesn't close.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Owner {
    Page(String),
    App(String),
}

struct Open {
    hash: InfoHash,
    stream: Arc<Stream>,
    route: Option<Route>,
    readable: bool,
    ready: bool,
    stats: bool,
    /// Where the app waits for the address.
    answer: Option<Answer>,
}

struct Worker {
    dir: PathBuf,
    profile: Profile,
    emit: Box<dyn Fn(Message) + Send>,
    /// The app's, once it sends them.
    settings: Option<Settings>,
    running: Option<Running>,
    streams: HashMap<Owner, Open>,
    idle_since: Option<Instant>,
    inputs: Sender<Input>,
}

impl Worker {
    fn run(mut self, inputs: Receiver<Input>) {
        let mut stats_due = Instant::now();
        loop {
            let wait = if self.running.is_some() {
                STATS_EVERY
            } else {
                Duration::MAX
            };
            match inputs.recv_timeout(wait) {
                Ok(Input::Request(request)) => self.request(request),
                Ok(Input::Event(event)) => self.event(event),
                Ok(Input::Emit(message)) => (self.emit)(message),
                Ok(Input::Hold {
                    key,
                    torrent,
                    answer,
                }) => {
                    let options = StreamOptions {
                        bitrate: None,
                        verified_only: true,
                    };
                    if let Err(reason) = self.open(Owner::App(key.clone()), torrent, options) {
                        let _ = answer.send(Err(reason));
                    } else if let Some(open) = self.streams.get_mut(&Owner::App(key)) {
                        open.answer = Some(answer);
                    }
                }
                Ok(Input::Release(key)) => self.close(&Owner::App(key)),
                Ok(Input::Quit) | Err(RecvTimeoutError::Disconnected) => return self.stop(),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if Instant::now() >= stats_due {
                stats_due = Instant::now() + STATS_EVERY;
                self.send_stats();
            }
            if !self.streams.is_empty() || self.running.is_none() {
                self.idle_since = None;
            } else if self.idle_since.get_or_insert_with(Instant::now).elapsed() >= IDLE {
                self.stop();
            }
        }
    }

    fn request(&mut self, request: Request) {
        match request {
            Request::StreamOpen {
                id,
                torrent,
                bitrate,
            } => {
                let options = StreamOptions {
                    bitrate,
                    verified_only: false,
                };
                if let Err(reason) = self.open(Owner::Page(id.clone()), torrent, options) {
                    (self.emit)(Message::StreamFailed { id, reason });
                }
            }
            Request::StreamClose { id: Some(id) } => self.close(&Owner::Page(id)),
            Request::StreamClose { id: None } => {
                let pages: Vec<Owner> = self
                    .streams
                    .keys()
                    .filter(|o| matches!(o, Owner::Page(_)))
                    .cloned()
                    .collect();
                for owner in pages {
                    self.close(&owner);
                }
            }
            Request::StreamStats { id, on } => {
                if let Some(open) = self.streams.get_mut(&Owner::Page(id)) {
                    open.stats = on;
                }
            }
            Request::TorrentScrape { request, torrents } => self.scrape(request, torrents),
            Request::TorrentSettings(settings) => {
                if self.settings.as_ref() == Some(&settings) {
                    return;
                }
                self.settings = Some(settings);
                if self.streams.is_empty() {
                    self.stop();
                }
            }
            Request::TorrentCache { clear } => {
                let cache = self.dir.join("cache");
                if clear && self.streams.is_empty() {
                    self.stop();
                    if let Err(e) = std::fs::remove_dir_all(&cache) {
                        log::warn!("torrent cache not cleared: {e}");
                    }
                }
                (self.emit)(Message::TorrentCache {
                    used: size_of(&cache),
                    limit: self.settings().cache,
                });
            }
        }
    }

    fn open(
        &mut self,
        owner: Owner,
        torrent: TorrentSource,
        options: StreamOptions,
    ) -> Result<(), String> {
        self.close(&owner);
        let engine = self.engine()?;
        let source = Source::parse(&torrent.info_hash)
            .map_err(|e| e.to_string())?
            .sources(&torrent.sources);
        let hash = engine.add(source).map_err(|e| e.to_string())?;
        // Addons number a pack's files in different orders, so a name decides when given.
        let choice = match (torrent.filename, torrent.file_idx) {
            (Some(name), _) => FileChoice::Name(name),
            (None, Some(index)) => FileChoice::Index(index),
            (None, None) => FileChoice::Largest,
        };
        let stream = engine
            .open(hash, choice, options)
            .map_err(|e| e.to_string())?;
        log::info!("torrent {} opened", short(hash));
        self.streams.insert(
            owner,
            Open {
                hash,
                stream: Arc::new(stream),
                route: None,
                readable: false,
                ready: false,
                stats: false,
                answer: None,
            },
        );
        Ok(())
    }

    /// Drops the torrent of a stream that never got ready, which would otherwise go on
    /// looking for peers.
    fn close(&mut self, owner: &Owner) {
        let Some(open) = self.streams.remove(owner) else {
            return;
        };
        let (hash, ready) = (open.hash, open.ready);
        drop(open);
        let shared = self.streams.values().any(|o| o.hash == hash);
        if let (false, false, Some(running)) = (ready, shared, &self.running) {
            let _ = running.engine.remove(hash);
        }
    }

    fn event(&mut self, event: Event) {
        let stream = match &event {
            Event::StreamReady { stream, .. }
            | Event::StreamFailed { stream, .. }
            | Event::Corrupt { stream }
            | Event::Verdict { stream, .. }
            | Event::Readable { stream } => *stream,
            _ => return,
        };
        let Some((owner, open)) = self
            .streams
            .iter_mut()
            .find(|(_, o)| o.stream.id() == stream)
        else {
            return;
        };
        let page = match owner {
            Owner::Page(id) => Some(id.clone()),
            Owner::App(_) => None,
        };
        match event {
            Event::StreamReady { name, .. } => {
                if let Some(running) = &self.running {
                    open.route = Some(running.server.publish(open.stream.clone(), &name));
                }
            }
            Event::Readable { .. } => open.readable = true,
            Event::StreamFailed { reason, .. } => {
                log::info!("torrent {} failed: {reason}", short(open.hash));
                let reason = reason.to_string();
                if let Some(answer) = open.answer.take() {
                    let _ = answer.send(Err(reason.clone()));
                }
                if let Some(id) = page {
                    (self.emit)(Message::StreamFailed { id, reason });
                }
                return;
            }
            Event::Corrupt { .. } => {
                if let Some(id) = page {
                    (self.emit)(Message::StreamCorrupt { id });
                }
                return;
            }
            Event::Verdict { verdict, .. } => {
                log::info!("torrent {}: {verdict:?}", short(open.hash));
                let problem = match verdict {
                    Verdict::NoPeers => "noPeers",
                    Verdict::NoMetadata => "noMetadata",
                    Verdict::Unavailable => "unavailable",
                };
                if let Some(id) = page {
                    (self.emit)(Message::StreamProblem { id, problem });
                }
                return;
            }
            _ => return,
        }
        if let (Some(route), true, false) = (&open.route, open.readable, open.ready) {
            open.ready = true;
            log::info!("torrent {} readable", short(open.hash));
            let url = route.url().to_string();
            if let Some(answer) = open.answer.take() {
                let _ = answer.send(Ok(url.clone()));
            }
            if let Some(id) = page {
                (self.emit)(Message::StreamReady { id, url });
            }
        }
    }

    fn send_stats(&self) {
        for (owner, open) in self.streams.iter().filter(|(_, o)| o.stats) {
            let (Owner::Page(id), Ok(Some(stats))) = (owner, open.stream.stats()) else {
                continue;
            };
            (self.emit)(Message::StreamStats {
                id: id.clone(),
                stats,
            });
        }
    }

    fn scrape(&mut self, request: String, torrents: Vec<TorrentSource>) {
        let sources: Vec<Source> = torrents
            .iter()
            .filter_map(|t| Some(Source::parse(&t.info_hash).ok()?.sources(&t.sources)))
            .collect();
        let engine = match self.engine() {
            Ok(engine) => engine,
            Err(e) => {
                log::warn!("torrent scrape: {e}");
                return (self.emit)(Message::TorrentScraped {
                    request,
                    torrents: BTreeMap::new(),
                });
            }
        };
        let to = self.inputs.clone();
        let spawned = thread::Builder::new()
            .name("torrent-scrape".into())
            .spawn(move || {
                let scraped = engine.scrape(sources, SCRAPE_WITHIN).unwrap_or_default();
                let torrents = scraped
                    .into_iter()
                    .map(|s| {
                        let scrape = Scrape {
                            seeders: s.counts.as_ref().map(|c| c.seeders),
                            leechers: s.counts.as_ref().map(|c| c.leechers),
                            last: s.last.map(|last| last.outcome.name()),
                        };
                        (s.hash.to_string(), scrape)
                    })
                    .collect();
                let _ = to.send(Input::Emit(Message::TorrentScraped { request, torrents }));
            });
        if let Err(e) = spawned {
            log::warn!("torrent scrape: {e}");
        }
    }

    fn engine(&mut self) -> Result<Arc<Engine>, String> {
        if let Some(running) = &self.running {
            return Ok(running.engine.clone());
        }
        let settings = self.settings();
        let mut config = Config::new(self.profile);
        config.disk = settings.cache;
        config.upload_rate = settings.upload.unwrap_or(u64::MAX);
        config.listen = settings.incoming.then_some(0);
        let options = Options {
            state: Some(self.dir.clone()),
            map_port: settings.incoming,
            ..Options::default()
        };
        let engine = Arc::new(Engine::start_with(config, options).map_err(|e| e.to_string())?);
        let server =
            Server::bind(SocketAddr::from(([127, 0, 0, 1], 0))).map_err(|e| e.to_string())?;
        let events = thread::Builder::new()
            .name("torrent-events".into())
            .spawn({
                let (engine, to) = (Arc::downgrade(&engine), self.inputs.clone());
                move || forward_events(engine, to)
            })
            .map_err(|e| e.to_string())?;
        log::info!("torrent engine started");
        self.running = Some(Running {
            engine: engine.clone(),
            server,
            events,
        });
        Ok(engine)
    }

    fn settings(&self) -> Settings {
        self.settings
            .clone()
            .unwrap_or_else(|| defaults(self.profile))
    }

    /// Returns once the engine has let go of its state folder, so the next can take it.
    fn stop(&mut self) {
        let Some(running) = self.running.take() else {
            return;
        };
        self.streams.clear();
        let Running { engine, events, .. } = running;
        drop(engine);
        let _ = events.join();
        log::info!("torrent engine stopped");
    }
}

fn forward_events(engine: Weak<Engine>, to: Sender<Input>) {
    while let Some(engine) = engine.upgrade() {
        let event = engine.events().recv_timeout(Duration::from_secs(1));
        drop(engine);
        match event {
            Ok(event) => {
                if to.send(Input::Event(event)).is_err() {
                    return;
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
    }
}

/// The host's settings until the app sends its own: the profile's upload cap, and a disk cache
/// a device of the kind can spare.
fn defaults(profile: Profile) -> Settings {
    let upload = Config::new(profile).upload_rate;
    let cache: u64 = match profile {
        Profile::Desktop => 5 << 30,
        Profile::Phone => 2 << 30,
        Profile::Tv => 1 << 30,
        Profile::Lite | Profile::Server => 0,
    };
    Settings {
        upload: (upload != u64::MAX).then_some(upload),
        cache,
        incoming: false,
    }
}

fn short(hash: InfoHash) -> String {
    hash.to_string()[..8].to_string()
}

fn size_of(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| match entry.file_type() {
            Ok(kind) if kind.is_dir() => size_of(&entry.path()),
            _ => entry.metadata().map_or(0, |m| m.len()),
        })
        .sum()
}
