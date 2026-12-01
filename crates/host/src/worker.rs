use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, SyncSender};
use std::sync::{Arc, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use stream::{Route, Server, State, Stats, Waiting};
use torrent_engine::torrent::{
    Config, Event, FileChoice, Identity, InfoHash, Profile, Source, StreamOptions, Verdict,
};
use torrent_engine::{Engine, Options, Stream};
use usenet_engine::files::File;
use usenet_engine::usenet::import::Listing;

use crate::message::{
    self, Held, Message, Request, Scrape, Settings, TorrentSource, UsenetSource, Vpn,
};
use crate::{pick, probe, usenet};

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
        held: Held,
        answer: Answer,
    },
    Release(String),
    /// The file an app's stream serves, picked on its own thread.
    Pick {
        owner: Owner,
        selector: Option<String>,
    },
    /// A usenet release fetched and imported for a stream, on its own thread.
    Imported {
        owner: Owner,
        result: Result<usenet::Imported, String>,
    },
    /// The file the page chose, found on its own thread.
    Chosen {
        owner: Owner,
        result: Result<File, String>,
    },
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
        server: None,
        running: None,
        usenet: None,
        way_out: None,
        streams: HashMap::new(),
        idle_since: None,
        inputs: inputs.0,
    };
    thread::Builder::new()
        .name("engine-host".into())
        .spawn(move || worker.run(inputs.1))?;
    Ok(())
}

struct Running {
    engine: Arc<Engine>,
    events: JoinHandle<()>,
}

/// The usenet engine, started for one set of servers.
struct Usenet {
    engine: Arc<usenet_engine::Engine>,
    servers: Vec<String>,
}

/// Who opened a stream: the page, under its id, or the app itself under a key, which a
/// page loading again doesn't close.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Owner {
    Page(String),
    App(String),
}

impl Owner {
    fn page(&self) -> Option<String> {
        match self {
            Owner::Page(id) => Some(id.clone()),
            Owner::App(_) => None,
        }
    }
}

struct Open {
    what: What,
    route: Option<Route>,
    readable: bool,
    ready: bool,
    stats: bool,
    /// Bytes a second the page plays the stream at, when it knows.
    bitrate: Option<u64>,
    /// Where the app waits for the address.
    answer: Option<Answer>,
    /// Where the app's stream asks which file to serve.
    choose: Option<String>,
}

enum What {
    Torrent { hash: InfoHash, stream: Arc<Stream> },
    /// Importing until `release` is set, then waiting for the page to choose a file until
    /// `stream` serves it.
    Usenet {
        release: Option<(Arc<usenet_engine::Opened>, Listing)>,
        stream: Option<Arc<usenet_engine::Stream>>,
    },
}

impl Open {
    fn torrent(&self) -> Option<(InfoHash, &Arc<Stream>)> {
        match &self.what {
            What::Torrent { hash, stream } => Some((*hash, stream)),
            What::Usenet { .. } => None,
        }
    }
}

struct Worker {
    dir: PathBuf,
    profile: Profile,
    emit: Box<dyn Fn(Message) + Send>,
    /// The app's, once it sends them.
    settings: Option<Settings>,
    /// Serves both engines' streams to the player on loopback.
    server: Option<Server>,
    running: Option<Running>,
    usenet: Option<Usenet>,
    /// Where both engines' traffic leaves, and the VPN setting it was made for.
    way_out: Option<(Option<Vpn>, Arc<net::Route>)>,
    streams: HashMap<Owner, Open>,
    idle_since: Option<Instant>,
    inputs: Sender<Input>,
}

impl Worker {
    fn run(mut self, inputs: Receiver<Input>) {
        let mut stats_due = Instant::now();
        loop {
            let wait = if self.running.is_some() || self.usenet.is_some() {
                STATS_EVERY
            } else {
                Duration::MAX
            };
            match inputs.recv_timeout(wait) {
                Ok(Input::Request(request)) => self.request(request),
                Ok(Input::Event(event)) => self.event(event),
                Ok(Input::Emit(message)) => (self.emit)(message),
                Ok(Input::Hold { key, held, answer }) => self.hold(Owner::App(key), held, answer),
                Ok(Input::Release(key)) => self.close(&Owner::App(key)),
                Ok(Input::Pick { owner, selector }) => match selector {
                    Some(selector) => self.choose(owner, selector),
                    None => self.fail(&owner, "the release has no file to serve".into()),
                },
                Ok(Input::Imported { owner, result }) => self.imported(owner, result),
                Ok(Input::Chosen { owner, result }) => match result {
                    Ok(file) => self.serve_usenet(owner, file),
                    Err(reason) => self.fail(&owner, reason),
                },
                Ok(Input::Quit) | Err(RecvTimeoutError::Disconnected) => return self.stop(),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if Instant::now() >= stats_due {
                stats_due = Instant::now() + STATS_EVERY;
                self.send_stats();
            }
            if !self.streams.is_empty() || (self.running.is_none() && self.usenet.is_none()) {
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
                usenet,
                bitrate,
            } => {
                let options = StreamOptions {
                    bitrate,
                    verified_only: false,
                };
                let owner = Owner::Page(id.clone());
                let opened = match (torrent, usenet) {
                    (Some(torrent), _) => self.open(owner, torrent, options),
                    (None, Some(usenet)) => self.open_usenet(owner, usenet, bitrate),
                    (None, None) => Err("the stream names no torrent or usenet release".into()),
                };
                if let Err(reason) = opened {
                    (self.emit)(Message::StreamFailed { id, reason });
                }
            }
            Request::StreamChoose { id, selector } => self.choose(Owner::Page(id), selector),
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
            Request::EngineSettings(settings) => {
                if self.settings.as_ref() == Some(&settings) {
                    return;
                }
                let keeps_nothing = settings.cache == 0;
                self.settings = Some(settings);
                if self.streams.is_empty() {
                    self.stop();
                    // What an earlier setting kept goes back to the device.
                    if keeps_nothing {
                        self.clear_caches();
                    }
                }
            }
            Request::EngineCache { clear } => {
                if clear && self.streams.is_empty() {
                    self.stop();
                    self.clear_caches();
                }
                (self.emit)(Message::EngineCache {
                    used: self.caches().iter().map(|dir| size_of(dir)).sum(),
                    limit: self.settings().cache,
                });
            }
            Request::EngineNetworks => {
                let networks = net::networks()
                    .into_iter()
                    .map(|(name, addresses)| message::Network {
                        name,
                        addresses: addresses.iter().map(ToString::to_string).collect(),
                    })
                    .collect();
                (self.emit)(Message::EngineNetworks { networks });
            }
            Request::EngineProbe { request, url, headers } => {
                let to = self.inputs.clone();
                let spawned = thread::Builder::new().name("url-probe".into()).spawn(move || {
                    let probed = probe::probe(&url, &headers);
                    let message = match probed {
                        Ok((status, size)) => Message::EngineProbed { request, status: Some(status), size, error: None },
                        Err(error) => Message::EngineProbed { request, status: None, size: None, error: Some(error) },
                    };
                    let _ = to.send(Input::Emit(message));
                });
                if let Err(e) = spawned {
                    log::warn!("url probe: {e}");
                }
            }
        }
    }

    fn caches(&self) -> [PathBuf; 2] {
        [self.dir.join("cache"), usenet::cache_dir(&self.dir)]
    }

    fn clear_caches(&self) {
        for dir in self.caches() {
            match std::fs::remove_dir_all(&dir) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => log::warn!("disk cache not cleared: {e}"),
                _ => {}
            }
        }
    }

    /// A VPN that can't start fails the stream rather than letting its traffic leave another
    /// way.
    fn way_out(&mut self) -> Result<Arc<net::Route>, String> {
        let vpn = self.settings().vpn;
        if let Some((made_for, route)) = &self.way_out
            && *made_for == vpn
        {
            return Ok(route.clone());
        }
        let route = match &vpn {
            None => net::Route::direct(),
            Some(Vpn::Wireguard { config }) => {
                let config = net::WireGuard::parse(config).map_err(|e| format!("the VPN's WireGuard file: {e}"))?;
                net::Route::wireguard(config, None).map_err(|e| format!("the VPN didn't start: {e}"))?
            }
            Some(Vpn::Network { name }) => {
                if !net::networks().iter().any(|(n, _)| n == name) {
                    return Err(format!("the VPN's network {name} isn't connected"));
                }
                net::Route::new(Some(net::Bind::parse(name)), None).map_err(|e| e.to_string())?
            }
        };
        let route = Arc::new(route);
        self.way_out = Some((vpn, route.clone()));
        Ok(route)
    }

    fn hold(&mut self, owner: Owner, held: Held, answer: Answer) {
        let options = StreamOptions {
            bitrate: None,
            verified_only: true,
        };
        let opened = match (held.torrent, held.usenet) {
            (Some(torrent), _) => self.open(owner.clone(), torrent, options),
            (None, Some(usenet)) => self.open_usenet(owner.clone(), usenet, None),
            (None, None) => Err("nothing to hold: no torrent or usenet release".into()),
        };
        match opened {
            Err(reason) => {
                let _ = answer.send(Err(reason));
            }
            Ok(()) => {
                if let Some(open) = self.streams.get_mut(&owner) {
                    open.answer = Some(answer);
                    open.choose = held.choose;
                }
            }
        }
    }

    /// Picks the file of an app's stream on a thread of its own, as the server may be asked.
    fn pick(&mut self, owner: Owner, files: Vec<message::FileChoice>) {
        let choose = self.streams.get(&owner).and_then(|o| o.choose.clone());
        let to = self.inputs.clone();
        let picking = owner.clone();
        let spawned = thread::Builder::new().name("file-pick".into()).spawn(move || {
            let selector = pick::pick(choose.as_deref(), &files);
            let _ = to.send(Input::Pick { owner: picking, selector });
        });
        if let Err(e) = spawned {
            self.fail(&owner, e.to_string());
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
        let choice = FileChoice::Hint {
            name: torrent.filename,
            index: torrent.file_idx,
        };
        let stream = engine
            .open(hash, choice, options)
            .map_err(|e| e.to_string())?;
        log::info!("torrent {} opened", short(hash));
        self.streams.insert(
            owner,
            Open {
                what: What::Torrent {
                    hash,
                    stream: Arc::new(stream),
                },
                route: None,
                readable: false,
                ready: false,
                stats: false,
                // The torrent's stream has it.
                bitrate: None,
                answer: None,
                choose: None,
            },
        );
        Ok(())
    }

    /// Imports the release on a thread of its own; `imported` takes it from there.
    fn open_usenet(&mut self, owner: Owner, source: UsenetSource, bitrate: Option<u64>) -> Result<(), String> {
        self.close(&owner);
        let engine = self.usenet_engine(&source.servers)?;
        let route = self.way_out()?;
        self.streams.insert(
            owner.clone(),
            Open {
                what: What::Usenet { release: None, stream: None },
                route: None,
                readable: true,
                ready: false,
                stats: false,
                bitrate,
                answer: None,
                choose: None,
            },
        );
        let to = self.inputs.clone();
        thread::Builder::new()
            .name("usenet-import".into())
            .spawn(move || {
                let result = usenet::import(
                    &engine,
                    &route,
                    &source.nzb_url,
                    source.filename.as_deref(),
                    source.user_agent.as_deref(),
                );
                let _ = to.send(Input::Imported { owner, result });
            })
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn imported(&mut self, owner: Owner, result: Result<usenet::Imported, String>) {
        // Closed while it imported.
        if !self.streams.contains_key(&owner) {
            return;
        }
        let imported = match result {
            Ok(imported) => imported,
            Err(reason) => return self.fail(&owner, reason),
        };
        if let Some(file) = imported.file {
            if let Some(open) = self.streams.get_mut(&owner) {
                open.what = What::Usenet {
                    release: Some((imported.release, imported.listing)),
                    stream: None,
                };
            }
            return self.serve_usenet(owner, file);
        }
        let files = usenet_engine::files::playable(&imported.listing)
            .map(|p| message::FileChoice {
                selector: p.selector,
                name: p.name.to_string(),
                size: p.size,
            })
            .collect();
        if let Some(open) = self.streams.get_mut(&owner) {
            open.what = What::Usenet {
                release: Some((imported.release, imported.listing)),
                stream: None,
            };
        }
        match owner.page() {
            Some(id) => (self.emit)(Message::StreamFiles { id, files }),
            None => self.pick(owner, files),
        }
    }

    /// A usenet file is found on a thread of its own, as its size may cost an article.
    fn choose(&mut self, owner: Owner, selector: String) {
        if let Some((_, stream)) = self.streams.get(&owner).and_then(Open::torrent) {
            let stream = stream.clone();
            let chosen = selector
                .parse()
                .map_err(|_| format!("no file {selector} in the torrent"))
                .and_then(|index| stream.choose(index).map_err(|e| e.to_string()));
            if let Err(reason) = chosen {
                self.fail(&owner, reason);
            }
            return;
        }
        let release = match self.streams.get(&owner).map(|o| &o.what) {
            Some(What::Usenet { release: Some((release, listing)), .. }) => (release.clone(), listing.clone()),
            _ => return,
        };
        let to = self.inputs.clone();
        let spawned = thread::Builder::new().name("usenet-choose".into()).spawn(move || {
            let result = usenet::choose(&release.0, &release.1, &selector);
            let _ = to.send(Input::Chosen { owner, result });
        });
        if let Err(e) = spawned {
            log::warn!("usenet file not chosen: {e}");
        }
    }

    /// Publishes the release's file to the player.
    fn serve_usenet(&mut self, owner: Owner, file: File) {
        if let Err(reason) = self.server() {
            return self.fail(&owner, reason);
        }
        let (Some(server), Some(open)) = (self.server.as_ref(), self.streams.get_mut(&owner)) else { return };
        let What::Usenet { release: Some((release, _)), stream: served } = &mut open.what else { return };
        let mut stream = release.stream(file.name.clone(), file.layout, file.checks);
        if file.matroska {
            stream.fill_matroska();
        }
        stream.set_bitrate(open.bitrate);
        let stream = Arc::new(stream);
        *served = Some(stream.clone());
        let route = server.publish(stream, &file.name);
        let url = route.url().to_string();
        open.route = Some(route);
        open.ready = true;
        log::info!("usenet file {} ready", file.name);
        if let Some(answer) = open.answer.take() {
            let _ = answer.send(Ok(url.clone()));
        }
        if let Some(id) = owner.page() {
            (self.emit)(Message::StreamReady { id, url });
        }
    }

    fn fail(&mut self, owner: &Owner, reason: String) {
        log::info!("stream failed: {reason}");
        let Some(mut open) = self.streams.remove(owner) else { return };
        if let Some(answer) = open.answer.take() {
            let _ = answer.send(Err(reason.clone()));
        }
        if let Some(id) = owner.page() {
            (self.emit)(Message::StreamFailed { id, reason });
        }
    }

    /// The usenet engine for `servers`; one started for others stops, ending its streams.
    fn usenet_engine(&mut self, servers: &[String]) -> Result<Arc<usenet_engine::Engine>, String> {
        if let Some(running) = self.usenet.as_ref().filter(|u| u.servers == servers) {
            return Ok(running.engine.clone());
        }
        if self.usenet.take().is_some() {
            let usenet: Vec<Owner> = self
                .streams
                .iter()
                .filter(|(_, o)| matches!(o.what, What::Usenet { .. }))
                .map(|(owner, _)| owner.clone())
                .collect();
            for owner in usenet {
                self.fail(&owner, "the usenet servers changed".into());
            }
        }
        let settings = self.settings();
        let setup = usenet::Setup {
            cache: share(&settings),
            route: self.way_out()?,
        };
        let engine = usenet::start(&self.dir, self.profile, servers, &setup)?;
        log::info!("usenet engine started");
        self.usenet = Some(Usenet {
            engine: engine.clone(),
            servers: servers.to_vec(),
        });
        Ok(engine)
    }

    fn server(&mut self) -> Result<&Server, String> {
        if self.server.is_none() {
            let server = Server::bind(SocketAddr::from(([127, 0, 0, 1], 0))).map_err(|e| e.to_string())?;
            self.server = Some(server);
        }
        Ok(self.server.as_ref().expect("bound"))
    }

    /// Drops the torrent of a stream that never got ready, which would otherwise go on
    /// looking for peers.
    fn close(&mut self, owner: &Owner) {
        let Some(open) = self.streams.remove(owner) else {
            return;
        };
        let Some((hash, _)) = open.torrent() else { return };
        let ready = open.ready;
        drop(open);
        let shared = self.streams.values().any(|o| o.torrent().is_some_and(|(h, _)| h == hash));
        if let (false, false, Some(running)) = (ready, shared, &self.running) {
            let _ = running.engine.remove(hash);
        }
    }

    fn event(&mut self, event: Event) {
        let stream = match &event {
            Event::StreamReady { stream, .. }
            | Event::StreamFailed { stream, .. }
            | Event::StreamFiles { stream, .. }
            | Event::Corrupt { stream }
            | Event::Verdict { stream, .. }
            | Event::Readable { stream } => *stream,
            _ => return,
        };
        let Some((owner, open)) = self
            .streams
            .iter_mut()
            .find(|(_, o)| o.torrent().is_some_and(|(_, s)| s.id() == stream))
        else {
            return;
        };
        let page = owner.page();
        let Some((hash, torrent)) = open.torrent() else { return };
        let torrent = torrent.clone();
        match event {
            Event::StreamReady { name, .. } => {
                if let Some(server) = &self.server {
                    open.route = Some(server.publish(torrent, &name));
                }
            }
            Event::Readable { .. } => open.readable = true,
            Event::StreamFiles { files, .. } => {
                let owner = owner.clone();
                let files = files
                    .into_iter()
                    .map(|f| message::FileChoice {
                        selector: f.index.to_string(),
                        name: f.path,
                        size: f.length,
                    })
                    .collect();
                match page {
                    Some(id) => (self.emit)(Message::StreamFiles { id, files }),
                    None => self.pick(owner, files),
                }
                return;
            }
            Event::StreamFailed { reason, .. } => {
                log::info!("torrent {} failed: {reason}", short(hash));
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
                log::info!("torrent {}: {verdict:?}", short(hash));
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
            log::info!("torrent {} readable", short(hash));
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
            let Owner::Page(id) = owner else { continue };
            let stats = match &open.what {
                What::Torrent { stream: s, .. } => stream::Source::stats(&**s),
                What::Usenet { stream: Some(s), .. } => stream::Source::stats(&**s),
                What::Usenet { stream: None, .. } => Some(importing(open.bitrate)),
            };
            if let Some(stats) = stats {
                (self.emit)(Message::StreamStats {
                    id: id.clone(),
                    stats,
                });
            }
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
        let route = self.way_out()?;
        let mut config = Config::new(self.profile);
        config.disk = share(&settings);
        config.upload_rate = settings.upload.unwrap_or(u64::MAX);
        config.listen = settings.incoming.then_some(0);
        if let Some(version) = settings.client_version.as_deref() {
            config.identity = Identity::aiostreams(version);
        }
        let options = Options {
            state: Some(self.dir.clone()),
            // The router forwards to this device, not to a VPN's address.
            map_port: settings.incoming && route.is_direct(),
            route: Some(route),
            ..Options::default()
        };
        self.server()?;
        let engine = Arc::new(Engine::start_with(config, options).map_err(|e| e.to_string())?);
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
            events,
        });
        Ok(engine)
    }

    fn settings(&self) -> Settings {
        self.settings
            .clone()
            .unwrap_or_else(|| defaults(self.profile))
    }

    /// Returns once the engines have let go of their state folders, so the next can take
    /// them.
    fn stop(&mut self) {
        self.streams.clear();
        self.server = None;
        if self.usenet.take().is_some() {
            log::info!("usenet engine stopped");
        }
        if let Some(Running { engine, events }) = self.running.take() {
            drop(engine);
            let _ = events.join();
            log::info!("torrent engine stopped");
        }
        // A VPN's tunnel closes with the engines that used it.
        self.way_out = None;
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
        Profile::Tv | Profile::Lite | Profile::Server => 0,
    };
    Settings {
        upload: (upload != u64::MAX).then_some(upload),
        cache,
        incoming: false,
        torrent: true,
        usenet: true,
        vpn: None,
        client_version: None,
    }
}

/// Each engine's part of the disk cache: all of it while the page plays one kind alone.
fn share(settings: &Settings) -> u64 {
    match settings.torrent && settings.usenet {
        true => settings.cache / 2,
        false => settings.cache,
    }
}

/// A usenet stream before its file is served.
fn importing(bitrate: Option<u64>) -> Stats {
    Stats {
        kind: "usenet",
        state: State::Starting,
        waiting: Some(Waiting::Details),
        problem: None,
        bitrate,
        buffered: Default::default(),
        rate: Default::default(),
        sources: Default::default(),
        detail: Default::default(),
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
