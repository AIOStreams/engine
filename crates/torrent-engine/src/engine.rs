use crate::Error;
use crate::disk::{CacheSize, Disk, Folders};
use crate::reactor::{Command, Reactor, WAKER};
use crate::state::{LastOutcome, State};
use crate::stream::Stream;
use crate::workers::Workers;
use mio::{Poll, Waker};
use net::{PortMap, Route, Sockets};
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, Sender, channel, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use torrent::{
    Config, Counts, Event, FileChoice, InfoHash, LSD_GROUP, Metainfo, Profile, Session, Source,
    StreamOptions, Time, TorrentStats, Totals, Traffic,
};

/// For HTTP trackers and web seeds.
const HTTP_TIMEOUT: Duration = Duration::from_secs(15);

pub(crate) struct Shared {
    commands: Sender<Command>,
    waker: Arc<Waker>,
}

impl Shared {
    pub fn send(&self, command: Command) -> bool {
        self.commands.send(command).is_ok() && self.waker.wake().is_ok()
    }

    pub fn call<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Session, Time) -> R + Send + 'static,
    ) -> Result<R, Error> {
        let (tx, rx) = sync_channel(1);
        let call = Box::new(move |session: &mut Session, now: Time| {
            let _ = tx.send(f(session, now));
        });
        if !self.send(Command::Call(call)) {
            return Err(Error::Stopped);
        }
        rx.recv().map_err(|_| Error::Stopped)
    }
}

/// Torrents streamed on native sockets: one reactor thread, plus workers for
/// hashing, name lookups and HTTP trackers.
pub struct Engine {
    shared: Arc<Shared>,
    can_keep: bool,
    _port_map: Option<PortMap>,
    state: Option<Arc<State>>,
    /// The disk cache's size and budget, when there is one.
    cache: Option<(Arc<CacheSize>, u64)>,
    cache_dir: Option<PathBuf>,
    downloads: Option<PathBuf>,
    events: Mutex<Receiver<Event>>,
    thread: Option<JoinHandle<()>>,
}

/// How much of its budget the disk cache holds, and of how many torrents.
#[derive(Debug, Clone, Copy)]
pub struct CacheUsage {
    pub bytes: u64,
    pub budget: u64,
    pub torrents: u64,
}

/// What a host sets up around the engine.
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// Where metainfo, peers that sent good data and how each torrent went are kept
    /// between runs, so the next run starts warm.
    pub state: Option<PathBuf>,
    /// How traffic leaves; straight out when not given. Through a proxy that relays
    /// no datagrams there is no DHT and no UDP tracker, rather than traffic around it.
    pub route: Option<Arc<Route>>,
    /// Where the disk cache of `Config::disk` bytes goes; `cache` in the state
    /// folder when not given. Without either there is no disk cache.
    pub cache: Option<PathBuf>,
    /// Where kept torrents' files are written. Without it nothing can be kept.
    pub downloads: Option<PathBuf>,
    /// Ask the router to forward the listen port and open its IPv6 firewall to it, on a
    /// direct route.
    pub map_port: bool,
}

/// What trackers and the engine's memory say of a torrent.
#[derive(Debug, Clone)]
pub struct Scrape {
    pub hash: InfoHash,
    /// `None` when no tracker answered in time.
    pub counts: Option<Counts>,
    /// How it went the last time it was played here, while that is recent.
    pub last: Option<LastOutcome>,
}

impl Engine {
    pub fn start(config: Config) -> io::Result<Engine> {
        Engine::start_with(config, Options::default())
    }

    pub fn start_with(mut config: Config, options: Options) -> io::Result<Engine> {
        let state = options.state.map(State::open).transpose()?.map(Arc::new);
        let route = options.route.unwrap_or_else(|| Arc::new(Route::direct()));
        let poll = Poll::new()?;
        let waker = Arc::new(Waker::new(poll.registry(), WAKER)?);
        let (commands, command_rx) = channel();
        let (events_tx, events) = channel();
        let (done_tx, done_rx) = channel();
        let hashers = match config.profile {
            Profile::Desktop | Profile::Server => 2,
            _ => 1,
        };
        let cache = options
            .cache
            .or_else(|| state.as_ref().map(|s| s.dir().join("cache")));
        if cache.is_none() {
            config.disk = 0;
        }
        let records = state
            .as_ref()
            .map(|s| s.dir().join("kept"))
            .or_else(|| options.downloads.as_ref().map(|d| d.join(".kept")))
            .or_else(|| cache.as_ref().map(|c| c.join("kept")));
        if let Some(state) = &state {
            let (cache, records) = (cache.clone(), records.clone());
            state.sweep(|hash| {
                let name = hash.to_string();
                cache.as_ref().is_some_and(|c| c.join(&name).exists())
                    || records.as_ref().is_some_and(|r| r.join(&name).exists())
            });
        }
        let can_keep = options.downloads.is_some();
        let cache_size = Arc::new(CacheSize::default());
        let cache_dir = cache.clone();
        let downloads = options.downloads.clone();
        let disk = match records {
            Some(records) if config.disk > 0 || can_keep => {
                let folders = Folders {
                    cache: cache
                        .filter(|_| config.disk > 0)
                        .map(|dir| (dir, config.disk)),
                    downloads: options.downloads,
                    records,
                };
                Some(Disk::start(folders, done_tx.clone(), waker.clone(), cache_size.clone())?)
            }
            _ => None,
        };
        let cache_usage = (disk.is_some() && config.disk > 0).then_some((cache_size, config.disk));
        let http = route.http(config.identity.agent.clone(), HTTP_TIMEOUT);
        let workers = Workers::start(hashers, 2, http, done_tx, waker.clone());
        config.ipv6 &= route.has_v6();
        let mut sockets = Sockets::new(poll.registry(), route.clone(), waker.clone(), config.ipv6)?;
        if let Some(port) = config.listen {
            config.listen = Some(sockets.listen(port)?);
        }
        if config.lsd {
            sockets.join_local(LSD_GROUP);
        }
        let port_map = config
            .listen
            .filter(|_| options.map_port && route.is_direct())
            .map(|port| PortMap::start(port, config.ipv6));
        let mut session = Session::new(config, random_seed(), Time::ZERO);
        if let Some(state) = &state {
            session.add_dht_nodes(state.dht_nodes());
        }
        let reactor = Reactor::new(
            poll,
            session,
            sockets,
            command_rx,
            done_rx,
            events_tx,
            workers,
            disk,
            state.clone(),
        );
        let thread = thread::Builder::new()
            .name("torrent-reactor".into())
            .spawn(move || reactor.run())?;
        Ok(Engine {
            shared: Arc::new(Shared { commands, waker }),
            can_keep,
            _port_map: port_map,
            state,
            cache: cache_usage,
            cache_dir,
            downloads,
            events: Mutex::new(events),
            thread: Some(thread),
        })
    }

    /// Adds a torrent, or merges what `source` brings into one already added.
    pub fn add(&self, source: Source) -> Result<InfoHash, Error> {
        let source = self.remembered(source);
        self.shared
            .call(move |session, now| session.add(source, now))
    }

    /// `source` with the metainfo and good peers an earlier run kept.
    fn remembered(&self, source: Source) -> Source {
        let Some(state) = &self.state else {
            return source;
        };
        let hash = source.info_hash();
        let mut known = state
            .metainfo(hash)
            .and_then(|bytes| Source::torrent(&bytes).ok())
            .unwrap_or_else(|| Source::hash(hash));
        for peer in state.peers(hash) {
            known = known.peer(peer);
        }
        source.merge(known)
    }

    /// Keeps a torrent's files, all of them or those listed, in the download folder.
    pub fn keep(&self, hash: InfoHash, files: Option<Vec<usize>>) -> Result<(), Error> {
        let prior = self.prior(hash)?;
        Ok(self
            .shared
            .call(move |session, now| session.keep(hash, files, prior, now))??)
    }

    /// Adds a torrent and keeps all its files at once, so one already complete and past
    /// its seeding goal never reaches the network.
    pub fn add_kept(&self, source: Source) -> Result<InfoHash, Error> {
        let source = self.remembered(source);
        let prior = self.prior(source.info_hash())?;
        Ok(self.shared.call(move |session, now| {
            let hash = session.add(source, now);
            session.keep(hash, None, prior, now).map(|()| hash)
        })??)
    }

    fn prior(&self, hash: InfoHash) -> Result<Totals, Error> {
        if !self.can_keep {
            return Err(Error::NoDownloadFolder);
        }
        Ok(self
            .state
            .as_ref()
            .map(|s| s.totals(hash))
            .unwrap_or_default())
    }

    pub fn remove(&self, hash: InfoHash) -> Result<(), Error> {
        self.shared
            .call(move |session, now| session.remove(hash, now))
    }

    /// Removes a torrent and deletes its kept files and cached pieces.
    pub fn delete(&self, hash: InfoHash) -> Result<(), Error> {
        if !self.shared.send(Command::Delete(hash)) {
            return Err(Error::Stopped);
        }
        Ok(())
    }

    /// Every torrent added, with its stats.
    pub fn torrents(&self) -> Result<Vec<(InfoHash, TorrentStats)>, Error> {
        self.shared.call(|session, _| {
            let hashes: Vec<InfoHash> = session.torrents().collect();
            hashes
                .into_iter()
                .filter_map(|h| Some((h, session.stats(h)?)))
                .collect()
        })
    }

    /// Starts streaming one file of a torrent already added.
    pub fn open(
        &self,
        hash: InfoHash,
        choice: FileChoice,
        opts: StreamOptions,
    ) -> Result<Stream, Error> {
        let id = self
            .shared
            .call(move |session, now| session.open(hash, choice, opts, now))??;
        Ok(Stream::new(self.shared.clone(), id))
    }

    pub fn stats(&self, hash: InfoHash) -> Result<Option<TorrentStats>, Error> {
        self.shared.call(move |session, _| session.stats(hash))
    }

    pub fn traffic(&self) -> Result<Traffic, Error> {
        self.shared.call(|session, _| session.traffic())
    }

    pub fn cache(&self) -> Option<CacheUsage> {
        self.cache.as_ref().map(|(size, budget)| CacheUsage {
            bytes: size.bytes.load(Ordering::Relaxed),
            budget: *budget,
            torrents: size.torrents.load(Ordering::Relaxed),
        })
    }

    /// Bytes of kept torrents' files, and of their metainfo, records and peers.
    pub fn stored_bytes(&self) -> (u64, u64) {
        let skip: Vec<&Path> = self.cache_dir.as_deref().into_iter().collect();
        let state = self.state.as_ref().map_or(0, |s| tree_bytes(s.dir(), &skip));
        match self.downloads.as_deref() {
            // Records go here when there is no state folder.
            Some(d) => {
                let records = d.join(".kept");
                (tree_bytes(d, &[&records]), state + tree_bytes(&records, &[]))
            }
            None => (0, state),
        }
    }

    pub fn metainfo(&self, hash: InfoHash) -> Result<Option<Arc<Metainfo>>, Error> {
        self.shared.call(move |session, _| session.metainfo(hash))
    }

    /// Seeders and leechers of each torrent from its trackers, without joining any
    /// swarm, with how each last went here.
    pub fn scrape(&self, sources: Vec<Source>, within: Duration) -> Result<Vec<Scrape>, Error> {
        let (reply, rx) = sync_channel(1);
        if !self.shared.send(Command::Scrape {
            sources,
            within,
            reply,
        }) {
            return Err(Error::Stopped);
        }
        let counts = rx.recv().map_err(|_| Error::Stopped)?;
        Ok(counts
            .into_iter()
            .map(|(hash, counts)| Scrape {
                hash,
                counts,
                last: self.state.as_ref().and_then(|s| s.last(hash)),
            })
            .collect())
    }

    /// What the engine reports, for one consumer at a time.
    pub fn events(&self) -> MutexGuard<'_, Receiver<Event>> {
        self.events.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Hands what the engine reports to one reader for good, so that reader needn't
    /// hold the engine; it ends once the engine stops. `events` gets nothing after.
    pub fn take_events(&self) -> Receiver<Event> {
        std::mem::replace(&mut *self.events(), channel().1)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.shared.send(Command::Stop);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn tree_bytes(path: &Path, skip: &[&Path]) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() && !skip.contains(&e.path().as_path()) => tree_bytes(&e.path(), skip),
            Ok(m) if m.is_file() => m.len(),
            _ => 0,
        })
        .sum()
}

fn random_seed() -> u64 {
    let mut h = RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos()),
    );
    h.finish()
}
