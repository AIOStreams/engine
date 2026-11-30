use crate::Error;
use crate::disk::Disk;
use crate::reactor::{Command, Disks, Event, Fetched, Reactor, Reply, WAKER};
use crate::releases::Releases;
use mio::{Poll, Waker};
use net::{Route, Sockets};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel, sync_channel};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle, Thread};
use std::time::Duration;
use usenet::Time;
use usenet::article::Article;
use usenet::fetch::disk::Layout;
use usenet::fetch::{self, Ask, Probed, ProviderConfig, Request, Session};
use usenet::memory::Memory;

/// Wakes the reactor from its poll, or from resting while sockets fill.
pub(crate) struct Wake {
    waker: Arc<Waker>,
    reactor: OnceLock<Thread>,
}

impl Wake {
    pub fn wake(&self) -> io::Result<()> {
        if let Some(thread) = self.reactor.get() {
            thread.unpark();
        }
        self.waker.wake()
    }
}

pub(crate) struct Shared {
    commands: Sender<Command>,
    waker: Arc<Wake>,
    pub(crate) tickets: AtomicU64,
}

impl Shared {
    pub fn send(&self, command: Command) -> bool {
        self.commands.send(command).is_ok() && self.waker.wake().is_ok()
    }
}

/// What a host sets up around the engine.
#[derive(Debug, Clone)]
pub struct Options {
    pub fetch: fetch::Options,
    /// Bytes for articles in flight and in memory.
    pub memory: usize,
    /// How traffic leaves; straight out when not given.
    pub route: Option<Arc<Route>>,
    /// The folder for `fetch.disk_cache` bytes of articles; without it, none are kept.
    pub cache: Option<PathBuf>,
    /// The folder imported releases are kept in; without it, every open imports.
    pub state: Option<PathBuf>,
    pub census: CensusOptions,
}

/// How an import's census runs.
#[derive(Debug, Clone)]
pub struct CensusOptions {
    /// Whether imports run one.
    pub on: bool,
    /// How long an import waits past its end for the census to judge it.
    pub budget: Duration,
    /// Articles checked at a time while the import runs, and after.
    pub width: usize,
    pub shadow_width: usize,
    /// A spot check of this many articles rather than all of them.
    pub samples: Option<u32>,
    /// A census running longer than this ends with what it has, which judges nothing.
    pub lifetime: Option<Duration>,
    /// Repairs follow: damage a PAR2 set may rebuild is counted whole for them to plan
    /// from, rather than ending the census once it fails the release.
    pub repairs: bool,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            fetch: fetch::Options::default(),
            memory: 256 << 20,
            route: None,
            cache: None,
            state: None,
            census: CensusOptions {
                on: true,
                budget: Duration::ZERO,
                width: 40,
                shadow_width: 12,
                samples: None,
                lifetime: None,
                repairs: false,
            },
        }
    }
}

/// Articles from usenet providers: one reactor thread drives every connection.
pub struct Engine {
    pub(crate) shared: Arc<Shared>,
    memory: Memory,
    thread: Mutex<Option<JoinHandle<()>>>,
    pub(crate) releases: Option<Releases>,
    /// Articles the engine keeps itself: rebuilt by repairs, as no provider has them.
    pub(crate) local: Option<Arc<Disk>>,
    pub(crate) state: Option<PathBuf>,
    events: Mutex<Option<Receiver<Event>>>,
    pub(crate) census: CensusOptions,
}

impl Engine {
    pub fn start(providers: Vec<ProviderConfig>, mut options: Options) -> io::Result<Engine> {
        let route = options.route.unwrap_or_else(|| Arc::new(Route::direct()));
        let poll = Poll::new()?;
        let mio_waker = Arc::new(Waker::new(poll.registry(), WAKER)?);
        let sockets = Sockets::new(poll.registry(), route.clone(), mio_waker.clone(), route.has_v6())?;
        let waker = Arc::new(Wake {
            waker: mio_waker,
            reactor: OnceLock::new(),
        });
        let memory = Memory::new(options.memory);
        let woken = waker.clone();
        memory.on_release(Arc::new(move || {
            let _ = woken.wake();
        }));
        let (done_tx, done) = channel();
        let (local, kept) = match &options.state {
            Some(dir) => {
                // What repairs stopped part way had staged.
                let _ = std::fs::remove_dir_all(dir.join(crate::repair::STAGING));
                let (local, kept) = Disk::kept(dir.join("repairs"), memory.clone(), done_tx.clone(), waker.clone())?;
                (Some(Arc::new(local)), kept)
            }
            None => (None, Vec::new()),
        };
        let (disk, held) = match (options.cache, Layout::of(options.fetch.disk_cache)) {
            (Some(dir), Some(layout)) => {
                let (disk, held) = Disk::cache(dir, layout, memory.clone(), done_tx, waker.clone())?;
                (Some(disk), held)
            }
            _ => {
                options.fetch.disk_cache = 0;
                (None, Vec::new())
            }
        };
        let mut session = Session::new(providers, options.fetch, memory.clone(), Time::ZERO);
        session.restore_disk(held);
        session.add_local(kept);
        let (commands, command_rx) = channel();
        let (events_tx, events) = channel();
        let disks = Disks {
            cache: disk,
            local: local.clone(),
            done,
        };
        let reactor = Reactor::new(poll, session, sockets, command_rx, disks, events_tx);
        let thread = thread::Builder::new()
            .name("usenet-reactor".into())
            .spawn(move || reactor.run())?;
        let _ = waker.reactor.set(thread.thread().clone());
        Ok(Engine {
            shared: Arc::new(Shared {
                commands,
                waker,
                tickets: AtomicU64::new(0),
            }),
            memory,
            thread: Mutex::new(Some(thread)),
            releases: options.state.as_ref().map(|dir| Releases::new(dir.join("releases"))),
            local,
            state: options.state,
            events: Mutex::new(Some(events)),
            census: options.census,
        })
    }

    /// What the engine reports as it goes, for one listener.
    pub fn take_events(&self) -> Option<Receiver<Event>> {
        self.events.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    /// Starts fetching an article; dropping what comes back cancels it.
    pub fn fetch(&self, request: Request) -> Fetching {
        let ticket = self.shared.tickets.fetch_add(1, Ordering::Relaxed);
        let (reply, result) = sync_channel(1);
        let sent = self.shared.send(Command::Fetch {
            ticket,
            request,
            reply: Reply::One(reply),
        });
        Fetching {
            shared: self.shared.clone(),
            ticket,
            result,
            settled: !sent,
        }
    }

    /// Starts fetching an article whose result goes to `to`, tagged; returns the ticket
    /// that cancels it.
    pub fn fetch_tagged(&self, request: Request, tag: u64, to: Sender<(u64, Fetched)>) -> u64 {
        let ticket = self.shared.tickets.fetch_add(1, Ordering::Relaxed);
        self.shared.send(Command::Fetch {
            ticket,
            request,
            reply: Reply::Tagged(tag, to),
        });
        ticket
    }

    /// Asks `providers`, by index, as `ask` says; `None` when no answer came within `wait`.
    pub fn probe(&self, id: String, ask: Ask, providers: Vec<usize>, wait: Duration) -> Option<Probed> {
        let (reply, answer) = sync_channel(1);
        if !self.shared.send(Command::Probe { id, ask, providers, reply }) {
            return None;
        }
        answer.recv_timeout(wait).ok()
    }

    pub fn cancel(&self, ticket: u64) {
        self.shared.send(Command::Cancel(ticket));
    }

    pub fn memory(&self) -> &Memory {
        &self.memory
    }

    /// What each provider is doing, and how fetches found their articles.
    pub fn status(&self) -> Result<(Vec<fetch::ProviderStatus>, fetch::Caching), Error> {
        let (tx, rx) = sync_channel(1);
        let call = Box::new(move |session: &mut Session| {
            let _ = tx.send((session.status(), session.caching()));
        });
        if !self.shared.send(Command::Call(call)) {
            return Err(Error::Stopped);
        }
        rx.recv().map_err(|_| Error::Stopped)
    }

    /// Drops the articles in memory no one holds and gives their memory back.
    pub fn trim(&self) {
        let memory = self.memory.clone();
        self.shared.send(Command::Call(Box::new(move |session: &mut Session| {
            session.drop_cached();
            memory.trim();
        })));
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.shared.send(Command::Stop);
        if let Some(thread) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = thread.join();
        }
    }
}

pub struct Fetching {
    shared: Arc<Shared>,
    ticket: u64,
    result: Receiver<Result<Arc<Article>, fetch::FetchError>>,
    settled: bool,
}

impl Fetching {
    pub fn wait(&mut self, timeout: Duration) -> Result<Arc<Article>, Error> {
        if self.settled {
            return Err(Error::Stopped);
        }
        match self.result.recv_timeout(timeout) {
            Ok(result) => {
                self.settled = true;
                result.map_err(Error::Fetch)
            }
            Err(RecvTimeoutError::Timeout) => Err(Error::TimedOut),
            Err(RecvTimeoutError::Disconnected) => {
                self.settled = true;
                Err(Error::Stopped)
            }
        }
    }
}

impl Drop for Fetching {
    fn drop(&mut self) {
        if !self.settled {
            self.shared.send(Command::Cancel(self.ticket));
        }
    }
}
