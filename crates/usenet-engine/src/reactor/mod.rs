mod audit;
mod reading;

pub(crate) use audit::Audited;
pub(crate) use reading::Sized;

use crate::disk::{Disk, Loaded};
use crate::repair::blocks_of;
use crate::stats::{ReaderStatus, StreamStatus};
use audit::Auditing;
use reading::{Open, Sizing, Waiting};
use mio::{Events, Poll, Token};
use net::Sockets;
use usenet::ids::IdMap;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, SyncSender, TryRecvError};
use std::time::{Duration, Instant};
use usenet::Time;
use usenet::archive::Stop;
use usenet::article::Article;
use usenet::census::{self, Census, Judgement, Snapshot, Trust};
use usenet::fetch::{self, Action, Ask, FetchError, FetchId, Priority, Probed, Request, Session, Stored};
use usenet::filetype::{self, Category};
use usenet::holes::{Damage, Kind, Lost, Runs, Verdict};
use usenet::layout::{Layout, Moves};
use usenet::nzb::{ContentHash, Nzb};
use usenet::read::{Check, Part, Read, Reader, Release};

pub(crate) const WAKER: Token = Token(0);

/// How long bytes may pile up in the sockets while nothing waits on them, so one wakeup
/// reads many packets.
const REST: Duration = Duration::from_millis(10);

pub(crate) type Fetched = Result<Arc<Article>, FetchError>;

/// Where a fetch's article goes: its own channel, or one shared by many fetches, tagged.
pub(crate) enum Reply {
    One(SyncSender<Fetched>),
    Tagged(u64, Sender<(u64, Fetched)>),
}

impl Reply {
    fn send(self, result: Fetched) {
        match self {
            Reply::One(tx) => {
                let _ = tx.try_send(result);
            }
            Reply::Tagged(tag, tx) => {
                let _ = tx.send((tag, result));
            }
        }
    }
}

pub(crate) enum Command {
    Fetch { ticket: u64, request: Request, reply: Reply },
    Probe { id: String, ask: Ask, providers: Vec<usize>, reply: SyncSender<Probed> },
    Cancel(u64),
    Call(Box<dyn FnOnce(&mut Session) + Send>),
    Release { id: u64, release: Box<Release> },
    DropRelease(u64),
    /// A reader of `target`, one file of a release, which its readers share damage for.
    OpenReader { id: u64, release: u64, target: u64, layout: Layout, checks: Vec<Check>, window: u32, background: bool },
    DropTarget(u64),
    Bound { reader: u64, end: u64 },
    Read { reader: u64, offset: u64, max: u64, reply: SyncSender<Answer> },
    DropReader(u64),
    Stats { target: u64, reply: SyncSender<StreamStatus> },
    Size { release: u64, file: u32, reply: SyncSender<Sized> },
    Warm { release: u64, layout: Layout },
    /// A census of an NZB, `width` checks at a time; `dead` hears if the post looks dead.
    Census {
        id: u64,
        of: Audited,
        width: usize,
        samples: Option<u32>,
        priority: Priority,
        dead: Option<Reply>,
        targets: Vec<(String, Vec<u32>)>,
        lifetime: Option<Duration>,
        repairs: bool,
    },
    /// A census's findings so far, and whether it is done.
    CensusSnapshot { id: u64, reply: SyncSender<Option<(Snapshot, bool)>> },
    /// Fewer checks at a time, at a lower priority, as an import's census once it ends;
    /// `targets` are the files it is judged for.
    NarrowCensus { id: u64, width: usize, priority: Priority, targets: Vec<(String, Vec<u32>)> },
    CensusReads { id: u64, release: u64 },
    CancelCensus(u64),
    Stop,
}

/// What the engine reports as it goes.
#[derive(Debug, Clone)]
pub enum Event {
    /// An article of a release no provider gives, padded with zeros or the end of its file.
    Hole {
        release: ContentHash,
        file: u32,
        segment: u32,
        kind: Kind,
        /// Why the file can't take it, when it wasn't padded.
        failed: Option<&'static str>,
    },
    /// A census finished, or ended without finishing.
    Census { id: u64, release: ContentHash, snapshot: Snapshot, judgement: Judgement },
    /// An article a player read decoded to all zeros.
    Zeroed { release: ContentHash, file: u32, segment: u32 },
    /// Volumes found posted under each other's numbers: all the release's moves so far.
    Moved { release: ContentHash, moves: Moves },
}

/// A read's answer, with the file's padded ranges as they stand.
pub(crate) struct Answer {
    pub read: Read,
    pub padded: Vec<(u64, u64)>,
}

/// What one file's readers took, for its stats.
#[derive(Clone, Copy, Default)]
struct Flow {
    /// Bytes handed to them.
    delivered: u64,
    /// Articles that came for them, and their decoded bytes.
    articles: u64,
    received: u64,
}

/// Where articles that aren't fetched are read from, and their reads report.
pub(crate) struct Disks {
    pub cache: Option<Disk>,
    pub local: Option<Arc<Disk>>,
    pub done: Receiver<Loaded>,
}

/// The one thread that owns the session and its sockets.
pub(crate) struct Reactor {
    poll: Poll,
    session: Session,
    sockets: Sockets,
    commands: Receiver<Command>,
    disk: Option<Disk>,
    local: Option<Arc<Disk>>,
    done: Receiver<Loaded>,
    clock: Instant,
    tickets: IdMap<u64, FetchId>,
    replies: IdMap<FetchId, (u64, Reply)>,
    probes: IdMap<FetchId, SyncSender<Probed>>,
    releases: IdMap<u64, Release>,
    readers: IdMap<u64, Open>,
    /// Fetches for readers, both ways.
    reads: IdMap<FetchId, (u64, Part)>,
    parts: IdMap<(u64, Part), FetchId>,
    sizings: IdMap<FetchId, Sizing>,
    targets: IdMap<u64, Damage>,
    flows: IdMap<u64, Flow>,
    /// Checks a file's readers passed, which its later readers needn't make again.
    verified: IdMap<u64, Vec<bool>>,
    events: Sender<Event>,
    trust: Trust,
    censuses: IdMap<u64, Auditing>,
    census_of: IdMap<FetchId, u64>,
}

/// The session as the sockets see it.
struct Core<'a> {
    session: &'a mut Session,
    now: Time,
}

impl Reactor {
    pub fn new(
        poll: Poll,
        session: Session,
        sockets: Sockets,
        commands: Receiver<Command>,
        disks: Disks,
        events: Sender<Event>,
    ) -> Reactor {
        Reactor {
            poll,
            session,
            sockets,
            commands,
            disk: disks.cache,
            local: disks.local,
            done: disks.done,
            clock: Instant::now(),
            tickets: IdMap::default(),
            replies: IdMap::default(),
            probes: IdMap::default(),
            releases: IdMap::default(),
            readers: IdMap::default(),
            reads: IdMap::default(),
            parts: IdMap::default(),
            sizings: IdMap::default(),
            targets: IdMap::default(),
            flows: IdMap::default(),
            verified: IdMap::default(),
            events,
            trust: Trust::default(),
            censuses: IdMap::default(),
            census_of: IdMap::default(),
        }
    }

    fn now(&self) -> Time {
        Time::from_micros(self.clock.elapsed().as_micros() as u64)
    }

    pub fn run(mut self) {
        let mut events = Events::with_capacity(1024);
        let mut rest = false;
        loop {
            // Commands unpark the thread, so only socket bytes wait out the rest.
            if rest {
                std::thread::park_timeout(REST);
            }
            let now = self.now();
            // Timers are only ever set ahead, so this stays the next one through the turn.
            let deadline = self.session.deadline();
            let timeout = match self.sockets.busy() {
                true => Some(Duration::ZERO),
                false => deadline.map(|at| at.since(now)),
            };
            let polled = Instant::now();
            if let Err(e) = self.poll.poll(&mut events, timeout)
                && e.kind() != ErrorKind::Interrupted
            {
                log::error!("poll failed: {e}");
                return;
            }
            // Only while bytes come often: after a long wait, resting adds a wakeup.
            let streaming = polled.elapsed() < REST && events.iter().any(|e| e.token() != WAKER);
            let now = self.now();
            let mut core = Core {
                session: &mut self.session,
                now,
            };
            self.sockets.tick(&mut core);
            for event in events.iter() {
                self.sockets.ready(event, &mut core);
            }
            self.sockets.pump(&mut core);
            if !self.handle_commands(now) {
                return;
            }
            while let Ok(Loaded { load, article }) = self.done.try_recv() {
                self.session.loaded(load, article, now);
            }
            if deadline.is_some_and(|at| now >= at) {
                self.session.tick(now);
            }
            // An article a reader takes can start its next fetches, and a cached one
            // answers at once; a census's probes go out on the next perform.
            loop {
                self.perform(now);
                let forwarded = self.forward_events(now);
                if !self.audit(now) && !forwarded {
                    break;
                }
            }
            rest = streaming && !self.sockets.busy() && self.unwatched();
        }
    }

    /// Whether only read-ahead well ahead of its player, and background checks, are in
    /// flight.
    fn unwatched(&self) -> bool {
        self.replies.is_empty()
            && self.probes.is_empty()
            && self.sizings.is_empty()
            && self.readers.values().all(|r| r.waiting.is_none() && r.reader.ahead())
            && self.censuses.values().all(|a| a.priority == Priority::Idle)
    }

    fn handle_commands(&mut self, now: Time) -> bool {
        loop {
            match self.commands.try_recv() {
                Ok(Command::Fetch { ticket, request, reply }) => {
                    let fetch = self.session.fetch(request, now);
                    self.tickets.insert(ticket, fetch);
                    self.replies.insert(fetch, (ticket, reply));
                }
                Ok(Command::Probe { id, ask, providers, reply }) => {
                    let fetch = self.session.probe(id, 0, ask, providers, Priority::High, now);
                    self.probes.insert(fetch, reply);
                }
                Ok(Command::Cancel(ticket)) => {
                    if let Some(fetch) = self.tickets.remove(&ticket) {
                        self.replies.remove(&fetch);
                        self.session.cancel(fetch);
                    }
                }
                Ok(Command::Call(f)) => f(&mut self.session),
                Ok(Command::Release { id, release }) => {
                    self.releases.insert(id, *release);
                }
                Ok(Command::DropRelease(id)) => {
                    self.releases.remove(&id);
                }
                Ok(Command::OpenReader { id, release, target, layout, checks, window, background }) => {
                    if let Some(r) = self.releases.get(&release) {
                        self.targets.entry(target).or_insert_with(|| Damage::new(layout.size(), &r.holes));
                        self.flows.entry(target).or_default();
                        let window = if background { 1 } else { window };
                        let mut reader = Reader::new(r, layout, checks, window);
                        if let Some(passed) = self.verified.get(&target) {
                            reader.take_passed(passed);
                        }
                        let open = Open {
                            release,
                            target,
                            reader,
                            waiting: None,
                            background,
                        };
                        self.readers.insert(id, open);
                        self.share();
                    }
                }
                Ok(Command::DropTarget(id)) => {
                    self.targets.remove(&id);
                    self.flows.remove(&id);
                    self.verified.remove(&id);
                }
                Ok(Command::Bound { reader, end }) => {
                    if let Some(open) = self.readers.get_mut(&reader) {
                        open.reader.bound(end);
                    }
                }
                Ok(Command::Read { reader, offset, max, reply }) => match self.readers.get_mut(&reader) {
                    Some(open) => {
                        open.waiting = Some(Waiting { offset, max, reply, since: now });
                        self.pump(reader, now);
                    }
                    None => {
                        let read = Read::Failed(Stop::Bad("the reader is closed"));
                        let _ = reply.try_send(Answer { read, padded: Vec::new() });
                    }
                },
                Ok(Command::DropReader(id)) => self.drop_reader(id),
                Ok(Command::Stats { target, reply }) => {
                    let _ = reply.try_send(self.stream_status(target, now));
                }
                Ok(Command::Size { release, file, reply }) => match self.releases.get(&release) {
                    Some(r) if r.known_size(file).is_some() => {
                        let _ = reply.try_send(Ok(r.known_size(file)));
                    }
                    Some(_) => self.size_from(release, Part { file, segment: 0 }, reply, now),
                    None => {
                        let _ = reply.try_send(Ok(None));
                    }
                },
                // Fetched into memory for a player who may come; nothing waits for it.
                Ok(Command::Warm { release, layout }) => {
                    if let Some(r) = self.releases.get(&release)
                        && let Some(part) = r.first_part(&layout)
                    {
                        let request = Request {
                            priority: Priority::Low,
                            ..r.request(part)
                        };
                        self.session.fetch(request, now);
                    }
                }
                Ok(Command::Census { id, of, width, samples, priority, dead, targets, lifetime, repairs }) => {
                    let nzb = match &of {
                        Audited::Nzb(nzb) => Some(&**nzb),
                        Audited::Release(r) => self.releases.get(r).map(|r| &r.nzb),
                    };
                    if let Some(nzb) = nzb {
                        let par2: Vec<bool> = nzb
                            .files
                            .iter()
                            .map(|f| filetype::detect(&[], f.name.as_deref()).category == Category::Par2)
                            .collect();
                        let providers = self.session.provider_ids().len();
                        let census = Census::new(nzb, &par2, providers, width, samples);
                        let until = lifetime.map(|l| now + l);
                        let repairable = match repairs {
                            true => nzb.files.iter().filter_map(|f| blocks_of(f.name.as_deref()?)).sum(),
                            false => 0,
                        };
                        let a = Auditing { census, of, priority, probes: IdMap::default(), dead, targets, until, judged: 0, repairable };
                        self.censuses.insert(id, a);
                    }
                }
                Ok(Command::CensusSnapshot { id, reply }) => {
                    let answer = self.censuses.get(&id).map(|a| (a.census.snapshot(), a.census.finished()));
                    let _ = reply.try_send(answer);
                }
                Ok(Command::NarrowCensus { id, width, priority, targets }) => {
                    if let Some(a) = self.censuses.get_mut(&id) {
                        a.census.narrow(width);
                        a.priority = priority;
                        a.targets = targets;
                    }
                }
                Ok(Command::CensusReads { id, release }) => {
                    if let (Some(a), Some(r)) = (self.censuses.get_mut(&id), self.releases.get(&release))
                        && matches!(&a.of, Audited::Nzb(nzb) if nzb.hash == r.nzb.hash)
                    {
                        a.of = Audited::Release(release);
                    }
                }
                Ok(Command::CancelCensus(id)) => {
                    if let Some(mut a) = self.censuses.remove(&id) {
                        a.census.cancel(&mut self.trust);
                        for fetch in a.probes.into_keys() {
                            self.census_of.remove(&fetch);
                            self.session.cancel(fetch);
                        }
                    }
                }
                Ok(Command::Stop) | Err(TryRecvError::Disconnected) => return false,
                Err(TryRecvError::Empty) => return true,
            }
        }
    }

    fn perform(&mut self, now: Time) {
        while let Some(action) = self.session.poll_action() {
            let mut core = Core {
                session: &mut self.session,
                now,
            };
            match action {
                Action::Resolve { id, host, port } => self.sockets.resolve(id, &host, port, &mut core),
                Action::Connect { conn, addr } => self.sockets.connect(conn, addr, &mut core),
                Action::Flush(conn) => self.sockets.flush(conn, &mut core),
                Action::Close(conn) => self.sockets.close(conn),
                Action::Load { load, id, part, at } => {
                    let disk = match at {
                        Stored::Cache(_) => self.disk.as_ref(),
                        Stored::Kept(_) => self.local.as_deref(),
                    };
                    match disk {
                        Some(disk) => disk.load(load, id, part, at),
                        None => self.session.loaded(load, None, now),
                    }
                }
                Action::Store { id, article, at } => {
                    if let Some(disk) = &self.disk {
                        disk.store(id, article, at);
                    }
                }
            }
        }
    }

    /// Hands fetched articles to whoever asked; whether there were any.
    fn forward_events(&mut self, now: Time) -> bool {
        let mut any = false;
        while let Some(event) = self.session.poll_event() {
            any = true;
            match event {
                fetch::Event::Fetched { fetch, result } => {
                    if let Some((ticket, reply)) = self.replies.remove(&fetch) {
                        self.tickets.remove(&ticket);
                        reply.send(result);
                    } else if let Some((reader, part)) = self.reads.remove(&fetch) {
                        self.parts.remove(&(reader, part));
                        if let Some(open) = self.readers.get_mut(&reader) {
                            if let (Ok(article), Some(flow)) = (&result, self.flows.get_mut(&open.target)) {
                                flow.articles += 1;
                                flow.received += article.data.len() as u64;
                            }
                            if let Ok(article) = &result
                                && article.is_zeroed()
                                && let Some(release) = self.releases.get(&open.release)
                            {
                                let (file, segment) = (part.file, part.segment);
                                let _ = self.events.send(Event::Zeroed { release: release.nzb.hash, file, segment });
                            }
                            open.reader.fetched(part, result);
                        }
                        self.pump(reader, now);
                    } else if let Some(sizing) = self.sizings.remove(&fetch) {
                        self.sized(sizing, result, now);
                    }
                }
                fetch::Event::Probed { fetch, result } => {
                    if let Some(reply) = self.probes.remove(&fetch) {
                        let _ = reply.try_send(result);
                    } else if let Some(id) = self.census_of.remove(&fetch)
                        && let Some(a) = self.censuses.get_mut(&id)
                        && let Some(tag) = a.probes.remove(&fetch)
                    {
                        a.census.answer(tag, result, &mut self.trust);
                    }
                }
            }
        }
        any
    }

}

impl net::Handler for Core<'_> {
    fn recv_bufs(&mut self, id: u64) -> Option<[&mut [u8]; 2]> {
        self.session.receive_buf(id).map(|buf| [buf, &mut []])
    }

    fn received(&mut self, id: u64, n: usize) {
        self.session.received(id, n, self.now);
    }

    fn send_buf(&mut self, id: u64) -> &[u8] {
        self.session.send_buf(id)
    }

    fn sent(&mut self, id: u64, n: usize) {
        self.session.sent(id, n);
    }

    fn connected(&mut self, id: u64) {
        self.session.connected(id, self.now);
    }

    fn closed(&mut self, id: u64, why: Option<&str>) {
        self.session.closed(id, why, self.now);
    }

    fn incoming(&mut self, _: SocketAddr) -> Option<u64> {
        None
    }

    fn datagram(&mut self, _: SocketAddr, _: &[u8]) {}

    fn resolved(&mut self, id: u64, addrs: net::Lookup) {
        self.session.resolved(id, addrs, self.now);
    }

    fn online(&mut self, _: bool) {}
}
