use crate::disk::{Disk, Loaded, Job};
use mio::{Events, Poll, Token};
use net::Sockets;
use std::collections::HashMap;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, SyncSender, TryRecvError};
use std::time::{Duration, Instant};
use usenet::Time;
use usenet::archive::Stop;
use usenet::article::Article;
use usenet::fetch::{self, Action, FetchError, FetchId, Priority, Request, Session};
use usenet::holes::{Damage, Kind, Lost, Runs};
use usenet::layout::Layout;
use usenet::nzb::ContentHash;
use usenet::read::{Check, Part, Read, Reader, Release};

pub(crate) const WAKER: Token = Token(0);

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
    Cancel(u64),
    Call(Box<dyn FnOnce(&mut Session) + Send>),
    Release { id: u64, release: Box<Release> },
    DropRelease(u64),
    /// A reader of `target`, one file of a release, which its readers share damage for.
    OpenReader { id: u64, release: u64, target: u64, layout: Layout, checks: Vec<Check>, window: u32 },
    DropTarget(u64),
    Bound { reader: u64, end: u64 },
    Read { reader: u64, offset: u64, max: u64, reply: SyncSender<Answer> },
    DropReader(u64),
    Size { release: u64, file: u32, reply: SyncSender<Sized> },
    Warm { release: u64, layout: Layout },
    Stop,
}

/// A posted file's exact size, or `None` when no article shows it.
pub(crate) type Sized = Result<Option<u64>, FetchError>;

/// A fetch for a posted file's size.
struct Sizing {
    release: u64,
    part: Part,
    reply: SyncSender<Sized>,
}

/// A reader and the read it has yet to answer.
struct Open {
    release: u64,
    target: u64,
    reader: Reader,
    waiting: Option<Waiting>,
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
}

struct Waiting {
    offset: u64,
    max: u64,
    reply: SyncSender<Answer>,
}

/// A read's answer, with the file's padded ranges as they stand.
pub(crate) struct Answer {
    pub read: Read,
    pub padded: Vec<(u64, u64)>,
}

/// The one thread that owns the session and its sockets.
pub(crate) struct Reactor {
    poll: Poll,
    session: Session,
    sockets: Sockets,
    commands: Receiver<Command>,
    disk: Option<Disk>,
    done: Receiver<Loaded>,
    clock: Instant,
    tickets: HashMap<u64, FetchId>,
    replies: HashMap<FetchId, (u64, Reply)>,
    releases: HashMap<u64, Release>,
    readers: HashMap<u64, Open>,
    /// Fetches for readers, both ways.
    reads: HashMap<FetchId, (u64, Part)>,
    parts: HashMap<(u64, Part), FetchId>,
    sizings: HashMap<FetchId, Sizing>,
    targets: HashMap<u64, Damage>,
    events: Sender<Event>,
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
        disk: Option<Disk>,
        done: Receiver<Loaded>,
        events: Sender<Event>,
    ) -> Reactor {
        Reactor {
            poll,
            session,
            sockets,
            commands,
            disk,
            done,
            clock: Instant::now(),
            tickets: HashMap::new(),
            replies: HashMap::new(),
            releases: HashMap::new(),
            readers: HashMap::new(),
            reads: HashMap::new(),
            parts: HashMap::new(),
            sizings: HashMap::new(),
            targets: HashMap::new(),
            events,
        }
    }

    fn now(&self) -> Time {
        Time::from_micros(self.clock.elapsed().as_micros() as u64)
    }

    pub fn run(mut self) {
        let mut events = Events::with_capacity(1024);
        loop {
            let now = self.now();
            let timeout = if self.sockets.busy() {
                Duration::ZERO
            } else {
                self.session.deadline().since(now)
            };
            if let Err(e) = self.poll.poll(&mut events, Some(timeout))
                && e.kind() != ErrorKind::Interrupted
            {
                log::error!("poll failed: {e}");
                return;
            }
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
            if now >= self.session.deadline() {
                self.session.tick(now);
            }
            // An article a reader takes can start its next fetches, and a cached one
            // answers at once.
            loop {
                self.perform(now);
                if !self.forward_events(now) {
                    break;
                }
            }
        }
    }

    fn handle_commands(&mut self, now: Time) -> bool {
        loop {
            match self.commands.try_recv() {
                Ok(Command::Fetch { ticket, request, reply }) => {
                    let fetch = self.session.fetch(request, now);
                    self.tickets.insert(ticket, fetch);
                    self.replies.insert(fetch, (ticket, reply));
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
                Ok(Command::OpenReader { id, release, target, layout, checks, window }) => {
                    if let Some(r) = self.releases.get(&release) {
                        self.targets.entry(target).or_insert_with(|| Damage::new(layout.size(), &r.holes));
                        let open = Open {
                            release,
                            target,
                            reader: Reader::new(r, layout, checks, window),
                            waiting: None,
                        };
                        self.readers.insert(id, open);
                    }
                }
                Ok(Command::DropTarget(id)) => {
                    self.targets.remove(&id);
                }
                Ok(Command::Bound { reader, end }) => {
                    if let Some(open) = self.readers.get_mut(&reader) {
                        open.reader.bound(end);
                    }
                }
                Ok(Command::Read { reader, offset, max, reply }) => match self.readers.get_mut(&reader) {
                    Some(open) => {
                        open.waiting = Some(Waiting { offset, max, reply });
                        self.pump(reader, now);
                    }
                    None => {
                        let read = Read::Failed(Stop::Bad("the reader is closed"));
                        let _ = reply.try_send(Answer { read, padded: Vec::new() });
                    }
                },
                Ok(Command::DropReader(id)) => self.drop_reader(id),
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
                            ..request(r, part)
                        };
                        self.session.fetch(request, now);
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
                Action::Load { load, key, id, part } => match &self.disk {
                    Some(disk) => disk.run(Job::Load { load, key, id, part }),
                    None => self.session.loaded(load, None, now),
                },
                Action::Store { key, id, article } => {
                    if let Some(disk) = &self.disk {
                        disk.run(Job::Store { key, id, article });
                    }
                }
                Action::Discard(keys) => {
                    if let Some(disk) = &self.disk {
                        disk.run(Job::Discard(keys));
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
                            open.reader.fetched(part, result);
                        }
                        self.pump(reader, now);
                    } else if let Some(sizing) = self.sizings.remove(&fetch) {
                        self.sized(sizing, result, now);
                    }
                }
            }
        }
        any
    }

    /// Pads or gives up on what a reader lost, answers its waiting read if it can, and
    /// starts and stops its fetches.
    fn pump(&mut self, id: u64, now: Time) {
        loop {
            let Some(open) = self.readers.get_mut(&id) else { return };
            let Some(release) = self.releases.get_mut(&open.release) else { return };
            let damage = self.targets.get_mut(&open.target);
            let mut padded = false;
            if let Some(damage) = damage {
                while let Some(lost) = open.reader.poll_lost() {
                    padded |= judge(damage, &mut open.reader, release, &lost, &self.events);
                }
            }
            if let Some(waiting) = open.waiting.take() {
                match open.reader.read(waiting.offset, waiting.max, release.keys()) {
                    Read::Pending => open.waiting = Some(waiting),
                    read => {
                        let padded = self.targets.get(&open.target).map(|d| d.padded().to_vec()).unwrap_or_default();
                        let _ = waiting.reply.try_send(Answer { read, padded });
                    }
                }
            }
            while let Some(part) = open.reader.poll_cancel() {
                if let Some(fetch) = self.parts.remove(&(id, part)) {
                    self.reads.remove(&fetch);
                    self.session.cancel(fetch);
                }
            }
            for part in open.reader.poll_fetch() {
                // Known missing: padded without asking the providers again.
                if let Some(damage) = self.targets.get_mut(&open.target)
                    && damage.known(part.file, part.segment)
                    && let Some(lost) = open.reader.lost_at(part, Kind::Missing)
                    && judge(damage, &mut open.reader, release, &lost, &self.events)
                {
                    padded = true;
                    continue;
                }
                let fetch = self.session.fetch(request(release, part), now);
                self.reads.insert(fetch, (id, part));
                self.parts.insert((id, part), fetch);
            }
            if !padded || open.waiting.is_none() {
                return;
            }
        }
    }

    /// Fetches the article of a posted file that may show its size: the first, whose
    /// yEnc header states it, then the last, which ends there.
    fn size_from(&mut self, release: u64, part: Part, reply: SyncSender<Sized>, now: Time) {
        let Some(r) = self.releases.get(&release) else { return };
        let fetch = self.session.fetch(request(r, part), now);
        self.sizings.insert(fetch, Sizing { release, part, reply });
    }

    fn sized(&mut self, sizing: Sizing, result: Fetched, now: Time) {
        let Some(release) = self.releases.get_mut(&sizing.release) else { return };
        let article = match result {
            Ok(article) => article,
            Err(e) => {
                let _ = sizing.reply.try_send(Err(e));
                return;
            }
        };
        release.learn(sizing.part, article);
        let last = release.segments(sizing.part.file).saturating_sub(1);
        match release.known_size(sizing.part.file) {
            None if sizing.part.segment < last => {
                let part = Part { segment: last, ..sizing.part };
                self.size_from(sizing.release, part, sizing.reply, now);
            }
            size => {
                let _ = sizing.reply.try_send(Ok(size));
            }
        }
    }

    fn drop_reader(&mut self, id: u64) {
        self.readers.remove(&id);
        let fetches: Vec<(Part, FetchId)> = self.parts.iter().filter(|((r, _), _)| *r == id).map(|(&(_, p), &f)| (p, f)).collect();
        for (part, fetch) in fetches {
            self.parts.remove(&(id, part));
            self.reads.remove(&fetch);
            self.session.cancel(fetch);
        }
    }
}

/// Pads a lost article if the file can take it, and reports it; whether it was padded.
fn judge(damage: &mut Damage, reader: &mut Reader, release: &mut Release, lost: &Lost, events: &Sender<Event>) -> bool {
    let decided = damage.decide(lost);
    if decided.is_ok() {
        reader.pad(lost);
    }
    if lost.kind == Kind::Missing && !release.holes.iter().any(|r| r.file == lost.file && lost.segment >= r.start && lost.segment < r.start + r.count) {
        let mut runs = Runs::from(&release.holes);
        runs.add(lost.file, lost.segment, 1);
        release.holes = runs.runs().to_vec();
    }
    let _ = events.send(Event::Hole {
        release: release.nzb.hash,
        file: lost.file,
        segment: lost.segment,
        kind: lost.kind,
        failed: decided.err(),
    });
    decided.is_ok()
}

fn request(release: &Release, part: Part) -> Request {
    let file = &release.nzb.files[part.file as usize];
    let segment = release.nzb.segments.get(file.segments.start + part.segment as usize);
    Request {
        id: segment.id.to_string(),
        part: segment.number,
        bytes: segment.bytes,
        priority: Priority::High,
        release: Some(release.nzb.hash),
        keep: None,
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

    fn closed(&mut self, id: u64) {
        self.session.closed(id, self.now);
    }

    fn incoming(&mut self, _: SocketAddr) -> Option<u64> {
        None
    }

    fn datagram(&mut self, _: SocketAddr, _: &[u8]) {}

    fn resolved(&mut self, id: u64, addrs: &[SocketAddr]) {
        self.session.resolved(id, addrs, self.now);
    }

    fn online(&mut self, _: bool) {}
}
