use crate::disk::{Disk, DiskJob};
use crate::state::{self, Outcome, PEERS_KEPT, State};
use crate::workers::{Done, Job, Workers};
use mio::{Events, Poll, Token};
use net::Sockets;
use std::collections::HashMap;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, SyncSender, TryRecvError};
use std::time::{Duration, Instant};
use torrent::{
    Action, ConnId, Counts, Event, Failure, InfoHash, LSD_GROUP, Phase, Read, ReaderId, Session,
    Source, StreamFile, StreamId, Time, Verdict,
};

pub(crate) const WAKER: Token = Token(0);
const TOTALS_EVERY: Duration = Duration::from_secs(60);

type Call = Box<dyn FnOnce(&mut Session, Time) + Send>;

pub(crate) enum Command {
    Call(Call),
    Read {
        reader: ReaderId,
        offset: u64,
        max: usize,
        reply: SyncSender<Read>,
    },
    DropReader(ReaderId),
    Close(StreamId),
    /// Removes a torrent and deletes what it has on disk.
    Delete(InfoHash),
    File {
        stream: StreamId,
        reply: SyncSender<Option<StreamFile>>,
    },
    Scrape {
        sources: Vec<Source>,
        within: Duration,
        reply: SyncSender<ScrapeCounts>,
    },
    Stop,
}

pub(crate) type ScrapeCounts = Vec<(InfoHash, Option<Counts>)>;

struct PendingRead {
    offset: u64,
    max: usize,
    reply: SyncSender<Read>,
}

/// The one thread that owns the session and drives it: its sockets, the engine's
/// commands, and the work done for it on other threads.
pub(crate) struct Reactor {
    pub poll: Poll,
    pub session: Session,
    pub clock: Instant,
    sockets: Sockets,
    pub commands: Receiver<Command>,
    pub done: Receiver<Done>,
    pub events: Sender<Event>,
    pub workers: Workers,
    disk: Option<Disk>,
    state: Option<Arc<State>>,
    reads: HashMap<ReaderId, PendingRead>,
    file_waits: HashMap<StreamId, Vec<SyncSender<Option<StreamFile>>>>,
    scrapes: HashMap<u64, SyncSender<ScrapeCounts>>,
    totals_at: Instant,
}

/// The session as the sockets see it.
struct Core<'a> {
    session: &'a mut Session,
    now: Time,
}

impl Reactor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        poll: Poll,
        session: Session,
        sockets: Sockets,
        commands: Receiver<Command>,
        done: Receiver<Done>,
        events: Sender<Event>,
        workers: Workers,
        disk: Option<Disk>,
        state: Option<Arc<State>>,
    ) -> Reactor {
        Reactor {
            poll,
            session,
            clock: Instant::now(),
            sockets,
            commands,
            done,
            events,
            workers,
            disk,
            state,
            reads: HashMap::new(),
            file_waits: HashMap::new(),
            scrapes: HashMap::new(),
            totals_at: Instant::now(),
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
            self.handle_done(now);
            if self.totals_at.elapsed() >= TOTALS_EVERY {
                self.keep_totals(false);
            }
            if now >= self.session.deadline() {
                self.session.tick(now);
            }
            self.perform(now);
            self.forward_events();
        }
    }

    fn handle_commands(&mut self, now: Time) -> bool {
        loop {
            match self.commands.try_recv() {
                Ok(Command::Call(f)) => {
                    f(&mut self.session, now);
                    self.answer_dead_reads();
                }
                Ok(Command::Read {
                    reader,
                    offset,
                    max,
                    reply,
                }) => self.read(reader, PendingRead { offset, max, reply }, now),
                Ok(Command::DropReader(reader)) => {
                    self.session.drop_reader(reader);
                    self.reads.remove(&reader);
                }
                Ok(Command::Close(stream)) => {
                    self.remember(stream, now);
                    for reader in self.session.close(stream) {
                        if let Some(read) = self.reads.remove(&reader) {
                            let _ = read.reply.send(Read::Failed(Failure::Closed));
                        }
                    }
                    if let Some(waits) = self.file_waits.remove(&stream) {
                        for reply in waits {
                            let _ = reply.send(None);
                        }
                    }
                }
                Ok(Command::Delete(torrent)) => {
                    let meta = self.session.metainfo(torrent);
                    if let Some(disk) = &self.disk {
                        disk.delete(torrent, meta.as_deref());
                    }
                    if let Some(state) = &self.state {
                        state.forget_totals(torrent);
                        state.forget(torrent);
                    }
                    self.session.remove(torrent, now);
                    self.answer_dead_reads();
                }
                Ok(Command::File { stream, reply }) => match self.session.file(stream) {
                    Some(StreamFile::Pending) => {
                        self.file_waits.entry(stream).or_default().push(reply)
                    }
                    other => {
                        let _ = reply.send(other);
                    }
                },
                Ok(Command::Scrape {
                    sources,
                    within,
                    reply,
                }) => {
                    let id = self.session.scrape(sources, within, now);
                    self.scrapes.insert(id, reply);
                }
                Ok(Command::Stop) | Err(TryRecvError::Disconnected) => {
                    if let Some(state) = self.state.clone() {
                        self.keep_dht_nodes(&state, true);
                    }
                    self.keep_totals(true);
                    return false;
                }
                Err(TryRecvError::Empty) => return true,
            }
        }
    }

    fn answer_dead_reads(&mut self) {
        let session = &self.session;
        self.reads.retain(|reader, read| {
            let alive = session.has_reader(*reader);
            if !alive {
                let _ = read.reply.send(Read::Failed(Failure::Closed));
            }
            alive
        });
    }

    fn read(&mut self, reader: ReaderId, pending: PendingRead, now: Time) {
        match self.session.read(reader, pending.offset, pending.max, now) {
            Read::Pending => {
                self.reads.insert(reader, pending);
            }
            done => {
                let _ = pending.reply.send(done);
            }
        }
    }

    fn handle_done(&mut self, now: Time) {
        while let Ok(done) = self.done.try_recv() {
            match done {
                Done::Fetched { id, result } => self.session.fetched(id, result, now),
                Done::Hashed { id, digest } => self.session.hashed(id, digest, now),
                Done::Restored {
                    torrent,
                    pieces,
                    trusted,
                } => self.session.restore_cache(torrent, &pieces, trusted, now),
                Done::Written { torrent, piece, ok } => self.session.written(torrent, piece, ok),
                Done::Loaded { id, result } => self.session.loaded(id, result, now),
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
                Action::Connect { conn, addr } => self.sockets.connect(conn.0, addr, &mut core),
                Action::Flush(conn) => self.sockets.flush(conn.0, &mut core),
                Action::Close(conn) => self.sockets.close(conn.0),
                Action::Send { to, data } if to == LSD_GROUP => self.sockets.send_local(to, &data),
                Action::Send { to, data } => self.sockets.send_to(to, &data),
                Action::Resolve { id, host, port } => {
                    self.sockets.resolve(id, &host, port, &mut core)
                }
                Action::Get { id, url, range } => self.workers.run(Job::Get { id, url, range }),
                Action::Hash { id, data, tree } => self.workers.run(Job::Hash { id, data, tree }),
                Action::OpenCache { torrent, keep } => {
                    let meta = keep.then(|| self.session.metainfo(torrent)).flatten();
                    if let Some(disk) = &self.disk {
                        disk.open(torrent, meta.as_deref());
                    }
                }
                Action::Write {
                    torrent,
                    piece,
                    data,
                } => self.cache(DiskJob::Write {
                    torrent,
                    piece,
                    data,
                }),
                Action::Load { id, torrent, piece } => {
                    self.cache(DiskJob::Load { id, torrent, piece })
                }
                Action::Discard { torrent, pieces } => {
                    self.cache(DiskJob::Discard { torrent, pieces })
                }
                Action::CloseCache { torrent } => self.cache(DiskJob::Close(torrent)),
                Action::Wake(reader) => {
                    if let Some(pending) = self.reads.remove(&reader) {
                        self.read(reader, pending, now);
                    }
                }
            }
        }
    }

    /// The session only asks for the disk cache when the engine has one.
    fn cache(&self, job: DiskJob) {
        if let Some(disk) = &self.disk {
            disk.run(job);
        }
    }

    fn forward_events(&mut self) {
        while let Some(event) = self.session.poll_event() {
            if let Event::StreamReady { stream, .. } | Event::StreamFailed { stream, .. } = &event
                && let Some(waits) = self.file_waits.remove(stream)
            {
                let file = self.session.file(*stream);
                for reply in waits {
                    let _ = reply.send(file.clone());
                }
            }
            self.keep(&event);
            if let Event::Scraped { id, counts } = &event
                && let Some(reply) = self.scrapes.remove(id)
            {
                let _ = reply.send(counts.clone());
                continue;
            }
            let _ = self.events.send(event);
        }
    }
    /// Notes how a closing stream went and which peers served its torrent well.
    fn remember(&mut self, stream: StreamId, now: Time) {
        let Some(state) = self.state.clone() else {
            return;
        };
        let (Some(hash), Some(status)) = (
            self.session.torrent_of(stream),
            self.session.status(stream, now),
        ) else {
            return;
        };
        let rate = status.down_rate as u64;
        let outcome = match (status.started, status.phase, status.verdict) {
            (true, Some(Phase::Struggling), _) => Some(Outcome::Struggled { rate }),
            (true, _, _) => Some(Outcome::Played { rate }),
            (false, _, Some(Verdict::NoPeers)) => Some(Outcome::NoPeers),
            (false, _, Some(Verdict::NoMetadata)) => Some(Outcome::NoMetadata),
            (false, _, Some(Verdict::Unavailable)) => Some(Outcome::Unavailable),
            (false, _, None) => None,
        };
        if let Some(outcome) = outcome {
            let (path, bytes) = state.record(hash, outcome);
            self.workers.run(Job::Write { path, bytes });
        }
        self.keep_dht_nodes(&state, false);
        let peers = self.session.good_peers(hash, PEERS_KEPT);
        if !peers.is_empty() {
            let text: String = peers.iter().map(|p| format!("{p}\n")).collect();
            let path = state.peers_path(hash);
            self.workers.run(Job::Write {
                path,
                bytes: text.into_bytes(),
            });
        }
    }

    /// Saves the DHT nodes that answered; `now` writes them on this thread, as on the way out.
    fn keep_dht_nodes(&self, state: &State, now: bool) {
        let nodes = self.session.dht_nodes();
        if nodes.is_empty() {
            return;
        }
        let (path, bytes) = state.dht_file(&nodes);
        if now {
            let _ = state::write_file(&path, &bytes);
        } else {
            self.workers.run(Job::Write { path, bytes });
        }
    }

    /// Saves kept torrents' totals; `now` writes them on this thread, as on the way out.
    fn keep_totals(&mut self, now: bool) {
        self.totals_at = Instant::now();
        let Some(state) = self.state.clone() else {
            return;
        };
        let kept: Vec<InfoHash> = self.session.kept().collect();
        for hash in kept {
            let Some(totals) = self.session.totals(hash) else {
                continue;
            };
            let (path, bytes) = state.totals_file(hash, totals);
            if now {
                let _ = state::write_file(&path, &bytes);
            } else {
                self.workers.run(Job::Write { path, bytes });
            }
        }
    }

    /// Saves what an event says that is worth having next run.
    fn keep(&mut self, event: &Event) {
        let Some(state) = self.state.clone() else {
            return;
        };
        match event {
            // Not a private torrent's: its trackers carry the member's passkey, and the
            // host keeps its `.torrent` itself.
            Event::Metadata { torrent, .. } | Event::PieceLayers { torrent } => {
                let path = state.metainfo_path(*torrent);
                let fuller = matches!(event, Event::PieceLayers { .. });
                if let Some(meta) = self.session.metainfo(*torrent)
                    && !meta.is_private()
                    && (fuller || !path.exists())
                {
                    let bytes = meta.to_torrent();
                    self.workers.run(Job::Write { path, bytes });
                }
            }
            Event::Corrupt { stream } => {
                if let Some(hash) = self.session.torrent_of(*stream) {
                    let (path, bytes) = state.record(hash, Outcome::BadData);
                    self.workers.run(Job::Write { path, bytes });
                }
            }
            _ => {}
        }
    }
}

impl net::Handler for Core<'_> {
    fn recv_bufs(&mut self, id: u64) -> Option<[&mut [u8]; 2]> {
        self.session.recv_bufs(ConnId(id))
    }

    fn received(&mut self, id: u64, n: usize) {
        self.session.received(ConnId(id), n, self.now);
    }

    fn send_buf(&mut self, id: u64) -> &[u8] {
        self.session.send_buf(ConnId(id))
    }

    fn sent(&mut self, id: u64, n: usize) {
        self.session.sent(ConnId(id), n, self.now);
    }

    fn connected(&mut self, id: u64) {
        self.session.connected(ConnId(id), self.now);
    }

    fn closed(&mut self, id: u64, _: Option<&str>) {
        self.session.closed(ConnId(id), self.now);
    }

    fn incoming(&mut self, addr: SocketAddr) -> Option<u64> {
        let admitted = self.session.admits(addr);
        admitted.then(|| self.session.accepted(addr, self.now).0)
    }

    fn datagram(&mut self, from: SocketAddr, data: &[u8]) {
        self.session.datagram(from, data, self.now);
    }

    fn resolved(&mut self, id: u64, addrs: net::Lookup) {
        self.session.resolved(id, addrs.unwrap_or(&[]), self.now);
    }

    fn online(&mut self, online: bool) {
        self.session.set_online(online, self.now);
    }
}
