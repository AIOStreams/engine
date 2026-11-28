use crate::content::Content;
use crate::download::{Download, Speed};
use crate::peer::{Peer, Turn};
use crate::player::Player;
use crate::rng::Rng;
use crate::scenario::Scenario;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use torrent::{
    Action, Config, ConnId, Digest, Event, Failure, FileChoice, InfoHash, Metainfo, Read, ReaderId,
    Session, Source, StreamId, StreamOptions, Time,
};

/// A run that hasn't finished playing by then has failed.
const LIMIT: Duration = Duration::from_secs(900);
/// Hashing speed of a modest core, in bytes a second.
const HASH_RATE: f64 = 400.0 * 1024.0 * 1024.0;
/// Bytes reach the engine in segments of up to this many, at random.
const SEGMENT: usize = 9000;
/// A modest flash disk: bytes a second, and the time each read or write starts after.
const DISK_RATE: f64 = 150.0 * 1024.0 * 1024.0;
const DISK_LATENCY: Duration = Duration::from_millis(2);

enum Due {
    Connected(ConnId),
    ToPeer(ConnId, Vec<u8>),
    ToEngine(ConnId, Vec<u8>),
    Unchoke(usize, ConnId),
    Choke(usize, ConnId),
    Serve(usize),
    Leave(usize),
    Hashed(u64, Digest),
    Written(InfoHash, u32),
    Loaded(u64, InfoHash, u32),
    /// A job's reader's turn, unless a later one replaced it.
    Turn(usize, u64),
}

struct Scheduled {
    at: Time,
    seq: u64,
    due: Due,
}

impl Ord for Scheduled {
    fn cmp(&self, other: &Scheduled) -> Ordering {
        (other.at, other.seq).cmp(&(self.at, self.seq))
    }
}

impl PartialOrd for Scheduled {
    fn partial_cmp(&self, other: &Scheduled) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Scheduled {
    fn eq(&self, other: &Scheduled) -> bool {
        (self.at, self.seq) == (other.at, other.seq)
    }
}

impl Eq for Scheduled {}

enum Reading {
    Player(Player),
    Download(Download),
}

impl Reading {
    fn reader(&self) -> ReaderId {
        match self {
            Reading::Player(p) => p.reader,
            Reading::Download(d) => d.reader,
        }
    }

    fn set_reader(&mut self, reader: ReaderId) {
        match self {
            Reading::Player(p) => p.reader = reader,
            Reading::Download(d) => d.reader = reader,
        }
    }

    fn woken(&mut self) {
        match self {
            Reading::Player(p) => p.pending = false,
            Reading::Download(d) => d.pending = false,
        }
    }

    fn finished(&mut self, now: Time) -> bool {
        match self {
            Reading::Player(p) => p.finished(now),
            Reading::Download(d) => d.finished(),
        }
    }
}

/// A torrent with its own swarm, and what reads it.
struct Job {
    hash: InfoHash,
    content: Arc<Content>,
    stream: StreamId,
    reading: Reading,
    turn: u64,
    keep: bool,
    completed: Option<Time>,
}

/// How one run went.
pub struct Outcome {
    pub start: Option<Duration>,
    pub stalls: u32,
    pub stalled: Duration,
    pub finished: bool,
    pub downloaded: u64,
    pub wasted: u64,
    pub hash_fails: u32,
    /// Bytes handed to readers that weren't the file's.
    pub bad_bytes: u64,
    pub corrupt_events: u32,
    /// Reads failed over bad bytes, each followed by a new reader.
    pub reopens: u32,
    /// The most the session held in memory at once, across its torrents.
    pub peak_memory: u64,
    pub seek_wait: Option<Duration>,
    /// When every piece of the kept files was written.
    pub completed: Option<Duration>,
    /// Real time spent inside the core.
    pub engine: Duration,
    pub downloads: Vec<Speed>,
    pub players: usize,
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mib = |b: u64| b as f64 / 1048576.0;
        if self.players > 0 {
            match self.start {
                Some(s) => write!(f, "start {:>5.2} s", s.as_secs_f64())?,
                None => write!(f, "start  none  ")?,
            }
            write!(f, " | rebuffered {:>5.1} s x{:<3} | ", self.stalled.as_secs_f64(), self.stalls)?;
        }
        if !self.downloads.is_empty() {
            let n = self.downloads.len() as f64;
            let took = self.downloads.iter().map(|d| d.took.as_secs_f64()).fold(0.0, f64::max);
            let p05 = self.downloads.iter().map(|d| d.p05).sum::<f64>() / n / 1048576.0;
            let min = self.downloads.iter().map(|d| d.min).fold(f64::MAX, f64::min) / 1048576.0;
            let dry: u32 = self.downloads.iter().map(|d| d.dry).sum();
            write!(f, "read in {took:>5.1} s p05 {p05:>4.1} min {min:>4.1} MiB/s dry {dry:>2} s | ")?;
        }
        write!(
            f,
            "down {:>6.1} MiB wasted {:>5.1} MiB | hash fails {} | memory {:>5.1} MiB | core {:>4} ms",
            mib(self.downloaded),
            mib(self.wasted),
            self.hash_fails,
            mib(self.peak_memory),
            self.engine.as_millis(),
        )?;
        if let Some(wait) = self.seek_wait {
            write!(f, " | seek {:.2} s", wait.as_secs_f64())?;
        }
        if let Some(done) = self.completed {
            write!(f, " | kept in {:.1} s", done.as_secs_f64())?;
        }
        if !self.finished {
            write!(f, " | DID NOT FINISH")?;
        }
        if self.bad_bytes > 0 || self.corrupt_events > 0 || self.reopens > 0 {
            write!(
                f,
                " | BAD BYTES {} corrupt events {} reopens {}",
                self.bad_bytes, self.corrupt_events, self.reopens
            )?;
        }
        Ok(())
    }
}

/// Torrents played or read whole through one core, each against its own simulated swarm.
pub struct World {
    now: Time,
    seq: u64,
    queue: BinaryHeap<Scheduled>,
    session: Session,
    jobs: Vec<Job>,
    peers: Vec<Peer>,
    peer_job: Vec<usize>,
    conns: HashMap<ConnId, usize>,
    rng: Rng,
    engine: Duration,
    bad_bytes: u64,
    corrupt_events: u32,
    reopens: u32,
    peak_memory: u64,
    /// Pieces in the disk cache; reads give back the content's own bytes.
    disk: HashSet<(InfoHash, u32)>,
    disk_free: Time,
    line: Option<f64>,
}

impl World {
    pub fn new(scenario: &Scenario, contents: &[Arc<Content>], seed: u64) -> World {
        let mut rng = Rng::new(seed);
        let mut config = Config::new(scenario.profile);
        config.trackers.clear();
        config.dht = false;
        config.disk = scenario.disk;
        if let Some(memory) = scenario.memory {
            config.memory = memory;
        }
        let mut session = Session::new(config, seed, Time::ZERO);
        let mut peers = Vec::new();
        let mut peer_job = Vec::new();
        let mut jobs = Vec::new();
        for (j, content) in contents.iter().enumerate() {
            let info_hash = *content.meta().info_hash().as_bytes();
            let meta = Metainfo::from_info(content.meta().info_bytes()).expect("the content's metainfo");
            let mut source = Source::metainfo(meta);
            for (i, how) in (scenario.peers)(&mut rng).into_iter().enumerate() {
                let addr = SocketAddr::from(([10, j as u8, (i / 250) as u8, (i % 250 + 1) as u8], 6881));
                source = source.peer(addr);
                peers.push(Peer::new(addr, how, info_hash, rng.next_u64()));
                peer_job.push(j);
            }
            let hash = session.add(source, Time::ZERO);
            let player = j < scenario.players;
            let opts = StreamOptions {
                bitrate: (player && scenario.tell_bitrate).then_some(scenario.bitrate as u64),
                ..Default::default()
            };
            let stream = session
                .open(hash, FileChoice::Largest, opts, Time::ZERO)
                .expect("the torrent was just added");
            if scenario.keep {
                session
                    .keep(hash, None, torrent::Totals::default(), Time::ZERO)
                    .expect("the torrent was just added");
            }
            let reader = session.reader(stream, Time::ZERO).expect("the stream was just opened");
            let reading = if player {
                Reading::Player(Player::new(reader, scenario.bitrate, scenario.play, scenario.buffering, scenario.seek))
            } else {
                Reading::Download(Download::new(reader, scenario.length))
            };
            jobs.push(Job {
                hash,
                content: Arc::clone(content),
                stream,
                reading,
                turn: 0,
                keep: scenario.keep,
                completed: None,
            });
        }
        World {
            now: Time::ZERO,
            seq: 0,
            queue: BinaryHeap::new(),
            session,
            jobs,
            peers,
            peer_job,
            conns: HashMap::new(),
            rng,
            engine: Duration::ZERO,
            bad_bytes: 0,
            corrupt_events: 0,
            reopens: 0,
            peak_memory: 0,
            disk: HashSet::new(),
            disk_free: Time::ZERO,
            line: scenario.line,
        }
    }

    fn done(&mut self) -> bool {
        let now = self.now;
        self.jobs
            .iter_mut()
            .all(|j| j.reading.finished(now) && (!j.keep || j.completed.is_some()))
    }

    pub fn run(mut self) -> Outcome {
        self.drain();
        for j in 0..self.jobs.len() {
            self.reader_turn(j);
        }
        while !self.done() && self.now.since(Time::ZERO) < LIMIT {
            let next = self.queue.peek().map(|s| s.at);
            let deadline = self.session.deadline();
            if next.is_none_or(|at| deadline <= at) {
                self.now = self.now.max(deadline);
                self.core(|s, now| s.tick(now));
                self.sample();
            } else {
                let s = self.queue.pop().unwrap();
                self.now = s.at;
                self.handle(s.due);
            }
            self.drain();
        }
        self.outcome()
    }

    fn schedule(&mut self, at: Time, due: Due) {
        self.seq += 1;
        self.queue.push(Scheduled {
            at,
            seq: self.seq,
            due,
        });
    }

    /// Calls into the core, timing it.
    fn core<T>(&mut self, f: impl FnOnce(&mut Session, Time) -> T) -> T {
        crate::logger::set_now(self.now);
        let started = Instant::now();
        let out = f(&mut self.session, self.now);
        self.engine += started.elapsed();
        out
    }

    fn job_of(&self, hash: InfoHash) -> Option<usize> {
        self.jobs.iter().position(|j| j.hash == hash)
    }

    fn handle(&mut self, due: Due) {
        match due {
            Due::Connected(conn) => {
                if self.conns.contains_key(&conn) {
                    self.core(|s, now| s.connected(conn, now));
                }
            }
            Due::ToPeer(conn, bytes) => {
                let Some(&i) = self.conns.get(&conn) else {
                    return;
                };
                let r = self.peers[i].deliver(&bytes);
                for msg in r.send {
                    self.peer_sends(i, msg, self.now);
                }
                if let Some(after) = r.unchoke_in {
                    self.schedule(self.now + after, Due::Unchoke(i, conn));
                }
                if r.serve {
                    self.serve_soon(i);
                }
            }
            Due::ToEngine(conn, bytes) => {
                if !self.conns.contains_key(&conn) {
                    return;
                }
                let mut rest = &bytes[..];
                while !rest.is_empty() {
                    let n = self.rng.size(SEGMENT).min(rest.len());
                    let (part, tail) = rest.split_at(n);
                    self.core(|s, now| s.push(conn, part, now));
                    rest = tail;
                }
            }
            Due::Unchoke(i, conn) => {
                let p = &mut self.peers[i];
                if p.conn != Some(conn) || !p.is_choking() {
                    return;
                }
                let msg = p.unchoke();
                let rechoke = p.how.rechoke;
                self.peer_sends(i, msg, self.now);
                self.serve_soon(i);
                if let Some((on, _)) = rechoke {
                    self.schedule(self.now + on, Due::Choke(i, conn));
                }
            }
            Due::Choke(i, conn) => {
                let p = &mut self.peers[i];
                if p.conn != Some(conn) || p.is_choking() {
                    return;
                }
                let rechoke = p.how.rechoke;
                for msg in p.choke() {
                    self.peer_sends(i, msg, self.now);
                }
                if let Some((_, off)) = rechoke {
                    self.schedule(self.now + off, Due::Unchoke(i, conn));
                }
            }
            Due::Serve(i) => {
                self.peers[i].serving = false;
                let content = Arc::clone(&self.jobs[self.peer_job[i]].content);
                match self.peers[i].serve(&content, self.now) {
                    Turn::Sent(msg) => {
                        let rate = self.send_rate(i);
                        let done = self.now + Duration::from_secs_f64(msg.len() as f64 / rate);
                        self.peers[i].next_free = done;
                        self.peer_sends(i, msg, done);
                        self.serve_soon(i);
                    }
                    Turn::Wait(until) => {
                        self.peers[i].serving = true;
                        self.schedule(until, Due::Serve(i));
                    }
                    Turn::Idle => {}
                }
            }
            Due::Leave(i) => {
                self.peers[i].gone = true;
                if let Some(conn) = self.peers[i].conn {
                    self.peers[i].detach();
                    self.conns.remove(&conn);
                    self.core(|s, now| s.closed(conn, now));
                }
            }
            Due::Hashed(id, digest) => self.core(|s, now| s.hashed(id, digest, now)),
            Due::Written(hash, piece) => self.core(|s, _| s.written(hash, piece, true)),
            Due::Loaded(id, hash, piece) => {
                let data = self.job_of(hash).filter(|_| self.disk.contains(&(hash, piece))).map(|j| {
                    let content = &self.jobs[j].content;
                    let meta = content.meta();
                    let mut buf = vec![0u8; meta.piece_size(piece) as usize];
                    content.fill(meta.piece_offset(piece), &mut buf);
                    buf
                });
                let result = data.ok_or_else(|| "not cached".to_string());
                self.core(|s, now| s.loaded(id, result, now));
            }
            Due::Turn(j, turn) if turn == self.jobs[j].turn => self.reader_turn(j),
            Due::Turn(..) => {}
        }
    }

    /// Sends a peer's message once its last byte has left at `sent`.
    fn peer_sends(&mut self, i: usize, msg: Vec<u8>, sent: Time) {
        let Some(conn) = self.peers[i].conn else {
            return;
        };
        let at = self.peers[i].down.arrival(sent, &mut self.rng);
        self.schedule(at, Due::ToEngine(conn, msg));
    }

    /// The peer's rate now, held to its max-min fair share of the line among the peers
    /// sending.
    fn send_rate(&self, i: usize) -> f64 {
        let own = self.peers[i].rate_at(self.now);
        let Some(line) = self.line else {
            return own;
        };
        let mut rates: Vec<f64> = self
            .peers
            .iter()
            .enumerate()
            .filter(|(j, p)| *j == i || p.serving || p.can_serve(self.now))
            .map(|(_, p)| p.rate_at(self.now))
            .collect();
        rates.sort_by(f64::total_cmp);
        let (mut left, mut n) = (line, rates.len() as f64);
        for r in rates {
            if r * n > left {
                break;
            }
            left -= r;
            n -= 1.0;
        }
        own.min(left / n.max(1.0))
    }

    fn serve_soon(&mut self, i: usize) {
        let p = &self.peers[i];
        if p.serving || !p.can_serve(self.now) {
            return;
        }
        let at = p.next_free.max(self.now);
        self.peers[i].serving = true;
        self.schedule(at, Due::Serve(i));
    }

    /// Carries out what the core asked for.
    fn drain(&mut self) {
        while let Some(action) = self.core(|s, _| s.poll_action()) {
            match action {
                Action::Connect { conn, addr } => self.connect(conn, addr),
                Action::Flush(conn) => {
                    let bytes = self.session.send_buf(conn).to_vec();
                    if bytes.is_empty() {
                        continue;
                    }
                    self.core(|s, now| s.sent(conn, bytes.len(), now));
                    if let Some(&i) = self.conns.get(&conn) {
                        let at = self.peers[i].up.arrival(self.now, &mut self.rng);
                        self.schedule(at, Due::ToPeer(conn, bytes));
                    }
                }
                Action::Close(conn) => {
                    if let Some(i) = self.conns.remove(&conn) {
                        self.peers[i].detach();
                    }
                }
                Action::Hash { id, data, tree } => {
                    let digest = Digest::of(&data, tree);
                    let took = Duration::from_secs_f64(data.len() as f64 / HASH_RATE);
                    self.schedule(self.now + took, Due::Hashed(id, digest));
                }
                Action::Write { torrent, piece, data } => {
                    self.disk.insert((torrent, piece));
                    let at = self.disk_job(data.len());
                    self.schedule(at, Due::Written(torrent, piece));
                }
                Action::Load { id, torrent, piece } => {
                    let len = self
                        .job_of(torrent)
                        .map_or(0, |j| self.jobs[j].content.meta().piece_size(piece) as usize);
                    let at = self.disk_job(len);
                    self.schedule(at, Due::Loaded(id, torrent, piece));
                }
                Action::Discard { torrent, pieces } => {
                    for piece in pieces {
                        self.disk.remove(&(torrent, piece));
                    }
                }
                Action::Wake(reader) => {
                    if let Some(j) = self.jobs.iter().position(|j| j.reading.reader() == reader) {
                        self.jobs[j].reading.woken();
                        self.plan_turn(j, self.now);
                    }
                }
                _ => {}
            }
        }
        while let Some(event) = self.session.poll_event() {
            match event {
                Event::Corrupt { .. } => self.corrupt_events += 1,
                Event::Completed { torrent } => {
                    if let Some(j) = self.job_of(torrent) {
                        self.jobs[j].completed = Some(self.now);
                    }
                }
                _ => {}
            }
        }
    }

    /// When a disk job of len bytes queued now finishes, jobs running in order.
    fn disk_job(&mut self, len: usize) -> Time {
        let took = DISK_LATENCY + Duration::from_secs_f64(len as f64 / DISK_RATE);
        self.disk_free = self.disk_free.max(self.now) + took;
        self.disk_free
    }

    fn connect(&mut self, conn: ConnId, addr: SocketAddr) {
        let Some(i) = self.peers.iter().position(|p| p.addr == addr) else {
            return;
        };
        let p = &self.peers[i];
        if !p.how.reachable || p.gone || p.conn.is_some() {
            return;
        }
        let at = self.now + p.how.delay * 2;
        let leave = p.how.leave;
        self.peers[i].attach(conn, at);
        self.conns.insert(conn, i);
        self.schedule(at, Due::Connected(conn));
        if let Some(after) = leave {
            self.schedule(at + after, Due::Leave(i));
        }
    }

    /// Reads while the job's reader wants more, reopening it after a read failed over bad bytes.
    fn reader_turn(&mut self, j: usize) {
        let stream = self.jobs[j].stream;
        loop {
            let now = self.now;
            let next = match &mut self.jobs[j].reading {
                Reading::Player(p) => p.next_read(now),
                Reading::Download(d) => d.next_read(),
            };
            let Some((offset, max)) = next else { break };
            let reader = self.jobs[j].reading.reader();
            match self.core(|s, now| s.read(reader, offset, max, now)) {
                Read::Data(chunks) => {
                    let mut at = offset;
                    for c in &chunks {
                        let mut want = vec![0u8; c.len()];
                        self.jobs[j].content.fill(at, &mut want);
                        self.bad_bytes += want.iter().zip(c.iter()).filter(|(a, b)| a != b).count() as u64;
                        at += c.len() as u64;
                    }
                    let n = (at - offset) as usize;
                    match &mut self.jobs[j].reading {
                        Reading::Player(p) => p.got(n, now),
                        Reading::Download(d) => d.got(n, now),
                    }
                }
                Read::Pending => match &mut self.jobs[j].reading {
                    Reading::Player(p) => p.pending = true,
                    Reading::Download(d) => d.pending = true,
                },
                Read::Failed(Failure::Corrupt) => {
                    self.reopens += 1;
                    let reader = self.core(|s, now| s.reader(stream, now)).expect("the stream is open");
                    self.jobs[j].reading.set_reader(reader);
                }
                Read::End | Read::Failed(_) => match &mut self.jobs[j].reading {
                    Reading::Player(p) => p.eof = true,
                    Reading::Download(d) => d.eof = true,
                },
            }
        }
        if let Reading::Player(p) = &self.jobs[j].reading
            && let Some(at) = p.turn_at()
        {
            self.plan_turn(j, at);
        }
    }

    fn plan_turn(&mut self, j: usize, at: Time) {
        self.jobs[j].turn += 1;
        let turn = self.jobs[j].turn;
        self.schedule(at, Due::Turn(j, turn));
    }

    fn sample(&mut self) {
        let held: u64 = self
            .jobs
            .iter()
            .filter_map(|j| self.session.stats(j.hash))
            .map(|s| s.memory)
            .sum();
        self.peak_memory = self.peak_memory.max(held);
    }

    fn outcome(mut self) -> Outcome {
        let finished = self.done();
        let mut downloaded = 0;
        let mut wasted = 0;
        let mut hash_fails = 0;
        for j in &self.jobs {
            let stats = self.session.stats(j.hash).unwrap_or_default();
            downloaded += stats.downloaded;
            wasted += stats.wasted;
            hash_fails += stats.hash_fails;
        }
        let now = self.now;
        let players: Vec<&Player> = self
            .jobs
            .iter()
            .filter_map(|j| match &j.reading {
                Reading::Player(p) => Some(p),
                Reading::Download(_) => None,
            })
            .collect();
        let start = if players.iter().all(|p| p.started.is_some()) {
            players.iter().filter_map(|p| p.started).max().map(|t| t.since(Time::ZERO))
        } else {
            None
        };
        Outcome {
            start,
            stalls: players.iter().map(|p| p.stalls).sum(),
            stalled: players.iter().map(|p| p.stalled_by(now)).sum(),
            finished,
            downloaded,
            wasted,
            hash_fails,
            bad_bytes: self.bad_bytes,
            corrupt_events: self.corrupt_events,
            reopens: self.reopens,
            peak_memory: self.peak_memory,
            seek_wait: players.iter().find_map(|p| p.seek_wait),
            completed: self.jobs.iter().filter_map(|j| j.completed).max().map(|t| t.since(Time::ZERO)),
            engine: self.engine,
            downloads: self
                .jobs
                .iter()
                .filter_map(|j| match &j.reading {
                    Reading::Download(d) => Some(d.speed(now)),
                    Reading::Player(_) => None,
                })
                .collect(),
            players: players.len(),
        }
    }
}
