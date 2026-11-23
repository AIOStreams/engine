use crate::content::Content;
use crate::peer::{Peer, Turn};
use crate::player::Player;
use crate::rng::Rng;
use crate::scenario::Scenario;
use aiostreams_torrent::{
    Action, Config, ConnId, Event, Failure, FileChoice, InfoHash, Metainfo, Read, Session, Source,
    StreamId, StreamOptions, Time,
};
use sha1::{Digest, Sha1};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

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
    Hashed(u64, [u8; 20]),
    Written(u32),
    Loaded(u64, u32),
    /// The player's turn, unless a later one replaced it.
    Player(u64),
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

/// How one run went.
pub struct Outcome {
    pub start: Option<Duration>,
    pub stalls: u32,
    pub stalled: Duration,
    pub finished: bool,
    pub downloaded: u64,
    pub wasted: u64,
    pub hash_fails: u32,
    /// Bytes handed to the player that weren't the file's.
    pub bad_bytes: u64,
    pub corrupt_events: u32,
    /// Reads failed over bad bytes, each followed by a new reader.
    pub reopens: u32,
    pub peak_memory: u64,
    pub seek_wait: Option<Duration>,
    /// When every piece of the kept files was written.
    pub completed: Option<Duration>,
    /// Real time spent inside the core.
    pub engine: Duration,
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mib = |b: u64| b as f64 / 1048576.0;
        match self.start {
            Some(s) => write!(f, "start {:>5.2} s", s.as_secs_f64())?,
            None => write!(f, "start  none  ")?,
        }
        write!(
            f,
            " | rebuffered {:>5.1} s x{:<3} | down {:>6.1} MiB wasted {:>5.1} MiB | hash fails {} | memory {:>5.1} MiB | core {:>4} ms",
            self.stalled.as_secs_f64(),
            self.stalls,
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

/// One stream played through the core against a simulated swarm.
pub struct World {
    now: Time,
    seq: u64,
    queue: BinaryHeap<Scheduled>,
    session: Session,
    content: Arc<Content>,
    hash: InfoHash,
    stream: StreamId,
    peers: Vec<Peer>,
    conns: HashMap<ConnId, usize>,
    player: Player,
    turn: u64,
    rng: Rng,
    engine: Duration,
    bad_bytes: u64,
    corrupt_events: u32,
    reopens: u32,
    peak_memory: u64,
    /// Pieces in the disk cache; reads give back the content's own bytes.
    disk: HashSet<u32>,
    disk_free: Time,
    keep: bool,
    completed: Option<Time>,
}

impl World {
    pub fn new(scenario: &Scenario, content: Arc<Content>, seed: u64) -> World {
        let mut rng = Rng::new(seed);
        let info_hash = *content.meta().info_hash().as_bytes();
        let peers: Vec<Peer> = (scenario.peers)(&mut rng)
            .into_iter()
            .enumerate()
            .map(|(i, how)| {
                let addr = SocketAddr::from(([10, 0, (i / 250) as u8, (i % 250 + 1) as u8], 6881));
                Peer::new(addr, how, info_hash, rng.next_u64())
            })
            .collect();
        let mut config = Config::new(scenario.profile);
        config.trackers.clear();
        config.dht = false;
        config.disk = scenario.disk;
        let mut session = Session::new(config, seed, Time::ZERO);
        let meta =
            Metainfo::from_info(content.meta().info_bytes()).expect("the content's metainfo");
        let mut source = Source::metainfo(meta);
        for p in &peers {
            source = source.peer(p.addr);
        }
        let hash = session.add(source, Time::ZERO);
        let opts = StreamOptions {
            bitrate: Some(scenario.bitrate as u64),
            ..Default::default()
        };
        let stream = session
            .open(hash, FileChoice::Largest, opts, Time::ZERO)
            .expect("the torrent was just added");
        if scenario.keep {
            session
                .keep(
                    hash,
                    None,
                    aiostreams_torrent::Totals::default(),
                    Time::ZERO,
                )
                .expect("the torrent was just added");
        }
        let reader = session
            .reader(stream, Time::ZERO)
            .expect("the stream was just opened");
        World {
            now: Time::ZERO,
            seq: 0,
            queue: BinaryHeap::new(),
            session,
            content,
            hash,
            stream,
            peers,
            conns: HashMap::new(),
            player: Player::new(
                reader,
                scenario.bitrate,
                scenario.play,
                scenario.buffering,
                scenario.seek,
            ),
            turn: 0,
            rng,
            engine: Duration::ZERO,
            bad_bytes: 0,
            corrupt_events: 0,
            reopens: 0,
            peak_memory: 0,
            disk: HashSet::new(),
            disk_free: Time::ZERO,
            keep: scenario.keep,
            completed: None,
        }
    }

    pub fn run(mut self) -> Outcome {
        self.drain();
        self.player_turn();
        while (!self.player.finished(self.now) || (self.keep && self.completed.is_none()))
            && self.now.since(Time::ZERO) < LIMIT
        {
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
                let content = Arc::clone(&self.content);
                match self.peers[i].serve(&content, self.now) {
                    Turn::Sent(msg) => {
                        let done = self.now + self.peers[i].send_time(msg.len(), self.now);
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
            Due::Written(piece) => {
                let hash = self.hash;
                self.core(|s, _| s.written(hash, piece, true));
            }
            Due::Loaded(id, piece) => {
                let meta = self.content.meta();
                let data = self.disk.contains(&piece).then(|| {
                    let mut buf = vec![0u8; meta.piece_size(piece) as usize];
                    self.content.fill(meta.piece_offset(piece), &mut buf);
                    buf
                });
                let result = data.ok_or_else(|| "not cached".to_string());
                self.core(|s, now| s.loaded(id, result, now));
            }
            Due::Player(turn) if turn == self.turn => self.player_turn(),
            Due::Player(_) => {}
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
                Action::Hash { id, data } => {
                    let digest: [u8; 20] = Sha1::digest(&data[..]).into();
                    let took = Duration::from_secs_f64(data.len() as f64 / HASH_RATE);
                    self.schedule(self.now + took, Due::Hashed(id, digest));
                }
                Action::Write { piece, data, .. } => {
                    self.disk.insert(piece);
                    let at = self.disk_job(data.len());
                    self.schedule(at, Due::Written(piece));
                }
                Action::Load { id, piece, .. } => {
                    let len = self.content.meta().piece_size(piece) as usize;
                    let at = self.disk_job(len);
                    self.schedule(at, Due::Loaded(id, piece));
                }
                Action::Discard { pieces, .. } => {
                    for piece in pieces {
                        self.disk.remove(&piece);
                    }
                }
                Action::Wake(reader) if reader == self.player.reader => {
                    self.player.pending = false;
                    self.plan_turn(self.now);
                }
                _ => {}
            }
        }
        while let Some(event) = self.session.poll_event() {
            match event {
                Event::Corrupt { .. } => self.corrupt_events += 1,
                Event::Completed { .. } => self.completed = Some(self.now),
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

    /// Reads while the player wants more, reopening the reader after a read failed over bad bytes.
    fn player_turn(&mut self) {
        let stream = self.stream;
        while let Some((offset, max)) = self.player.next_read(self.now) {
            let reader = self.player.reader;
            match self.core(|s, now| s.read(reader, offset, max, now)) {
                Read::Data(chunks) => {
                    let mut at = offset;
                    for c in &chunks {
                        let mut want = vec![0u8; c.len()];
                        self.content.fill(at, &mut want);
                        self.bad_bytes +=
                            want.iter().zip(c.iter()).filter(|(a, b)| a != b).count() as u64;
                        at += c.len() as u64;
                    }
                    self.player.got((at - offset) as usize, self.now);
                }
                Read::Pending => self.player.pending = true,
                Read::Failed(Failure::Corrupt) => {
                    self.reopens += 1;
                    self.player.reader = self
                        .core(|s, now| s.reader(stream, now))
                        .expect("the stream is open");
                }
                Read::End | Read::Failed(_) => self.player.eof = true,
            }
        }
        if let Some(at) = self.player.turn_at() {
            self.plan_turn(at);
        }
    }

    fn plan_turn(&mut self, at: Time) {
        self.turn += 1;
        self.schedule(at, Due::Player(self.turn));
    }

    fn sample(&mut self) {
        if let Some(stats) = self.session.stats(self.hash) {
            self.peak_memory = self.peak_memory.max(stats.memory);
        }
    }

    fn outcome(mut self) -> Outcome {
        let finished = self.player.finished(self.now) && (!self.keep || self.completed.is_some());
        let stats = self.session.stats(self.hash).unwrap_or_default();
        Outcome {
            start: self.player.started.map(|t| t.since(Time::ZERO)),
            stalls: self.player.stalls,
            stalled: self.player.stalled_by(self.now),
            finished,
            downloaded: stats.downloaded,
            wasted: stats.wasted,
            hash_fails: stats.hash_fails,
            bad_bytes: self.bad_bytes,
            corrupt_events: self.corrupt_events,
            reopens: self.reopens,
            peak_memory: self.peak_memory,
            seek_wait: self.player.seek_wait,
            completed: self.completed.map(|t| t.since(Time::ZERO)),
            engine: self.engine,
        }
    }
}
