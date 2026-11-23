use crate::content::Content;
use crate::link::Link;
use crate::rng::{Rng, mix};
use aiostreams_torrent::{ConnId, Time};
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::time::Duration;

const HANDSHAKE: usize = 68;
/// Fast extension only: it sends `HaveAll` and nothing needs the extension protocol.
const RESERVED: [u8; 8] = [0, 0, 0, 0, 0, 0, 0, 0x04];
const CHOKE: u8 = 0;
const UNCHOKE: u8 = 1;
const INTERESTED: u8 = 2;
const REQUEST: u8 = 6;
const PIECE: u8 = 7;
const CANCEL: u8 = 8;
const HAVE_ALL: u8 = 0x0E;
const REJECT: u8 = 0x10;
const MAX_BLOCK: u32 = 128 << 10;
/// How often a swinging rate changes.
const SWING_PERIOD: Duration = Duration::from_secs(2);
const MAX_HICCUP_SECS: u64 = 4;

/// How a simulated peer treats us.
#[derive(Debug, Clone)]
pub struct Behaviour {
    /// What it uploads to us, in bytes a second.
    pub rate: f64,
    /// One way, each direction.
    pub delay: Duration,
    pub jitter: Duration,
    pub loss: f64,
    /// How long after we're interested it unchokes us; never when `None`.
    pub unchoke: Option<Duration>,
    /// From this long after connecting it sends nothing more, but stays connected.
    pub stall: Option<Duration>,
    /// It disconnects this long after connecting.
    pub leave: Option<Duration>,
    /// Chance it ignores a request.
    pub skip: f64,
    /// Chance a block it sends is wrong.
    pub corrupt: f64,
    /// Requests beyond this many queued are ignored.
    pub reqq: usize,
    pub reachable: bool,
    /// How far its rate swings either way as it serves others, as a share of `rate`.
    pub swing: f64,
    /// Once unchoked: unchoked for the first, then choked for the second, over and over.
    pub rechoke: Option<(Duration, Duration)>,
    /// Chance each second that it pauses for one to four seconds.
    pub hiccups: f64,
}

impl Default for Behaviour {
    fn default() -> Behaviour {
        Behaviour {
            rate: 1024.0 * 1024.0,
            delay: Duration::from_millis(30),
            jitter: Duration::ZERO,
            loss: 0.0,
            unchoke: Some(Duration::ZERO),
            stall: None,
            leave: None,
            skip: 0.0,
            corrupt: 0.0,
            reqq: 250,
            reachable: true,
            swing: 0.0,
            rechoke: None,
            hiccups: 0.0,
        }
    }
}

struct Request {
    piece: u32,
    offset: u32,
    length: u32,
}

/// What a delivery of our bytes made the peer do.
#[derive(Default)]
pub struct Reaction {
    /// Messages for it to send at once.
    pub send: Vec<Vec<u8>>,
    /// We became interested: it unchokes us after this long.
    pub unchoke_in: Option<Duration>,
    /// It has requests and may start serving them.
    pub serve: bool,
}

/// The remote end of one connection: a seed with a `Behaviour`.
pub struct Peer {
    pub addr: SocketAddr,
    pub how: Behaviour,
    pub conn: Option<ConnId>,
    /// When the current connection opened.
    pub since: Time,
    /// It has left and takes no more connections.
    pub gone: bool,
    /// A serve turn is scheduled.
    pub serving: bool,
    /// When its upload is free for the next block.
    pub next_free: Time,
    /// Our bytes to it.
    pub up: Link,
    /// Its bytes to us.
    pub down: Link,
    id: [u8; 20],
    info_hash: [u8; 20],
    inbox: Vec<u8>,
    handshaken: bool,
    choking: bool,
    requests: VecDeque<Request>,
    rng: Rng,
    /// Makes its swings and hiccups the same on every run.
    seed: u64,
}

impl Peer {
    pub fn new(addr: SocketAddr, how: Behaviour, info_hash: [u8; 20], seed: u64) -> Peer {
        let mut rng = Rng::new(seed);
        let mut id = *b"-SM0001-000000000000";
        for b in &mut id[8..] {
            *b = b'0' + (rng.next_u64() % 10) as u8;
        }
        Peer {
            addr,
            up: Link::new(how.delay, how.jitter, how.loss),
            down: Link::new(how.delay, how.jitter, how.loss),
            how,
            conn: None,
            since: Time::ZERO,
            gone: false,
            serving: false,
            next_free: Time::ZERO,
            id,
            info_hash,
            inbox: Vec::new(),
            handshaken: false,
            choking: true,
            requests: VecDeque::new(),
            rng,
            seed,
        }
    }

    /// A new connection from us, open from `at`.
    pub fn attach(&mut self, conn: ConnId, at: Time) {
        self.conn = Some(conn);
        self.since = at;
        self.serving = false;
        self.next_free = at;
        self.inbox.clear();
        self.handshaken = false;
        self.choking = true;
        self.requests.clear();
        self.up.reset();
        self.down.reset();
    }

    pub fn detach(&mut self) {
        self.conn = None;
        self.requests.clear();
    }

    /// Our bytes arrived.
    pub fn deliver(&mut self, bytes: &[u8]) -> Reaction {
        self.inbox.extend_from_slice(bytes);
        let mut r = Reaction::default();
        if !self.handshaken {
            if self.inbox.len() < HANDSHAKE {
                return r;
            }
            self.inbox.drain(..HANDSHAKE);
            self.handshaken = true;
            let mut hs = Vec::with_capacity(HANDSHAKE);
            hs.extend_from_slice(b"\x13BitTorrent protocol");
            hs.extend_from_slice(&RESERVED);
            hs.extend_from_slice(&self.info_hash);
            hs.extend_from_slice(&self.id);
            r.send.push(hs);
            r.send.push(message(HAVE_ALL, &[]));
        }
        let mut at = 0;
        while self.inbox.len() >= at + 4 {
            let len = u32::from_be_bytes(self.inbox[at..at + 4].try_into().unwrap()) as usize;
            if self.inbox.len() < at + 4 + len {
                break;
            }
            let body = &self.inbox[at + 4..at + 4 + len];
            at += 4 + len;
            let Some((&id, body)) = body.split_first() else {
                continue;
            };
            match id {
                INTERESTED if self.choking => r.unchoke_in = self.how.unchoke,
                REQUEST if body.len() == 12 => {
                    let req = request(body);
                    if self.requests.len() < self.how.reqq
                        && req.length <= MAX_BLOCK
                        && !self.rng.chance(self.how.skip)
                    {
                        self.requests.push_back(req);
                        r.serve = true;
                    }
                }
                CANCEL if body.len() == 12 => {
                    let c = request(body);
                    self.requests
                        .retain(|q| (q.piece, q.offset) != (c.piece, c.offset));
                }
                _ => {}
            }
        }
        self.inbox.drain(..at);
        r
    }

    pub fn unchoke(&mut self) -> Vec<u8> {
        self.choking = false;
        message(UNCHOKE, &[])
    }

    pub fn is_choking(&self) -> bool {
        self.choking
    }

    /// Chokes us, rejecting what we had asked for.
    pub fn choke(&mut self) -> Vec<Vec<u8>> {
        self.choking = true;
        let mut out = vec![message(CHOKE, &[])];
        for r in self.requests.drain(..) {
            let mut body = Vec::with_capacity(12);
            body.extend_from_slice(&r.piece.to_be_bytes());
            body.extend_from_slice(&r.offset.to_be_bytes());
            body.extend_from_slice(&r.length.to_be_bytes());
            out.push(message(REJECT, &body));
        }
        out
    }

    /// Whether a serve turn would send something.
    pub fn can_serve(&self, now: Time) -> bool {
        self.conn.is_some() && !self.choking && !self.requests.is_empty() && !self.stalled(now)
    }

    fn stalled(&self, now: Time) -> bool {
        self.how.stall.is_some_and(|s| now >= self.since + s)
    }

    /// Sends the next block, made from `content`, unless it is pausing.
    pub fn serve(&mut self, content: &Content, now: Time) -> Turn {
        if !self.can_serve(now) {
            return Turn::Idle;
        }
        if let Some(until) = self.paused_until(now) {
            return Turn::Wait(until);
        }
        let meta = content.meta();
        let req = loop {
            let Some(req) = self.requests.pop_front() else {
                return Turn::Idle;
            };
            let fits = req.piece < meta.piece_count()
                && req.offset as u64 + req.length as u64 <= meta.piece_size(req.piece) as u64;
            if fits {
                break req;
            }
        };
        let mut msg = Vec::with_capacity(13 + req.length as usize);
        msg.extend_from_slice(&(9 + req.length).to_be_bytes());
        msg.push(PIECE);
        msg.extend_from_slice(&req.piece.to_be_bytes());
        msg.extend_from_slice(&req.offset.to_be_bytes());
        let start = msg.len();
        msg.resize(start + req.length as usize, 0);
        content.fill(
            meta.piece_offset(req.piece) + req.offset as u64,
            &mut msg[start..],
        );
        if self.rng.chance(self.how.corrupt) {
            msg[start] ^= 0xff;
        }
        Turn::Sent(msg)
    }

    /// How long its upload takes to send `bytes` from `now`, at its rate of the moment.
    pub fn send_time(&self, bytes: usize, now: Time) -> Duration {
        let period = now.as_micros() / SWING_PERIOD.as_micros() as u64;
        let u = (mix(self.seed ^ period) >> 11) as f64 / (1u64 << 53) as f64;
        let factor = 1.0 + self.how.swing * (2.0 * u - 1.0);
        Duration::from_secs_f64(bytes as f64 / (self.how.rate * factor.max(0.05)))
    }

    /// The end of a hiccup it is in at `now`.
    fn paused_until(&self, now: Time) -> Option<Time> {
        if self.how.hiccups <= 0.0 {
            return None;
        }
        let second = now.since(self.since).as_secs();
        (second.saturating_sub(MAX_HICCUP_SECS)..=second)
            .filter_map(|s| {
                let roll = mix(self.seed ^ s.wrapping_mul(0xA24B_AED4_963E_E407));
                let hit = ((roll >> 11) as f64 / (1u64 << 53) as f64) < self.how.hiccups;
                let secs = 1 + (roll % MAX_HICCUP_SECS);
                hit.then(|| self.since + Duration::from_secs(s + secs))
            })
            .filter(|end| *end > now)
            .max()
    }
}

/// What a serve turn did.
pub enum Turn {
    Sent(Vec<u8>),
    /// Pausing; try again then.
    Wait(Time),
    Idle,
}

fn message(id: u8, body: &[u8]) -> Vec<u8> {
    let mut m = Vec::with_capacity(5 + body.len());
    m.extend_from_slice(&(1 + body.len() as u32).to_be_bytes());
    m.push(id);
    m.extend_from_slice(body);
    m
}

fn request(body: &[u8]) -> Request {
    let at = |i: usize| u32::from_be_bytes(body[i..i + 4].try_into().unwrap());
    Request {
        piece: at(0),
        offset: at(4),
        length: at(8),
    }
}
