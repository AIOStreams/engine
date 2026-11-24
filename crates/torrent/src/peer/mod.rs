mod blocklist;
mod book;
mod rate;

pub use blocklist::Blocklist;
pub(crate) use book::{Origin, PeerBook};
pub(crate) use rate::Rate;

use crate::action::Outbox;
use crate::id::ConnId;
use crate::wire::mse::{Cipher, Initiator};
use crate::wire::{BLOCK, BlockRef, ExtHandshake, Framer, Message};
use crate::{Bitfield, Time};
use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    Connecting,
    Handshaking,
    Active,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Inflight {
    pub piece: u32,
    pub block: u32,
    pub at: Time,
}

/// A rate this many times the best peer's, or this many bytes a second, earns urgent blocks.
const PROVEN_SHARE: f64 = 0.25;
const PROVEN_RATE: f64 = 256.0 * 1024.0;
const SLOW_START: u32 = 16;
/// Blocks a web seed is given at once, enough for its requests to run long.
const WEB_PIPELINE: u32 = 256;
const MIN_PIPELINE: u32 = 8;
/// Seconds of its rate read-ahead may keep queued at a peer near us.
const AHEAD_SECS: f64 = 0.5;
/// Round trip assumed, in seconds, for a peer that has sent no block yet.
const QUIET_RTT: f64 = 0.5;
/// A request this much older than one already served was skipped.
const SKIPPED: Duration = Duration::from_millis(500);

/// One connection and what we know of the peer behind it.
pub(crate) struct Peer {
    pub conn: ConnId,
    pub addr: SocketAddr,
    pub state: State,
    pub started: Time,
    pub framer: Framer,
    send: Vec<u8>,
    sent: usize,
    flush_queued: bool,
    /// The connection was opened encrypted.
    pub encrypted: bool,
    /// The peer opened the connection, so our handshake answers its own.
    pub incoming: bool,
    /// Dialled over uTP.
    pub utp: bool,
    /// The encryption handshake while it runs.
    pub mse: Option<Box<Initiator>>,
    /// Set when the peer chose RC4 for everything after the handshake.
    pub cipher: Option<Cipher>,

    pub peer_id: [u8; 20],
    pub fast: bool,
    pub ext: Option<ExtHandshake>,
    pub holdings: Holdings,
    pub choking_us: bool,
    pub am_interested: bool,
    pub unchoked_at: Option<Time>,

    pub inflight: VecDeque<Inflight>,
    /// Requests it may have in flight.
    pub cap: u32,
    pub rate: Rate,
    pub rtt: Option<Duration>,
    pub last_block: Time,
    /// When the latest-made request it has served was made.
    served: Time,
    pub last_recv: Time,
    pub last_send: Time,
    pub snubbed: bool,
    /// The block whose payload is being read, if we keep it.
    pub writing: Option<(u32, u32)>,
    /// A second copy of a block being read to check the first against.
    pub copy: Option<(u32, u32, Vec<u8>)>,
    pub metadata_inflight: u32,
    pub good_pieces: u32,
    pub bad_pieces: u32,
    /// Failed pieces it sent part of that haven't been settled yet.
    pub doubted: u32,
    pub wasted: u64,

    /// We let it ask us for blocks.
    pub unchoked: bool,
    /// It wants something we have.
    pub interested: bool,
    /// Blocks it asked us for, oldest first.
    pub asked: VecDeque<BlockRef>,
    pub up: Rate,
    /// Addresses sent to it by peer exchange.
    pub pex_sent: HashSet<SocketAddr>,
    pub web: Option<Box<Web>>,
}

/// A server holding the torrent's files, asked for blocks over HTTP rather than the wire.
pub(crate) struct Web {
    pub url: String,
    /// Blocks asked for and not yet fetched, in the order asked.
    pub asked: Vec<BlockRef>,
    /// Requests out to it.
    pub fetching: u32,
    /// Requests in a row that failed.
    pub fails: u32,
}

impl Peer {
    pub fn new(conn: ConnId, addr: SocketAddr, now: Time) -> Peer {
        Peer {
            conn,
            addr,
            state: State::Connecting,
            started: now,
            framer: Framer::new(),
            send: Vec::new(),
            sent: 0,
            flush_queued: false,
            encrypted: false,
            incoming: false,
            utp: false,
            mse: None,
            cipher: None,
            peer_id: [0; 20],
            fast: false,
            ext: None,
            holdings: Holdings::default(),
            choking_us: true,
            am_interested: false,
            unchoked_at: None,
            inflight: VecDeque::new(),
            cap: SLOW_START,
            rate: Rate::default(),
            rtt: None,
            last_block: now,
            served: Time::ZERO,
            last_recv: now,
            last_send: now,
            snubbed: false,
            writing: None,
            copy: None,
            metadata_inflight: 0,
            good_pieces: 0,
            bad_pieces: 0,
            doubted: 0,
            wasted: 0,
            unchoked: false,
            interested: false,
            asked: VecDeque::new(),
            up: Rate::default(),
            pex_sent: HashSet::new(),
            web: None,
        }
    }

    /// A web seed: never connecting, never choking, holding every piece.
    pub fn web(conn: ConnId, url: String, now: Time) -> Peer {
        let mut p = Peer::new(conn, SocketAddr::from(([0, 0, 0, 0], 0)), now);
        p.state = State::Active;
        p.choking_us = false;
        p.am_interested = true;
        p.holdings.set_all();
        p.cap = WEB_PIPELINE;
        p.web = Some(Box::new(Web {
            url,
            asked: Vec::new(),
            fetching: 0,
            fails: 0,
        }));
        p
    }

    pub fn is_web(&self) -> bool {
        self.web.is_some()
    }

    /// A web seed keeps the blocks asked of it to fetch, and takes nothing else.
    pub fn send(&mut self, message: &Message, out: &mut Outbox) {
        if let Some(web) = self.web.as_mut() {
            match message {
                Message::Request(b) => web.asked.push(*b),
                Message::Cancel(b) => web.asked.retain(|a| a != b),
                _ => {}
            }
            return;
        }
        self.send_with(out, |buf| message.write(buf));
    }

    /// Queues what `f` writes, encrypted when the connection is.
    pub fn send_with(&mut self, out: &mut Outbox, f: impl FnOnce(&mut Vec<u8>)) {
        if self.is_web() {
            return;
        }
        let start = self.send.len();
        f(&mut self.send);
        if let Some(c) = self.cipher.as_mut() {
            c.send.apply(&mut self.send[start..]);
        }
        out.flush(self.conn, &mut self.flush_queued);
    }

    /// Queues bytes as they are, for the encryption handshake.
    pub fn send_raw(&mut self, bytes: &[u8], out: &mut Outbox) {
        self.send.extend_from_slice(bytes);
        out.flush(self.conn, &mut self.flush_queued);
    }

    pub fn send_buf(&self) -> &[u8] {
        &self.send[self.sent..]
    }

    pub fn sent(&mut self, n: usize, now: Time) {
        self.sent = (self.sent + n).min(self.send.len());
        self.last_send = now;
        if self.sent == self.send.len() {
            self.send.clear();
            self.sent = 0;
            self.flush_queued = false;
        }
    }

    pub fn is_active(&self) -> bool {
        self.state == State::Active
    }

    /// Unchoked and not written off: may be asked for blocks.
    pub fn can_request(&self) -> bool {
        self.state == State::Active && !self.choking_us && !self.snubbed
    }

    /// Where others can reach it: where we reached it, or the port it named if it came to us.
    pub fn listen_addr(&self) -> Option<SocketAddr> {
        if self.is_web() {
            return None;
        }
        if !self.incoming {
            return Some(self.addr);
        }
        let port = self.ext.as_ref()?.listen_port?;
        Some(SocketAddr::new(self.addr.ip(), port))
    }

    pub fn has(&self, piece: u32) -> bool {
        self.holdings.has(piece)
    }

    /// Has supplied a piece that verified and nothing yet found or suspected wrong.
    pub fn trusted(&self) -> bool {
        self.good_pieces > 0 && self.bad_pieces == 0 && self.doubted == 0
    }

    pub fn reqq(&self) -> u32 {
        if self.is_web() {
            return WEB_PIPELINE;
        }
        self.ext
            .as_ref()
            .and_then(|e| e.reqq)
            .unwrap_or(250)
            .clamp(8, 500)
    }

    pub fn room(&self) -> u32 {
        self.cap.saturating_sub(self.inflight.len() as u32)
    }

    /// Whether it has shown a rate worth trusting with blocks a player waits on.
    pub fn proven(&self, best: f64) -> bool {
        let rate = self.rate.get();
        rate >= PROVEN_RATE || (rate > 32768.0 && rate >= best * PROVEN_SHARE)
    }

    /// Seconds until the request `ahead` places back in its queue arrives, `prior` standing
    /// in for an unmeasured rate. Infinite once it has gone quiet or skipped that request.
    pub fn eta(&self, ahead: usize, prior: f64, now: Time) -> f64 {
        if self.quiet(prior, now) {
            return f64::INFINITY;
        }
        if let Some(r) = self.inflight.get(ahead)
            && r.at + SKIPPED < self.served
        {
            return f64::INFINITY;
        }
        self.serve_time(ahead, prior)
    }

    /// Seconds to send `ahead` blocks and then one more, at the rate it has shown.
    pub fn serve_time(&self, ahead: usize, prior: f64) -> f64 {
        (ahead + 1) as f64 * BLOCK as f64 / self.rate_or(prior)
            + self.rtt.map_or(0.1, |r| r.as_secs_f64() / 2.0)
    }

    /// Has gone silent on the requests it holds.
    pub fn quiet(&self, prior: f64, now: Time) -> bool {
        self.inflight
            .front()
            .is_some_and(|r| self.silent_since(r.at, prior, now))
    }

    /// Has sent no block since `at` for well past its usual interval.
    pub fn silent_since(&self, at: Time, prior: f64, now: Time) -> bool {
        let silent = now.since(self.last_block.max(at)).as_secs_f64();
        let rtt = self
            .rtt
            .map_or(QUIET_RTT, |r| r.as_secs_f64().min(QUIET_RTT * 4.0));
        silent > (3.0 * BLOCK as f64 / self.rate_or(prior)).max(1.0) + rtt
    }

    pub fn rate_or(&self, prior: f64) -> f64 {
        if self.rate.get() > 1024.0 {
            self.rate.get()
        } else {
            prior
        }
    }

    /// Where the request for a block sits in its queue.
    pub fn queued(&self, piece: u32, block: u32) -> Option<usize> {
        self.inflight
            .iter()
            .position(|r| r.piece == piece && r.block == block)
    }

    pub fn unqueue(&mut self, piece: u32, block: u32) -> Option<Inflight> {
        let i = self.queued(piece, block)?;
        self.inflight.remove(i)
    }

    /// Sizes the pipeline to a second of its measured rate, or two round trips when longer.
    pub fn resize_pipeline(&mut self) {
        if self.rate.get() > 0.0 && !self.is_web() {
            let secs = self.rtt_secs().map_or(1.0, |r| (2.0 * r).max(1.0));
            let blocks = (self.rate.get() * secs / BLOCK as f64).ceil() as u32;
            self.cap = blocks.max(MIN_PIPELINE).min(self.reqq());
        }
    }

    /// Room for blocks no reader is close to; the rest of the pipeline is kept for urgent ones.
    pub fn ahead_room(&self) -> u32 {
        let cap = match self.rtt_secs() {
            Some(rtt) if self.rate.get() > 0.0 => {
                let secs = (1.5 * rtt).max(AHEAD_SECS);
                ((self.rate.get() * secs / BLOCK as f64).ceil() as u32).min(self.cap)
            }
            _ => self.cap / 2,
        };
        cap.max(MIN_PIPELINE / 2)
            .min(self.cap)
            .saturating_sub(self.inflight.len() as u32)
    }

    fn rtt_secs(&self) -> Option<f64> {
        self.rtt.map(|r| r.as_secs_f64())
    }

    /// A block arrived: before the rate is known, each one widens the pipeline by one.
    pub fn block_arrived(&mut self, len: u32, asked_at: Option<Time>, now: Time) {
        self.rate.add(len as u64);
        self.last_block = now;
        self.snubbed = false;
        if self.rate.get() == 0.0 {
            self.cap = (self.cap + 1).min(self.reqq());
        }
        if let Some(at) = asked_at {
            let took = now.since(at);
            if self.rtt.is_none_or(|r| took < r) {
                self.rtt = Some(took);
            }
            self.served = self.served.max(at);
        }
    }
}

/// Which pieces a peer has. Before the torrent's size is known the raw bits are kept.
#[derive(Debug, Default)]
pub(crate) struct Holdings {
    bits: Bitfield,
    raw: Vec<u8>,
    all: bool,
    known: bool,
}

impl Holdings {
    pub fn has(&self, piece: u32) -> bool {
        self.all || self.bits.get(piece)
    }

    pub fn is_all(&self) -> bool {
        self.all
    }

    pub fn is_seed(&self, pieces: u32) -> bool {
        self.all || (self.known && pieces > 0 && self.bits.count() == pieces)
    }

    pub fn set_all(&mut self) {
        self.all = true;
    }

    /// From a bitfield message. `pieces` is the piece count once known.
    pub fn set_bitfield(&mut self, bytes: &[u8], pieces: Option<u32>) -> bool {
        match pieces {
            Some(n) => match Bitfield::from_wire(bytes, n) {
                Some(bits) => {
                    self.bits = bits;
                    self.known = true;
                    true
                }
                None => false,
            },
            None => {
                self.raw = bytes.to_vec();
                true
            }
        }
    }

    /// From a have message. Returns whether it is news.
    pub fn have(&mut self, piece: u32, pieces: Option<u32>) -> bool {
        if self.all {
            return false;
        }
        match pieces {
            Some(n) if piece < n => {
                if !self.known {
                    self.bits = Bitfield::new(n);
                    self.known = true;
                }
                self.bits.set(piece)
            }
            Some(_) => false,
            None => {
                let byte = piece as usize / 8;
                if byte >= 1 << 20 {
                    return false;
                }
                if self.raw.len() <= byte {
                    self.raw.resize(byte + 1, 0);
                }
                let mask = 0x80 >> (piece % 8);
                let new = self.raw[byte] & mask == 0;
                self.raw[byte] |= mask;
                new
            }
        }
    }

    /// From a `lt_donthave` message. Returns whether it had the piece.
    pub fn lost(&mut self, piece: u32, pieces: u32) -> bool {
        if self.all {
            self.all = false;
            self.bits = Bitfield::full(pieces);
            self.known = true;
        }
        self.bits.clear(piece)
    }

    /// Applies what arrived before the piece count was known.
    pub fn resolve(&mut self, pieces: u32) {
        if self.all || self.known {
            return;
        }
        let mut raw = std::mem::take(&mut self.raw);
        raw.resize(pieces.div_ceil(8) as usize, 0);
        self.bits = Bitfield::from_wire(&raw, pieces).unwrap_or_else(|| Bitfield::new(pieces));
        self.known = true;
    }

    pub fn ones(&self, pieces: u32) -> Box<dyn Iterator<Item = u32> + '_> {
        if self.all {
            Box::new(0..pieces)
        } else {
            Box::new(self.bits.ones())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn holdings_before_and_after_metadata() {
        let mut h = Holdings::default();
        assert!(h.set_bitfield(&[0b1010_0000], None));
        assert!(h.have(9, None));
        assert!(!h.has(0));
        h.resolve(10);
        assert!(h.has(0) && h.has(2) && h.has(9) && !h.has(1));
        assert!(!h.have(2, Some(10)));
        assert!(h.have(1, Some(10)));
        assert!(!h.have(10, Some(10)));
        let mut seed = Holdings::default();
        seed.set_bitfield(&[0xff, 0xc0], Some(10));
        assert!(seed.is_seed(10));
    }

    #[test]
    fn pipeline_follows_the_rate() {
        let mut p = Peer::new(ConnId(1), "1.2.3.4:5".parse().unwrap(), Time::ZERO);
        assert_eq!(p.cap, SLOW_START);
        for _ in 0..20 {
            p.block_arrived(BLOCK, None, Time::ZERO);
        }
        assert_eq!(p.cap, SLOW_START + 20);
        p.rate.sample(Duration::from_secs(1));
        p.resize_pipeline();
        assert_eq!(p.cap, 20);
    }
}
