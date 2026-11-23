mod book;
mod rate;

pub(crate) use book::{Origin, PeerBook};
pub(crate) use rate::Rate;

use crate::action::Outbox;
use crate::id::ConnId;
use crate::wire::{BLOCK, ExtHandshake, Framer, Message};
use crate::{Bitfield, Time};
use std::collections::VecDeque;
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
const MIN_PIPELINE: u32 = 8;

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
    pub wasted: u64,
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
            last_recv: now,
            last_send: now,
            snubbed: false,
            writing: None,
            copy: None,
            metadata_inflight: 0,
            good_pieces: 0,
            bad_pieces: 0,
            wasted: 0,
        }
    }

    pub fn send(&mut self, message: &Message, out: &mut Outbox) {
        message.write(&mut self.send);
        out.flush(self.conn, &mut self.flush_queued);
    }

    pub fn send_with(&mut self, out: &mut Outbox, f: impl FnOnce(&mut Vec<u8>)) {
        f(&mut self.send);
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

    pub fn has(&self, piece: u32) -> bool {
        self.holdings.has(piece)
    }

    /// Has supplied a piece that verified and none that failed.
    pub fn trusted(&self) -> bool {
        self.good_pieces > 0 && self.bad_pieces == 0
    }

    pub fn reqq(&self) -> u32 {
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

    /// Seconds until a block asked for now would arrive, with `prior` as the rate of an unmeasured peer.
    pub fn eta(&self, prior: f64) -> f64 {
        let rate = if self.rate.get() > 1024.0 {
            self.rate.get()
        } else {
            prior
        };
        let queued = (self.inflight.len() as u64 + 1) * BLOCK as u64;
        queued as f64 / rate + self.rtt.map_or(0.1, |r| r.as_secs_f64() / 2.0)
    }

    /// Sizes the pipeline to a second of its measured rate.
    pub fn resize_pipeline(&mut self) {
        if self.rate.get() > 0.0 {
            let second = (self.rate.get() / BLOCK as f64).ceil() as u32;
            self.cap = second.max(MIN_PIPELINE).min(self.reqq());
        }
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
