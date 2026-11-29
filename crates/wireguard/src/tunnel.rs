use crate::crypto::{self, TAG};
use crate::handshake::{self, Finished, INITIATION_LEN, Initiation, Keys};
use std::collections::VecDeque;
use std::time::{Duration, Instant};

const DATA: u8 = 4;
const HEADER: usize = 16;
/// What sending adds to a packet: the header, padding to 16 bytes, and the tag.
pub const OVERHEAD: usize = HEADER + 15 + TAG;
const REKEY_AFTER_MESSAGES: u64 = 1 << 60;
const REJECT_AFTER_MESSAGES: u64 = u64::MAX - (1 << 13);
const REKEY_AFTER_TIME: Duration = Duration::from_secs(120);
const REJECT_AFTER_TIME: Duration = Duration::from_secs(180);
const REKEY_ATTEMPT_TIME: Duration = Duration::from_secs(90);
const REKEY_TIMEOUT: Duration = Duration::from_secs(5);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);
const COOKIE_LIFETIME: Duration = Duration::from_secs(120);
/// Packets kept while a handshake is under way.
const QUEUE: usize = 128;

/// What the caller does next.
#[derive(Debug, PartialEq, Eq)]
pub enum Out<'a> {
    /// Send these bytes to the peer's endpoint.
    Network(&'a [u8]),
    /// An IP packet that came through the tunnel.
    Packet(&'a [u8]),
    Nothing,
}

/// A client's tunnel to one peer: handshakes when it needs keys, encrypts what goes
/// out, decrypts what comes in, and keeps the session alive.
pub struct Tunnel {
    keys: Keys,
    keepalive: Option<Duration>,
    current: Option<Session>,
    previous: Option<Session>,
    pending: Option<Pending>,
    cookie: Option<([u8; 16], Instant)>,
    queue: VecDeque<Vec<u8>>,
    /// The first packet on a new session, which lets the peer send on it.
    confirm: bool,
    last_sent: Option<Instant>,
    /// Packets with data in them, not keepalives.
    data_received: Option<Instant>,
    /// Data sent with nothing back since.
    unanswered: Option<Instant>,
}

struct Session {
    local: u32,
    remote: u32,
    send: [u8; 32],
    receive: [u8; 32],
    sent: u64,
    replay: Replay,
    started: Instant,
}

struct Pending {
    index: u32,
    /// The latest initiation sent; each retry is a new one.
    initiation: Option<Initiation>,
    /// When the first went out.
    first: Instant,
    retry_at: Instant,
}

impl Tunnel {
    pub fn new(
        private: [u8; 32],
        peer: [u8; 32],
        preshared: Option<[u8; 32]>,
        keepalive: Option<Duration>,
    ) -> Tunnel {
        Tunnel {
            keys: Keys::new(private, peer, preshared),
            keepalive,
            current: None,
            previous: None,
            pending: None,
            cookie: None,
            queue: VecDeque::new(),
            confirm: false,
            last_sent: None,
            data_received: None,
            unanswered: None,
        }
    }

    /// Encrypts an IP packet into `out`, which holds `packet.len() + OVERHEAD`. With no
    /// session to send it on, the packet waits and a handshake goes out instead.
    pub fn send<'a>(&mut self, packet: &[u8], out: &'a mut [u8], now: Instant) -> Out<'a> {
        if !self.is_up(now) {
            if self.queue.len() >= QUEUE {
                self.queue.pop_front();
            }
            self.queue.push_back(packet.to_vec());
            if self.pending.is_some() {
                return Out::Nothing;
            }
            self.start_handshake(now);
            return self.send_initiation(out, now);
        }
        let len = self.seal(packet, out, now);
        if self.current.as_ref().is_some_and(|s| s.wants_rekey(now)) {
            self.start_handshake(now);
        }
        Out::Network(&out[..len])
    }

    /// Starts a handshake if there is no session and none under way; `poll` sends it.
    pub fn connect(&mut self, now: Instant) {
        if !self.is_up(now) {
            self.start_handshake(now);
        }
    }

    /// A datagram from the peer. A packet in it is written into `out`.
    pub fn receive<'a>(&mut self, datagram: &[u8], out: &'a mut [u8], now: Instant) -> Out<'a> {
        match datagram.first() {
            Some(&handshake::RESPONSE) => self.on_response(datagram, now),
            Some(&handshake::COOKIE_REPLY) => self.on_cookie(datagram, now),
            Some(&DATA) => return self.on_data(datagram, out, now),
            _ => {}
        }
        Out::Nothing
    }

    /// What is due: a handshake to try again, packets that waited for a session, a
    /// keepalive. Call after `send` and `receive` until it gives `Nothing`, and at `deadline`.
    pub fn poll<'a>(&mut self, out: &'a mut [u8], now: Instant) -> Out<'a> {
        if let Some(p) = &self.pending
            && now >= p.retry_at
        {
            if now.duration_since(p.first) >= REKEY_ATTEMPT_TIME {
                log::debug!("no answer to handshakes for {REKEY_ATTEMPT_TIME:?}");
                self.pending = None;
                self.queue.clear();
            } else {
                return self.send_initiation(out, now);
            }
        }
        if !self.is_up(now) {
            if self
                .current
                .as_ref()
                .is_some_and(|s| now.duration_since(s.started) >= 3 * REJECT_AFTER_TIME)
            {
                self.current = None;
                self.previous = None;
            }
            return Out::Nothing;
        }
        if let Some(packet) = self.queue.pop_front() {
            let len = self.seal(&packet, out, now);
            return Out::Network(&out[..len]);
        }
        if self
            .unanswered
            .is_some_and(|at| now >= at + KEEPALIVE_TIMEOUT + REKEY_TIMEOUT)
            && self.pending.is_none()
        {
            log::debug!("nothing back from the peer; handshaking again");
            self.unanswered = None;
            self.start_handshake(now);
            return self.send_initiation(out, now);
        }
        if self.keepalive_at().is_some_and(|at| now >= at) {
            let len = self.seal(&[], out, now);
            return Out::Network(&out[..len]);
        }
        Out::Nothing
    }

    /// When `poll` next has something to do.
    pub fn deadline(&self) -> Option<Instant> {
        [
            self.pending.as_ref().map(|p| p.retry_at),
            self.unanswered
                .map(|at| at + KEEPALIVE_TIMEOUT + REKEY_TIMEOUT),
            self.keepalive_at(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    pub fn is_up(&self, now: Instant) -> bool {
        self.current.as_ref().is_some_and(|s| s.can_send(now))
    }

    pub fn handshake_at(&self) -> Option<Instant> {
        self.current.as_ref().map(|s| s.started)
    }

    /// When a keepalive is owed: at once on a new session, a while after data came in
    /// with nothing sent since, or after the persistent interval of quiet.
    fn keepalive_at(&self) -> Option<Instant> {
        let started = self.current.as_ref()?.started;
        let answer = self
            .data_received
            .filter(|got| self.last_sent.is_none_or(|sent| sent < *got))
            .map(|got| got + KEEPALIVE_TIMEOUT);
        let persistent = self
            .keepalive
            .map(|every| self.last_sent.unwrap_or(started) + every);
        [self.confirm.then_some(started), answer, persistent]
            .into_iter()
            .flatten()
            .min()
    }

    fn start_handshake(&mut self, now: Instant) {
        if self.pending.is_some() {
            return;
        }
        self.pending = Some(Pending {
            index: self.new_index(),
            initiation: None,
            first: now,
            retry_at: now,
        });
    }

    fn send_initiation<'a>(&mut self, out: &'a mut [u8], now: Instant) -> Out<'a> {
        let Some(p) = self.pending.as_mut() else {
            return Out::Nothing;
        };
        let cookie = self
            .cookie
            .as_ref()
            .filter(|(_, at)| now.duration_since(*at) < COOKIE_LIFETIME)
            .map(|(c, _)| c);
        let buf: &mut [u8; INITIATION_LEN] = (&mut out[..INITIATION_LEN]).try_into().unwrap();
        p.initiation = Some(handshake::initiate(&self.keys, p.index, cookie, buf));
        let jitter = Duration::from_millis(u64::from(crypto::random::<1>()[0]) * 333 / 255);
        p.retry_at = now + REKEY_TIMEOUT + jitter;
        Out::Network(&out[..INITIATION_LEN])
    }

    fn on_response(&mut self, msg: &[u8], now: Instant) {
        let Some(initiation) = self.pending.as_ref().and_then(|p| p.initiation.as_ref()) else {
            return;
        };
        let Some(Finished {
            remote,
            send,
            receive,
        }) = handshake::finish(&self.keys, initiation, msg)
        else {
            log::debug!("a handshake response that doesn't check out");
            return;
        };
        let local = initiation.index;
        self.pending = None;
        self.previous = self.current.take();
        self.current = Some(Session {
            local,
            remote,
            send,
            receive,
            sent: 0,
            replay: Replay::default(),
            started: now,
        });
        self.confirm = true;
        log::debug!("handshake done");
    }

    fn on_cookie(&mut self, msg: &[u8], now: Instant) {
        let Some(initiation) = self.pending.as_ref().and_then(|p| p.initiation.as_ref()) else {
            return;
        };
        if let Some(cookie) = handshake::cookie(&self.keys, initiation, msg) {
            log::debug!("the peer is under load and sent a cookie");
            self.cookie = Some((cookie, now));
        }
    }

    fn on_data<'a>(&mut self, msg: &[u8], out: &'a mut [u8], now: Instant) -> Out<'a> {
        if msg.len() < HEADER + TAG || out.len() < msg.len() - HEADER {
            return Out::Nothing;
        }
        let index = u32::from_le_bytes(msg[4..8].try_into().unwrap());
        let counter = u64::from_le_bytes(msg[8..16].try_into().unwrap());
        let Some(session) = [self.current.as_mut(), self.previous.as_mut()]
            .into_iter()
            .flatten()
            .find(|s| s.local == index && now.duration_since(s.started) < REJECT_AFTER_TIME)
        else {
            return Out::Nothing;
        };
        let body = &mut out[..msg.len() - HEADER];
        body.copy_from_slice(&msg[HEADER..]);
        let Some(len) = crypto::open(&session.receive, counter, body, &[]) else {
            return Out::Nothing;
        };
        if counter >= REJECT_AFTER_MESSAGES || !session.replay.accept(counter) {
            return Out::Nothing;
        }
        let ageing = now.duration_since(session.started)
            >= REJECT_AFTER_TIME - KEEPALIVE_TIMEOUT - REKEY_TIMEOUT;
        self.unanswered = None;
        if ageing {
            self.start_handshake(now);
        }
        if len == 0 {
            return Out::Nothing;
        }
        self.data_received = Some(now);
        let packet = &out[..len];
        Out::Packet(&packet[..ip_len(packet).unwrap_or(len).min(len)])
    }

    /// Encrypts on the current session, padded to 16 bytes; returns the message's length.
    fn seal(&mut self, packet: &[u8], out: &mut [u8], now: Instant) -> usize {
        let session = self.current.as_mut().expect("a session to send on");
        let padded = packet.len().next_multiple_of(16);
        out[..4].copy_from_slice(&[DATA, 0, 0, 0]);
        out[4..8].copy_from_slice(&session.remote.to_le_bytes());
        out[8..16].copy_from_slice(&session.sent.to_le_bytes());
        out[HEADER..HEADER + packet.len()].copy_from_slice(packet);
        out[HEADER + packet.len()..HEADER + padded].fill(0);
        crypto::seal(&session.send, session.sent, &mut out[HEADER..], padded, &[]);
        session.sent += 1;
        self.last_sent = Some(now);
        self.confirm = false;
        if !packet.is_empty() && self.unanswered.is_none() {
            self.unanswered = Some(now);
        }
        HEADER + padded + TAG
    }

    fn new_index(&self) -> u32 {
        loop {
            let index = u32::from_le_bytes(crypto::random::<4>());
            let taken = [&self.current, &self.previous]
                .into_iter()
                .flatten()
                .any(|s| s.local == index);
            if !taken {
                return index;
            }
        }
    }
}

impl Session {
    fn can_send(&self, now: Instant) -> bool {
        self.sent < REJECT_AFTER_MESSAGES && now.duration_since(self.started) < REJECT_AFTER_TIME
    }

    fn wants_rekey(&self, now: Instant) -> bool {
        self.sent >= REKEY_AFTER_MESSAGES || now.duration_since(self.started) >= REKEY_AFTER_TIME
    }
}

/// The length an IPv4 or IPv6 header gives, so the padding comes off.
fn ip_len(packet: &[u8]) -> Option<usize> {
    match packet.first()? >> 4 {
        4 => Some(u16::from_be_bytes([*packet.get(2)?, *packet.get(3)?]) as usize),
        6 => Some(40 + u16::from_be_bytes([*packet.get(4)?, *packet.get(5)?]) as usize),
        _ => None,
    }
}

const REPLAY_BITS: u64 = 2048;
const REPLAY_WORDS: u64 = REPLAY_BITS / 64;
/// A word of the bitmap is cleared as the window moves into it.
const REPLAY_WINDOW: u64 = REPLAY_BITS - 64;

/// Counters seen lately, so none is accepted twice: the kernel's `counter_validate`.
#[derive(Default)]
struct Replay {
    /// One past the highest counter accepted.
    next: u64,
    bits: [u64; REPLAY_WORDS as usize],
}

impl Replay {
    fn accept(&mut self, counter: u64) -> bool {
        let n = counter + 1;
        if REPLAY_WINDOW + n < self.next {
            return false;
        }
        let index = n / 64;
        if n > self.next {
            let current = self.next / 64;
            for i in 1..=(index - current).min(REPLAY_WORDS) {
                self.bits[((current + i) % REPLAY_WORDS) as usize] = 0;
            }
            self.next = n;
        }
        let (word, mask) = ((index % REPLAY_WORDS) as usize, 1u64 << (n % 64));
        let fresh = self.bits[word] & mask == 0;
        self.bits[word] |= mask;
        fresh
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_repeats_and_old_counters() {
        let mut r = Replay::default();
        assert!(r.accept(0));
        assert!(!r.accept(0));
        assert!(r.accept(5));
        assert!(r.accept(3));
        assert!(!r.accept(3));
        assert!(r.accept(4000));
        assert!(!r.accept(5));
        assert!(r.accept(2100));
        assert!(!r.accept(2100));
        assert!(!r.accept(2000));
        assert!(r.accept(100_000));
        assert!(r.accept(99_999));
        assert!(!r.accept(4000));
    }
}
