use super::packet::{Header, Kind, before};
use crate::Time;
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::time::Duration;

/// Payload bytes per packet: with the uTP, UDP and IPv6 headers and a SACK, the 1280 bytes
/// every path carries. VPNs and tunnels drop larger ones.
pub(crate) const MSS: usize = 1200;
const MIN_WINDOW: f64 = (2 * MSS) as f64;
const MAX_WINDOW: f64 = (4 << 20) as f64;
/// The queuing delay congestion control aims for.
const TARGET: f64 = 100_000.0;
/// How far the window may grow in one round trip outside slow start, in bytes.
const GAIN: f64 = 3000.0;
const MIN_RTO: Duration = Duration::from_millis(500);
const MAX_RTO: Duration = Duration::from_secs(20);
const SYN_TRIES: u32 = 3;
const MAX_TIMEOUTS: u32 = 6;
const RECV_WINDOW: usize = 1 << 20;
/// Unsent bytes a connection takes from its writer before asking it to wait.
const SEND_BUFFER: usize = 256 << 10;
const KEEPALIVE: Duration = Duration::from_secs(29);
const IDLE: Duration = Duration::from_secs(60);
/// The lowest delay over this long is taken as the path's own, without queues.
const BASE_DELAY_WINDOW: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    SynSent,
    Connected,
    Closed,
}

struct Sent {
    seq: u16,
    kind: Kind,
    payload: Vec<u8>,
    at: Time,
    sends: u32,
    acked: bool,
    /// Taken for lost: not counted in flight until sent again.
    resend: bool,
}

/// One uTP connection: a reliable, ordered byte stream over datagrams.
pub(crate) struct Conn {
    pub addr: SocketAddr,
    pub recv_id: u16,
    send_id: u16,
    pub state: State,
    seq: u16,
    ack: u16,
    unsent: VecDeque<u8>,
    sent: VecDeque<Sent>,
    inflight: usize,
    reorder: HashMap<u16, (Kind, Vec<u8>)>,
    reorder_bytes: usize,
    fin: Option<u16>,
    /// In-order bytes not yet handed on.
    pub delivered: Vec<u8>,
    cwnd: f64,
    slow_start: bool,
    peer_window: usize,
    rtt: Option<Duration>,
    rtt_var: Duration,
    rto: Duration,
    timeouts: u32,
    /// Our clock minus the peer's on the last packet, echoed back so it can see its delay.
    reply_micros: u32,
    base_delay: [(u32, Time); 2],
    last_ack: u16,
    dup_acks: u32,
    /// The gap last resent early, so one gap costs the window once.
    hole: Option<u16>,
    pub ack_due: bool,
    last_send: Time,
    last_recv: Time,
    started: Time,
    syn_tries: u32,
}

/// What a packet or a timer did to a connection.
#[derive(Default)]
pub(crate) struct Change {
    pub connected: bool,
    pub writable: bool,
    pub closed: bool,
}

fn micros(t: Time) -> u32 {
    t.as_micros() as u32
}

impl Conn {
    /// A connection we open: send the returned SYN.
    pub fn connect(addr: SocketAddr, recv_id: u16, now: Time) -> (Conn, Vec<u8>) {
        let mut c = Conn::new(addr, recv_id, recv_id.wrapping_add(1), 1, now);
        c.state = State::SynSent;
        let syn = c.packet(Kind::Syn, Vec::new(), now);
        (c, syn)
    }

    /// A connection a peer opened with `syn`: send the returned answer.
    pub fn accept(addr: SocketAddr, syn: &Header, seq: u16, now: Time) -> (Conn, Vec<u8>) {
        let mut c = Conn::new(addr, syn.conn_id.wrapping_add(1), syn.conn_id, seq, now);
        c.state = State::Connected;
        c.ack = syn.seq;
        c.reply_micros = micros(now).wrapping_sub(syn.timestamp);
        let answer = c.header(Kind::State, now).write(&[]);
        (c, answer)
    }

    fn new(addr: SocketAddr, recv_id: u16, send_id: u16, seq: u16, now: Time) -> Conn {
        Conn {
            addr,
            recv_id,
            send_id,
            state: State::Connected,
            seq,
            ack: 0,
            unsent: VecDeque::new(),
            sent: VecDeque::new(),
            inflight: 0,
            reorder: HashMap::new(),
            reorder_bytes: 0,
            fin: None,
            delivered: Vec::new(),
            cwnd: MIN_WINDOW * 2.0,
            slow_start: true,
            peer_window: RECV_WINDOW,
            rtt: None,
            rtt_var: Duration::ZERO,
            rto: Duration::from_secs(1),
            timeouts: 0,
            reply_micros: 0,
            base_delay: [(u32::MAX, now), (u32::MAX, now)],
            last_ack: 0,
            dup_acks: 0,
            hole: None,
            ack_due: false,
            last_send: now,
            last_recv: now,
            started: now,
            syn_tries: 1,
        }
    }

    fn header(&self, kind: Kind, now: Time) -> Header {
        Header {
            kind,
            conn_id: if kind == Kind::Syn {
                self.recv_id
            } else {
                self.send_id
            },
            timestamp: micros(now),
            timestamp_diff: self.reply_micros,
            window: RECV_WINDOW.saturating_sub(self.reorder_bytes) as u32,
            seq: self.seq,
            ack: self.ack,
            sack: self.sack(),
        }
    }

    /// A packet that takes a sequence number and waits for its ack.
    fn packet(&mut self, kind: Kind, payload: Vec<u8>, now: Time) -> Vec<u8> {
        let bytes = self.header(kind, now).write(&payload);
        self.inflight += payload.len();
        self.sent.push_back(Sent {
            seq: self.seq,
            kind,
            payload,
            at: now,
            sends: 1,
            acked: false,
            resend: false,
        });
        self.seq = self.seq.wrapping_add(1);
        self.last_send = now;
        self.ack_due = false;
        bytes
    }

    /// Bits for packets held out of order after the next one expected.
    fn sack(&self) -> Vec<u8> {
        if self.reorder.is_empty() {
            return Vec::new();
        }
        let mut bits = [0u8; 4];
        for i in 0..32u16 {
            if self.reorder.contains_key(&self.ack.wrapping_add(2 + i)) {
                bits[i as usize / 8] |= 1 << (i % 8);
            }
        }
        bits.to_vec()
    }

    /// Room for more bytes from the writer.
    pub fn room(&self) -> usize {
        SEND_BUFFER.saturating_sub(self.unsent.len())
    }

    /// Takes as much of `data` as there is room for.
    pub fn write(&mut self, data: &[u8]) -> usize {
        let n = data.len().min(self.room());
        self.unsent.extend(&data[..n]);
        n
    }

    /// Packets to send now: retransmissions, new data the window allows, and an ack if one is owed.
    pub fn flush(&mut self, now: Time) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if self.state != State::Connected {
            return out;
        }
        let window = (self.cwnd as usize).min(self.peer_window).max(MSS);
        let mut first = true;
        for i in 0..self.sent.len() {
            let s = &self.sent[i];
            if !s.resend || s.acked {
                continue;
            }
            // The oldest lost packet goes even with the window full, or nothing frees it.
            if !first && self.inflight + s.payload.len() > window {
                break;
            }
            first = false;
            self.inflight += s.payload.len();
            self.sent[i].resend = false;
            out.push(self.resend(i, now));
        }
        while !self.unsent.is_empty() && self.inflight + MSS.min(self.unsent.len()) <= window {
            let n = MSS.min(self.unsent.len());
            if n < MSS && self.partial_in_flight() {
                break;
            }
            let payload: Vec<u8> = self.unsent.drain(..n).collect();
            out.push(self.packet(Kind::Data, payload, now));
        }
        if self.ack_due || (out.is_empty() && now.since(self.last_send) >= KEEPALIVE) {
            out.push(self.header(Kind::State, now).write(&[]));
            self.ack_due = false;
            self.last_send = now;
        }
        out
    }

    /// Small writes wait while one short packet is unacknowledged, so they leave together.
    fn partial_in_flight(&self) -> bool {
        self.sent
            .iter()
            .any(|s| !s.acked && s.kind == Kind::Data && s.payload.len() < MSS)
    }

    /// Sends a packet again, as it was but for the timestamps and ack.
    fn resend(&mut self, i: usize, now: Time) -> Vec<u8> {
        let mut h = self.header(self.sent[i].kind, now);
        h.seq = self.sent[i].seq;
        let s = &mut self.sent[i];
        s.at = now;
        s.sends += 1;
        self.last_send = now;
        h.write(&s.payload)
    }

    /// Takes a packet from the peer.
    pub fn received(&mut self, h: &Header, payload: &[u8], now: Time) -> Change {
        let mut change = Change::default();
        self.last_recv = now;
        self.timeouts = 0;
        self.reply_micros = micros(now).wrapping_sub(h.timestamp);
        self.peer_window = h.window as usize;
        match h.kind {
            Kind::Reset => {
                self.state = State::Closed;
                change.closed = true;
                return change;
            }
            Kind::State if self.state == State::SynSent => {
                self.state = State::Connected;
                self.ack = h.seq.wrapping_sub(1);
                change.connected = true;
            }
            _ => {}
        }
        let acked = self.take_acks(h, now);
        if acked > 0 {
            self.grow(acked, h.timestamp_diff, now);
            change.writable = true;
        }
        if matches!(h.kind, Kind::Data | Kind::Fin) {
            self.take_data(h.seq, h.kind, payload);
        }
        if self.fin.is_some_and(|f| !before(self.ack, f)) {
            self.state = State::Closed;
            change.closed = true;
        }
        change
    }

    /// Drops what the peer acknowledged; returns the bytes it covered.
    fn take_acks(&mut self, h: &Header, now: Time) -> usize {
        let mut bytes = 0;
        let mut freed = 0;
        let mut rtt = None;
        for s in self.sent.iter_mut().filter(|s| !s.acked) {
            let sacked = before(h.ack.wrapping_add(1), s.seq) && {
                let i = s.seq.wrapping_sub(h.ack).wrapping_sub(2) as usize;
                h.sack.get(i / 8).is_some_and(|b| b & (1 << (i % 8)) != 0)
            };
            if !before(h.ack, s.seq) || sacked {
                s.acked = true;
                bytes += s.payload.len();
                if !s.resend {
                    freed += s.payload.len();
                }
                if s.sends == 1 {
                    rtt = Some(now.since(s.at));
                }
            }
        }
        self.inflight = self.inflight.saturating_sub(freed);
        while self.sent.front().is_some_and(|s| s.acked) {
            self.sent.pop_front();
        }
        if let Some(sample) = rtt {
            self.measure(sample);
        }
        let first_open = self.sent.iter().find(|s| !s.acked).map(|s| s.seq);
        let sacked_after = self.sent.iter().filter(|s| s.acked).count();
        if h.ack == self.last_ack && bytes == 0 && h.kind == Kind::State && first_open.is_some() {
            self.dup_acks += 1;
        } else {
            self.dup_acks = 0;
        }
        self.last_ack = h.ack;
        let gap = self.dup_acks == 3 || sacked_after >= 3 && bytes > 0;
        if gap && first_open.is_some() && first_open != self.hole {
            self.hole = first_open;
            self.lost();
            if let Some(s) = self.sent.iter_mut().find(|s| !s.acked && !s.resend) {
                s.resend = true;
                self.inflight = self.inflight.saturating_sub(s.payload.len());
            }
        }
        bytes
    }

    fn measure(&mut self, sample: Duration) {
        match self.rtt {
            None => {
                self.rtt = Some(sample);
                self.rtt_var = sample / 2;
            }
            Some(rtt) => {
                let delta = rtt.abs_diff(sample);
                self.rtt_var = (self.rtt_var * 3 + delta) / 4;
                self.rtt = Some((rtt * 7 + sample) / 8);
            }
        }
        self.rto = (self.rtt.unwrap() + self.rtt_var * 4).clamp(MIN_RTO, MAX_RTO);
    }

    /// LEDBAT: grows while the queuing delay is under target, shrinks above it.
    fn grow(&mut self, acked: usize, delay: u32, now: Time) {
        let queuing = if delay == 0 {
            0.0
        } else {
            self.note_delay(delay, now);
            let base = self.base_delay.iter().map(|d| d.0).min().unwrap_or(delay);
            delay.wrapping_sub(base) as f64
        };
        if self.slow_start && queuing < TARGET / 2.0 {
            self.cwnd += acked as f64;
        } else {
            self.slow_start = false;
            let off_target = ((TARGET - queuing) / TARGET).clamp(-1.0, 1.0);
            self.cwnd += GAIN * off_target * acked as f64 / self.cwnd.max(1.0);
        }
        self.cwnd = self.cwnd.clamp(MIN_WINDOW, MAX_WINDOW);
    }

    /// Keeps the lowest delay over the last two windows.
    fn note_delay(&mut self, delay: u32, now: Time) {
        if now.since(self.base_delay[1].1) >= BASE_DELAY_WINDOW {
            self.base_delay[0] = self.base_delay[1];
            self.base_delay[1] = (delay, now);
        } else if delay < self.base_delay[1].0 {
            self.base_delay[1].0 = delay;
        }
    }

    fn lost(&mut self) {
        self.slow_start = false;
        self.cwnd = (self.cwnd / 2.0).max(MIN_WINDOW);
    }

    fn take_data(&mut self, seq: u16, kind: Kind, payload: &[u8]) {
        if kind == Kind::Fin {
            self.fin = Some(seq);
        }
        let next = self.ack.wrapping_add(1);
        if seq == next {
            self.delivered.extend_from_slice(payload);
            self.ack = seq;
            while let Some((kind, data)) = self.reorder.remove(&self.ack.wrapping_add(1)) {
                self.reorder_bytes -= data.len();
                self.delivered.extend_from_slice(&data);
                self.ack = self.ack.wrapping_add(1);
                if kind == Kind::Fin {
                    self.fin = Some(self.ack);
                }
            }
        } else if before(next, seq) && self.reorder_bytes + payload.len() <= RECV_WINDOW {
            self.reorder_bytes += payload.len();
            self.reorder.insert(seq, (kind, payload.to_vec()));
        }
        self.ack_due = true;
    }

    /// When a timer next needs this connection.
    pub fn deadline(&self) -> Time {
        let oldest = self
            .sent
            .iter()
            .filter(|s| !s.acked && !s.resend)
            .map(|s| s.at)
            .min();
        match (self.state, oldest) {
            (State::Closed, _) => self.last_recv,
            (_, Some(at)) => at + self.rto,
            _ => self.last_send + KEEPALIVE,
        }
    }

    /// Runs timers: resends what went unacknowledged too long and gives up on a dead peer.
    pub fn tick(&mut self, now: Time) -> (Vec<Vec<u8>>, Change) {
        let mut change = Change::default();
        let mut out = Vec::new();
        if self.state == State::Closed {
            return (out, change);
        }
        if self.state == State::SynSent {
            if now.since(self.started) >= self.rto * self.syn_tries {
                if self.syn_tries >= SYN_TRIES {
                    self.state = State::Closed;
                    change.closed = true;
                    return (out, change);
                }
                self.syn_tries += 1;
                out.push(self.resend(0, now));
            }
            return (out, change);
        }
        let late = self
            .sent
            .iter()
            .any(|s| !s.acked && !s.resend && now.since(s.at) >= self.rto);
        if late {
            self.timeouts += 1;
            if self.timeouts > MAX_TIMEOUTS || now.since(self.last_recv) > IDLE {
                self.state = State::Closed;
                change.closed = true;
                return (out, change);
            }
            self.cwnd = MIN_WINDOW;
            self.slow_start = false;
            self.rto = (self.rto * 2).min(MAX_RTO);
            for s in self.sent.iter_mut().filter(|s| !s.acked && !s.resend) {
                s.resend = true;
                self.inflight = self.inflight.saturating_sub(s.payload.len());
            }
        }
        out.extend(self.flush(now));
        (out, change)
    }

    /// A FIN for after the data already queued.
    pub fn close(&mut self, now: Time) -> Vec<Vec<u8>> {
        if self.state != State::Connected {
            self.state = State::Closed;
            return Vec::new();
        }
        let mut out = self.flush(now);
        if self.unsent.is_empty() {
            out.push(self.packet(Kind::Fin, Vec::new(), now));
        }
        self.state = State::Closed;
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rand::Rng;

    /// Two ends passing packets, dropping and reordering some, until all bytes arrive.
    #[test]
    fn delivers_everything_in_order_over_a_bad_path() {
        let a_addr: SocketAddr = "10.0.0.1:1".parse().unwrap();
        let b_addr: SocketAddr = "10.0.0.2:2".parse().unwrap();
        let mut now = Time::ZERO;
        let (mut a, syn) = Conn::connect(b_addr, 100, now);
        let (syn_header, _) = Header::parse(&syn).unwrap();
        let (mut b, answer) = Conn::accept(a_addr, &syn_header, 5000, now);
        let (answer_header, _) = Header::parse(&answer).unwrap();
        assert!(a.received(&answer_header, &[], now).connected);

        let data: Vec<u8> = (0..300_000u32).map(|i| (i * 7) as u8).collect();
        assert_eq!(a.write(&data[..200_000]), 200_000);
        let mut written = 200_000;
        let mut rng = Rng::new(3);
        let mut to_b: Vec<Vec<u8>> = Vec::new();
        let mut to_a: Vec<Vec<u8>> = Vec::new();
        for _ in 0..20_000 {
            now += Duration::from_millis(5);
            if written < data.len() {
                written += a.write(&data[written..]);
            }
            let (late, _) = a.tick(now);
            to_b.extend(late);
            to_b.extend(a.flush(now));
            let mut batch = std::mem::take(&mut to_b);
            if batch.len() > 2 {
                batch.swap(0, 1);
            }
            for p in batch {
                if rng.next_u32().is_multiple_of(20) {
                    continue;
                }
                let (h, at) = Header::parse(&p).unwrap();
                b.received(&h, &p[at..], now);
            }
            let (late, _) = b.tick(now);
            to_a.extend(late);
            to_a.extend(b.flush(now));
            for p in std::mem::take(&mut to_a) {
                if rng.next_u32().is_multiple_of(20) {
                    continue;
                }
                let (h, at) = Header::parse(&p).unwrap();
                a.received(&h, &p[at..], now);
            }
            if b.delivered.len() == data.len() {
                break;
            }
        }
        assert_eq!(b.delivered, data);
    }
}
