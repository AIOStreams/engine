//! uTP (BEP 29): ordered byte streams over the shared UDP socket, for peers TCP
//! does not reach.

mod conn;
mod packet;

pub(crate) use packet::is_utp;

use crate::Time;
use crate::action::{Action, Outbox};
use crate::id::{ConnId, IdMap};
use crate::rand::Rng;
use conn::{Change, Conn, State};
use packet::{Header, Kind};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;

/// What happened on uTP connections, for the session to act on.
pub(crate) enum Event {
    Connected(ConnId),
    Data(ConnId, Vec<u8>),
    /// There is room for more of the connection's bytes.
    Writable(ConnId),
    Closed(ConnId),
}

/// A connection a peer is opening, waiting for the session to take it or not.
pub(crate) struct Syn {
    from: SocketAddr,
    header: Header,
}

/// Every uTP connection on the shared UDP socket.
#[derive(Default)]
pub(crate) struct Utp {
    conns: IdMap<ConnId, Conn>,
    /// By the peer's address and the id its packets carry.
    by_key: HashMap<(SocketAddr, u16), ConnId>,
    events: VecDeque<Event>,
}

impl Utp {
    pub fn owns(&self, conn: ConnId) -> bool {
        self.conns.contains_key(&conn)
    }

    pub fn connect(
        &mut self,
        conn: ConnId,
        addr: SocketAddr,
        rng: &mut Rng,
        now: Time,
        out: &mut Outbox,
    ) {
        let recv_id = loop {
            let id = rng.next_u32() as u16;
            if !self.by_key.contains_key(&(addr, id)) {
                break id;
            }
        };
        let (c, syn) = Conn::connect(addr, recv_id, now);
        out.act(Action::Send {
            to: addr,
            data: syn,
        });
        self.by_key.insert((addr, recv_id), conn);
        self.conns.insert(conn, c);
    }

    /// Takes a datagram; a connection a peer opens comes back for the session to accept.
    pub fn datagram(&mut self, from: SocketAddr, data: &[u8], now: Time) -> Option<Syn> {
        let (header, at) = Header::parse(data)?;
        let key = match header.kind {
            Kind::Syn => (from, header.conn_id.wrapping_add(1)),
            _ => (from, header.conn_id),
        };
        let Some(&conn) = self.by_key.get(&key) else {
            return (header.kind == Kind::Syn).then_some(Syn { from, header });
        };
        if header.kind == Kind::Syn {
            return None;
        }
        let c = self.conns.get_mut(&conn)?;
        let change = c.received(&header, &data[at..], now);
        self.apply(conn, change);
        None
    }

    pub fn accept(&mut self, conn: ConnId, syn: Syn, rng: &mut Rng, now: Time, out: &mut Outbox) {
        let seq = rng.next_u32() as u16;
        let (c, answer) = Conn::accept(syn.from, &syn.header, seq, now);
        out.act(Action::Send {
            to: syn.from,
            data: answer,
        });
        self.by_key.insert((syn.from, c.recv_id), conn);
        self.conns.insert(conn, c);
    }

    fn apply(&mut self, conn: ConnId, change: Change) {
        let Some(c) = self.conns.get_mut(&conn) else {
            return;
        };
        if change.connected {
            self.events.push_back(Event::Connected(conn));
        }
        if !c.delivered.is_empty() {
            let data = std::mem::take(&mut c.delivered);
            self.events.push_back(Event::Data(conn, data));
        }
        if change.writable {
            self.events.push_back(Event::Writable(conn));
        }
        if change.closed || c.state == State::Closed {
            self.forget(conn);
            self.events.push_back(Event::Closed(conn));
        }
    }

    fn forget(&mut self, conn: ConnId) {
        if let Some(c) = self.conns.remove(&conn) {
            self.by_key.remove(&(c.addr, c.recv_id));
        }
    }

    /// Takes as much of `data` as the connection has room for, sending what its window allows.
    pub fn write(&mut self, conn: ConnId, data: &[u8], now: Time, out: &mut Outbox) -> usize {
        let Some(c) = self.conns.get_mut(&conn) else {
            return 0;
        };
        let n = c.write(data);
        let packets = c.flush(now);
        send(c, packets, out);
        n
    }

    pub fn close(&mut self, conn: ConnId, now: Time, out: &mut Outbox) {
        if let Some(c) = self.conns.get_mut(&conn) {
            let packets = c.close(now);
            send(c, packets, out);
        }
        self.forget(conn);
    }

    /// Sends the acks owed for what arrived since the last call.
    pub fn send_acks(&mut self, now: Time, out: &mut Outbox) {
        for c in self.conns.values_mut().filter(|c| c.ack_due) {
            let packets = c.flush(now);
            send(c, packets, out);
        }
    }

    pub fn tick(&mut self, now: Time, out: &mut Outbox) {
        let due: Vec<ConnId> = self
            .conns
            .iter()
            .filter(|(_, c)| c.deadline() <= now)
            .map(|(id, _)| *id)
            .collect();
        for conn in due {
            let Some(c) = self.conns.get_mut(&conn) else {
                continue;
            };
            let (packets, change) = c.tick(now);
            send(c, packets, out);
            self.apply(conn, change);
        }
    }

    pub fn deadline(&self) -> Option<Time> {
        self.conns.values().map(Conn::deadline).min()
    }

    pub fn take_events(&mut self) -> VecDeque<Event> {
        std::mem::take(&mut self.events)
    }
}

fn send(c: &Conn, packets: Vec<Vec<u8>>, out: &mut Outbox) {
    for data in packets {
        out.act(Action::Send { to: c.addr, data });
    }
}
