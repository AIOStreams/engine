use super::Session;
use super::incoming::Incoming;
use crate::Time;
use crate::id::ConnId;
use crate::utp::Event;
use std::net::SocketAddr;

impl Session {
    /// A uTP packet arrived. A connection a peer opens is taken only when the host
    /// listens, or when a relay introduced us to that peer.
    pub(super) fn utp_datagram(&mut self, from: SocketAddr, data: &[u8], now: Time) {
        if let Some(syn) = self.utp.datagram(from, data, now)
            && (self.config.listen.is_some()
                || self.torrents.values().any(|t| t.expects(from, now)))
            && self.online
            && !self.config.blocks(from)
        {
            let conn = ConnId(self.out.id());
            self.utp
                .accept(conn, syn, &mut self.rng, now, &mut self.out);
            self.incoming.insert(conn, Incoming::new(from, now));
        }
        self.route_utp(now);
    }

    /// Acts on what happened to uTP connections as it would on the driver's word for TCP.
    pub(super) fn route_utp(&mut self, now: Time) {
        for event in self.utp.take_events() {
            match event {
                Event::Connected(conn) => self.connected(conn, now),
                Event::Data(conn, data) => self.push(conn, &data, now),
                Event::Writable(conn) => self.flush_utp(conn, now),
                Event::Closed(conn) => self.closed(conn, now),
            }
        }
    }

    /// Moves what a uTP connection's peer has queued into the connection, and sends what
    /// its window allows of what the connection already holds.
    pub(super) fn flush_utp(&mut self, conn: ConnId, now: Time) {
        let data = self.send_buf(conn).to_vec();
        let n = self.utp.write(conn, &data, now, &mut self.out);
        if n > 0 {
            self.sent(conn, n, now);
        }
    }

    /// Whether a connection a torrent is opening goes over uTP.
    pub(super) fn dials_utp(&self, conn: ConnId) -> bool {
        self.routes
            .get(&conn)
            .and_then(|h| self.torrents.get(h))
            .is_some_and(|t| t.dials_utp(conn))
    }
}
