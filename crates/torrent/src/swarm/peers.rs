//! Connections to peers, from dialing to dropping, and the bytes in between.

use super::{PUNCH_WINDOW, SCRATCH, Torrent};
use crate::action::Action;
use crate::ctx::Ctx;
use crate::id::ConnId;
use crate::peer::{Peer, State};
use crate::wire::holepunch::{Holepunch, Refusal};
use crate::wire::{Handshake, Message, mse};
use crate::{Config, Time};
use std::net::SocketAddr;
use std::time::Duration;

/// A reader waiting this long means the swarm needs widening.
const WAITING: Duration = Duration::from_secs(1);
/// Connections a peer on the local network may take beyond the usual count.
const LOCAL_EXTRA: usize = 8;

impl Torrent {
    /// Peers to hold: many while a stream starts or a reader waits, fewer once data flows.
    pub(super) fn peer_target(&self, config: &Config, now: Time) -> usize {
        let waiting = self.waiters.iter().any(|w| now.since(w.since) > WAITING);
        if self.starting() || waiting || self.streams.iter().any(|s| s.struggling) {
            config.start_peers
        } else {
            config.steady_peers
        }
    }

    pub(super) fn dial(&mut self, ctx: &mut Ctx) {
        if !ctx.online || self.parked {
            return;
        }
        self.start_web(ctx);
        let target = self.peer_target(ctx.config, ctx.now);
        while self.peers.len() < target && *ctx.half_open < ctx.config.half_open {
            let Some(dial) = self.book.next() else {
                break;
            };
            let addr = dial.addr;
            let conn = ConnId(ctx.out.id());
            let mut peer = Peer::new(conn, addr, ctx.now);
            peer.encrypted = dial.encrypt || ctx.config.encrypt_first;
            peer.utp = dial.utp || ctx.config.utp_only;
            self.peers.insert(conn, peer);
            ctx.routes.insert(conn, self.hash);
            *ctx.half_open += 1;
            ctx.out.act(Action::Connect { conn, addr });
        }
    }

    pub fn connected(&mut self, conn: ConnId, ctx: &mut Ctx) {
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        if p.state != State::Connecting {
            return;
        }
        *ctx.half_open -= 1;
        p.state = State::Handshaking;
        p.started = ctx.now;
        let h = Handshake {
            reserved: Handshake::OURS,
            info_hash: self.hash,
            peer_id: self.peer_id,
        };
        if p.encrypted {
            let mut ia = Vec::new();
            h.write(&mut ia);
            let provide = mse::PLAINTEXT | mse::RC4;
            let (initiator, first) = mse::Initiator::start(self.hash, ia, provide, ctx.rng);
            p.mse = Some(Box::new(initiator));
            p.send_raw(&first, ctx.out);
        } else {
            p.send_with(ctx.out, |buf| h.write(buf));
        }
    }

    /// Takes a connection a peer opened. `unsent` goes out first, as it is; `first` holds
    /// what the peer sent, its handshake first. False when there is no room for it.
    pub fn adopt(
        &mut self,
        conn: ConnId,
        addr: SocketAddr,
        cipher: Option<mse::Cipher>,
        unsent: &[u8],
        first: &[u8],
        ctx: &mut Ctx,
    ) -> bool {
        let room = ctx.config.start_peers + if is_local(addr) { LOCAL_EXTRA } else { 0 };
        if self.parked || self.peers.len() >= room || self.book.is_banned(addr) {
            return false;
        }
        let mut p = Peer::new(conn, addr, ctx.now);
        p.state = State::Handshaking;
        p.incoming = true;
        p.encrypted = cipher.is_some();
        if !unsent.is_empty() {
            p.send_raw(unsent, ctx.out);
        }
        p.cipher = cipher;
        let space = p.framer.space();
        if space.len() < first.len() {
            return false;
        }
        space[..first.len()].copy_from_slice(first);
        p.framer.filled(first.len());
        self.peers.insert(conn, p);
        ctx.routes.insert(conn, self.hash);
        self.process(conn, ctx);
        true
    }

    /// Forgets a connection; `close` asks the driver to close it too.
    pub fn remove_peer(&mut self, conn: ConnId, close: bool, ctx: &mut Ctx) {
        let Some(p) = self.peers.remove(&conn) else {
            return;
        };
        ctx.routes.remove(&conn);
        if p.state == State::Connecting {
            *ctx.half_open -= 1;
        }
        if let Some(pieces) = self.pieces.as_mut() {
            for r in &p.inflight {
                pieces.release(r.piece, r.block, conn);
            }
            if let Some((piece, block)) = p.writing {
                pieces.abort_write(piece, block, conn);
            }
            if p.holdings.is_all() {
                pieces.seeds = pieces.seeds.saturating_sub(1);
            } else {
                for piece in p.holdings.ones(pieces.count()) {
                    pieces.remove_availability(piece);
                }
            }
        }
        self.fetch.forget(conn);
        self.layers.forget(conn);
        if let Some(web) = &p.web {
            if p.bad_pieces > 0 {
                self.web.drop(&web.url);
            }
            self.web.forget(conn);
            return self.dial(ctx);
        }
        if !close && p.state == State::Handshaking && !p.encrypted {
            self.book.retry_encrypted(p.addr);
        }
        if p.state == State::Connecting && !p.utp && ctx.config.utp {
            self.book.retry_utp(p.addr);
        }
        if p.state == State::Connecting && p.utp {
            self.ask_introduction(p.addr, ctx);
        }
        if p.good_pieces > 0 && p.bad_pieces == 0 {
            self.book.mark_good(p.addr);
        }
        self.book.ended(p.addr, p.state == State::Active, ctx.now);
        if close {
            ctx.out.act(Action::Close(conn));
        }
        self.dial(ctx);
    }

    /// Neither TCP nor uTP reached it: the peer that told us of it may introduce us.
    fn ask_introduction(&mut self, addr: SocketAddr, ctx: &mut Ctx) {
        let Some(relay) = self.book.take_relay(addr) else {
            return;
        };
        let Some(r) = self.peers.get_mut(&relay).filter(|r| r.is_active()) else {
            return;
        };
        let id = r.ext.as_ref().map_or(0, |e| e.ut_holepunch);
        if id != 0 {
            log::debug!("{}: asking {} to introduce us to {addr}", self.hash, r.addr);
            let message = Holepunch::Rendezvous(addr).write();
            r.send(&Message::Extended(id, message), ctx.out);
        }
    }

    /// A peer asks us to introduce it to one we're connected to: both are told to
    /// connect to the other.
    pub(super) fn introduce(&mut self, asker: ConnId, target: SocketAddr, ctx: &mut Ctx) {
        let Some(a) = self.peers.get(&asker) else {
            return;
        };
        let asker_addr = a.listen_addr().unwrap_or(a.addr);
        let found = self
            .peers
            .values()
            .find(|p| p.is_active() && p.listen_addr() == Some(target))
            .map(|p| (p.conn, p.ext.as_ref().map_or(0, |e| e.ut_holepunch)));
        let refusal = match found {
            _ if target == asker_addr || target == a.addr => Refusal::NoSelf,
            None => Refusal::NotConnected,
            Some((_, 0)) => Refusal::NoSupport,
            Some((other, id)) => {
                if let Some(p) = self.peers.get_mut(&other) {
                    let message = Holepunch::Connect(asker_addr).write();
                    p.send(&Message::Extended(id, message), ctx.out);
                }
                self.reply_holepunch(asker, Holepunch::Connect(target), ctx);
                return;
            }
        };
        self.reply_holepunch(asker, Holepunch::Error(target, refusal), ctx);
    }

    fn reply_holepunch(&mut self, conn: ConnId, message: Holepunch, ctx: &mut Ctx) {
        if let Some(p) = self.peers.get_mut(&conn) {
            let id = p.ext.as_ref().map_or(0, |e| e.ut_holepunch);
            if id != 0 {
                p.send(&Message::Extended(id, message.write()), ctx.out);
            }
        }
    }

    pub fn expects(&self, addr: SocketAddr, now: Time) -> bool {
        self.punching
            .get(&addr)
            .is_some_and(|at| now.since(*at) < PUNCH_WINDOW)
    }

    pub fn good_peers(&self, max: usize) -> Vec<SocketAddr> {
        let mut live: Vec<&Peer> = self
            .peers
            .values()
            .filter(|p| p.good_pieces > 0 && p.bad_pieces == 0 && !p.is_web())
            .collect();
        live.sort_by(|a, b| b.rate.get().total_cmp(&a.rate.get()));
        let mut out: Vec<SocketAddr> = live.iter().map(|p| p.addr).collect();
        for addr in self.book.good() {
            if out.len() >= max {
                break;
            }
            if !out.contains(&addr) {
                out.push(addr);
            }
        }
        out.truncate(max);
        out
    }

    pub fn dials_utp(&self, conn: ConnId) -> bool {
        self.peers
            .get(&conn)
            .is_some_and(|p| p.utp && p.state == State::Connecting)
    }

    pub fn remove_all(&mut self, ctx: &mut Ctx) {
        let conns: Vec<ConnId> = self.peers.keys().copied().collect();
        for conn in conns {
            self.remove_peer(conn, true, ctx);
        }
    }

    pub fn send_buf(&self, conn: ConnId) -> &[u8] {
        self.peers.get(&conn).map_or(&[], |p| p.send_buf())
    }

    pub fn sent(&mut self, conn: ConnId, n: usize, now: Time) {
        if let Some(p) = self.peers.get_mut(&conn) {
            p.sent(n, now);
            self.upload.serve_due |= p.send_buf().is_empty() && !p.asked.is_empty();
        }
    }

    pub fn serve_due(&self) -> bool {
        self.upload.serve_due
    }

    /// Where the next bytes from the connection go, in order: the rest of a
    /// block's payload in its piece, then the framer for what follows it.
    pub fn recv_bufs(&mut self, conn: ConnId) -> Option<[&mut [u8]; 2]> {
        let Torrent {
            peers,
            pieces,
            scratch,
            ..
        } = self;
        let p = peers.get_mut(&conn)?;
        if let Some(mse) = p.mse.as_mut() {
            return Some([mse.space(), &mut []]);
        }
        let Some((block, done)) = p.framer.payload() else {
            return Some([p.framer.space(), &mut []]);
        };
        let rest = (block.length - done) as usize;
        if let Some((_, _, copy)) = p.copy.as_mut() {
            let first = &mut copy[done as usize..];
            let then = if first.len() == rest {
                p.framer.space()
            } else {
                &mut []
            };
            return Some([first, then]);
        }
        let region = match p.writing {
            Some((piece, index)) => pieces
                .as_mut()
                .and_then(|pieces| pieces.region(piece, index)),
            None => None,
        };
        let first = match region {
            Some(region) => &mut region[done as usize..],
            None => {
                p.writing = None;
                &mut scratch[..rest.min(SCRATCH)]
            }
        };
        let then = if first.len() == rest {
            p.framer.space()
        } else {
            &mut []
        };
        Some([first, then])
    }

    /// `n` bytes landed in `recv_bufs`.
    pub fn received(&mut self, conn: ConnId, mut n: usize, ctx: &mut Ctx) {
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        p.last_recv = ctx.now;
        if p.mse.is_some() {
            return self.negotiated(conn, n, ctx);
        }
        if let Some(mut cipher) = p.cipher.take() {
            if let Some([first, then]) = self.recv_bufs(conn) {
                let k = n.min(first.len());
                cipher.recv.apply(&mut first[..k]);
                cipher.recv.apply(&mut then[..n - k]);
            }
            let Some(p) = self.peers.get_mut(&conn) else {
                return;
            };
            p.cipher = Some(cipher);
        }
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        if let Some((block, done)) = p.framer.payload() {
            let payload = n.min((block.length - done) as usize);
            n -= payload;
            if let Some(block) = p.framer.payload_filled(payload) {
                self.block_done(conn, block, ctx);
            }
        }
        if n > 0
            && let Some(p) = self.peers.get_mut(&conn)
        {
            p.framer.filled(n);
        }
        self.process(conn, ctx);
        self.report_readable(ctx);
        self.assign_due = true;
    }

    /// Bytes of the encryption handshake arrived.
    fn negotiated(&mut self, conn: ConnId, n: usize, ctx: &mut Ctx) {
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        let Some(mse) = p.mse.as_mut() else {
            return;
        };
        match mse.filled(n) {
            Ok(mse::Step::More) => {}
            Ok(mse::Step::Send(bytes)) => p.send_raw(&bytes, ctx.out),
            Ok(mse::Step::Done(done)) => {
                log::debug!(
                    "{}: encrypted with {}, {} after",
                    self.hash,
                    p.addr,
                    if done.cipher.is_some() {
                        "rc4"
                    } else {
                        "plaintext"
                    }
                );
                p.mse = None;
                p.cipher = done.cipher;
                let space = p.framer.space();
                let k = done.rest.len().min(space.len());
                space[..k].copy_from_slice(&done.rest[..k]);
                p.framer.filled(k);
                self.process(conn, ctx);
            }
            Err(why) => {
                log::debug!("{}: encryption with {} failed: {why}", self.hash, p.addr);
                self.remove_peer(conn, true, ctx);
            }
        }
    }
}

/// On a private, link-local or loopback address.
fn is_local(addr: SocketAddr) -> bool {
    match addr.ip() {
        std::net::IpAddr::V4(ip) => ip.is_private() || ip.is_link_local() || ip.is_loopback(),
        std::net::IpAddr::V6(ip) => {
            let first = ip.segments()[0];
            ip.is_loopback() || first & 0xfe00 == 0xfc00 || first & 0xffc0 == 0xfe80
        }
    }
}
