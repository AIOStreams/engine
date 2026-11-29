//! What peers say: the handshake, wire messages and extension messages.

use super::Torrent;
use crate::ctx::Ctx;
use crate::id::ConnId;
use crate::peer::{Origin, State};
use crate::wire::holepunch::Holepunch;
use crate::wire::metadata::MetadataMessage;
use crate::wire::{
    BLOCK, ExtHandshake, Frame, Handshake, LT_DONTHAVE, Message, Ours, UT_HOLEPUNCH, UT_METADATA,
    UT_PEX, pex,
};
use std::net::SocketAddr;

impl Torrent {
    pub(super) fn process(&mut self, conn: ConnId, ctx: &mut Ctx) {
        loop {
            let Some(p) = self.peers.get_mut(&conn) else {
                return;
            };
            if p.framer.payload().is_some() {
                return;
            }
            let result = match p.framer.next() {
                Ok(None) => return,
                Ok(Some(Frame::Handshake(h))) => self.on_handshake(conn, h, ctx),
                Ok(Some(Frame::Message(m))) => self.on_message(conn, m, ctx),
                Ok(Some(Frame::Block(b))) => {
                    self.on_block(conn, b, ctx);
                    Ok(())
                }
                Err(e) => Err(match e {
                    crate::Error::Protocol(why) => why,
                    _ => "bad frame",
                }),
            };
            if let Err(why) = result {
                log::debug!(
                    "{}: dropping {}: {why}",
                    self.hash,
                    self.peers
                        .get(&conn)
                        .map_or_else(String::new, |p| p.addr.to_string())
                );
                self.remove_peer(conn, true, ctx);
                return;
            }
        }
    }

    fn on_handshake(
        &mut self,
        conn: ConnId,
        h: Handshake,
        ctx: &mut Ctx,
    ) -> Result<(), &'static str> {
        if h.info_hash != self.hash {
            return Err("wrong info hash");
        }
        if h.peer_id == self.peer_id {
            return Err("connected to ourselves");
        }
        let metadata_size = self.meta.as_ref().map(|m| m.info_bytes().len() as u32);
        let Some(p) = self.peers.get_mut(&conn) else {
            return Ok(());
        };
        self.first_handshake.get_or_insert(ctx.now);
        if p.incoming {
            let ours = Handshake {
                reserved: Handshake::OURS,
                info_hash: self.hash,
                peer_id: self.peer_id,
            };
            p.send_with(ctx.out, |buf| ours.write(buf));
        }
        p.peer_id = h.peer_id;
        p.fast = h.fast();
        p.state = State::Active;
        self.send_holdings(conn, ctx);
        let Some(p) = self.peers.get_mut(&conn) else {
            return Ok(());
        };
        if h.extensions() {
            let payload = ExtHandshake::ours(Ours {
                client: &ctx.config.identity.agent,
                reqq: ctx.config.reqq,
                metadata_size,
                listen: ctx.config.listen,
                private: self.private,
            });
            p.send(&Message::Extended(0, payload), ctx.out);
        }
        p.am_interested = true;
        p.send(&Message::Interested, ctx.out);
        self.ask_layers(ctx);
        Ok(())
    }

    fn on_message(&mut self, conn: ConnId, m: Message, ctx: &mut Ctx) -> Result<(), &'static str> {
        match m {
            Message::Request(b) => {
                self.on_request(conn, b, ctx);
                return Ok(());
            }
            Message::Cancel(b) => {
                self.on_cancel(conn, b);
                return Ok(());
            }
            Message::HashRequest(ask) => {
                self.on_hash_request(conn, ask, ctx);
                return Ok(());
            }
            Message::Hashes(ask, hashes) => {
                self.on_hashes(conn, ask, hashes, ctx);
                return Ok(());
            }
            Message::HashReject(ask) => {
                self.on_hash_reject(conn, ask, ctx);
                return Ok(());
            }
            _ => {}
        }
        let count = self.pieces.as_ref().map(|p| p.count());
        let Torrent {
            peers,
            pieces,
            upload,
            ..
        } = self;
        let Some(p) = peers.get_mut(&conn) else {
            return Ok(());
        };
        match m {
            Message::Choke => {
                p.choking_us = true;
                if let Some(pieces) = pieces.as_mut() {
                    for r in p.inflight.drain(..) {
                        pieces.release(r.piece, r.block, conn);
                    }
                }
            }
            Message::Unchoke => {
                if p.choking_us {
                    p.choking_us = false;
                    p.unchoked_at = Some(ctx.now);
                }
            }
            Message::Have(piece) => {
                if count.is_some_and(|n| piece >= n) {
                    return Err("have for a piece out of range");
                }
                if p.holdings.have(piece, count)
                    && let Some(pieces) = pieces.as_mut()
                {
                    pieces.add_availability(piece);
                }
            }
            Message::Bitfield(bytes) => {
                if !p.holdings.set_bitfield(&bytes, count) {
                    return Err("bitfield of the wrong size");
                }
                if let Some(pieces) = pieces.as_mut() {
                    for piece in p.holdings.ones(pieces.count()) {
                        pieces.add_availability(piece);
                    }
                }
            }
            Message::HaveAll => {
                if !p.holdings.is_all() {
                    p.holdings.set_all();
                    if let Some(pieces) = pieces.as_mut() {
                        pieces.seeds += 1;
                    }
                }
            }
            Message::Interested => {
                p.interested = true;
                upload.rechoke_due |= !p.unchoked;
                upload.serve_due |= !p.unchoked;
            }
            Message::NotInterested => {
                p.interested = false;
                upload.rechoke_due |= p.unchoked;
            }
            Message::Reject(b) => {
                let index = b.offset / BLOCK;
                if p.unqueue(b.piece, index).is_some()
                    && let Some(pieces) = pieces.as_mut()
                {
                    pieces.release(b.piece, index, conn);
                }
            }
            Message::Port(port) => {
                if port != 0 {
                    ctx.dht_nodes.push(SocketAddr::new(p.addr.ip(), port));
                }
            }
            Message::Extended(id, payload) => return self.on_extended(conn, id, &payload, ctx),
            Message::KeepAlive
            | Message::Request(_)
            | Message::Cancel(_)
            | Message::Suggest(_)
            | Message::HaveNone
            | Message::AllowedFast(_)
            | Message::HashRequest(_)
            | Message::Hashes(..)
            | Message::HashReject(_)
            | Message::Unknown(_) => {}
        }
        Ok(())
    }

    fn on_extended(
        &mut self,
        conn: ConnId,
        id: u8,
        payload: &[u8],
        ctx: &mut Ctx,
    ) -> Result<(), &'static str> {
        match id {
            UT_HOLEPUNCH if !self.private => {
                match Holepunch::parse(payload).ok_or("bad holepunch message")? {
                    Holepunch::Rendezvous(target) => self.introduce(conn, target, ctx),
                    Holepunch::Connect(addr) => {
                        log::debug!("{}: introduced to {addr}", self.hash);
                        self.punching.insert(addr, ctx.now);
                        self.book.punch(addr);
                        self.dial(ctx);
                    }
                    Holepunch::Error(addr, why) => {
                        log::debug!("{}: no introduction to {addr}: {why:?}", self.hash);
                    }
                }
            }
            LT_DONTHAVE => {
                let piece = <[u8; 4]>::try_from(payload).map_err(|_| "bad donthave message")?;
                let piece = u32::from_be_bytes(piece);
                if let (Some(p), Some(pieces)) = (self.peers.get_mut(&conn), self.pieces.as_mut())
                    && piece < pieces.count()
                    && p.holdings.lost(piece, pieces.count())
                {
                    pieces.remove_availability(piece);
                }
            }
            0 => {
                let ext = ExtHandshake::parse(payload).map_err(|_| "bad extension handshake")?;
                let size = ext.metadata_size;
                if let Some(p) = self.peers.get_mut(&conn) {
                    p.ext = Some(ext);
                    p.cap = p.cap.min(p.reqq());
                }
                if self.meta.is_none()
                    && let Some(size) = size
                    && self.fetch.offered(size)
                {
                    self.ask_metadata(conn, ctx);
                }
            }
            UT_METADATA => {
                match MetadataMessage::parse(payload).map_err(|_| "bad metadata message")? {
                    MetadataMessage::Request(piece) => self.serve_metadata(conn, piece, ctx),
                    MetadataMessage::Data {
                        piece,
                        total_size,
                        data,
                    } => {
                        if let Some(p) = self.peers.get_mut(&conn) {
                            p.metadata_inflight = p.metadata_inflight.saturating_sub(1);
                        }
                        if self.meta.is_none() {
                            match self.fetch.received(conn, piece, total_size, &data) {
                                Some(info) => self.on_info(info, ctx),
                                None => self.ask_metadata(conn, ctx),
                            }
                        }
                    }
                    MetadataMessage::Reject(piece) => {
                        self.fetch.rejected(conn, piece);
                        if let Some(p) = self.peers.get_mut(&conn) {
                            p.metadata_inflight = p.metadata_inflight.saturating_sub(1);
                            if let Some(ext) = p.ext.as_mut() {
                                ext.ut_metadata = 0;
                            }
                        }
                    }
                }
            }
            UT_PEX if !self.private => {
                if let Ok(added) = pex::added(payload) {
                    let relay = self
                        .peers
                        .get(&conn)
                        .filter(|p| p.ext.as_ref().is_some_and(|e| e.ut_holepunch != 0))
                        .map(|p| p.conn);
                    for (addr, flags) in added {
                        if addr.is_ipv4() || ctx.config.ipv6 {
                            self.book
                                .add(addr, Origin::Pex, flags & pex::FLAG_SEED != 0);
                            if let Some(relay) = relay {
                                self.book.set_relay(addr, relay);
                            }
                        }
                    }
                    self.dial(ctx);
                }
            }
            _ => {}
        }
        Ok(())
    }
}
