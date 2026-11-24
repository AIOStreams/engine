use super::Session;
use crate::action::Action;
use crate::id::ConnId;
use crate::rand::Rng;
use crate::wire::mse::{self, Answer, Cipher, Responder};
use crate::{InfoHash, Time};
use std::net::SocketAddr;
use std::time::Duration;

const HANDSHAKE: usize = 68;
const PROTOCOL_LEN: u8 = 19;
/// An incoming connection that hasn't named a torrent by then is closed.
const NAMING: Duration = Duration::from_secs(10);

/// A connection a peer opened, before it says which torrent it wants.
pub(crate) struct Incoming {
    addr: SocketAddr,
    since: Time,
    buf: [u8; HANDSHAKE],
    filled: usize,
    mse: Option<Box<Responder>>,
    out: Vec<u8>,
    sent: usize,
}

enum Sniffed {
    More,
    /// Bytes for the peer before it names a torrent.
    Send(Vec<u8>),
    Named {
        info_hash: InfoHash,
        cipher: Option<Box<Cipher>>,
        /// The peer's first bytes, its handshake among them, decrypted.
        first: Vec<u8>,
    },
}

impl Incoming {
    pub(super) fn new(addr: SocketAddr, now: Time) -> Incoming {
        Incoming {
            addr,
            since: now,
            buf: [0; HANDSHAKE],
            filled: 0,
            mse: None,
            out: Vec::new(),
            sent: 0,
        }
    }

    fn space(&mut self) -> &mut [u8] {
        match self.mse.as_mut() {
            Some(r) => r.space(),
            None => &mut self.buf[self.filled..],
        }
    }

    /// A plaintext handshake starts with its protocol's length; anything else is encrypted.
    fn filled(
        &mut self,
        n: usize,
        torrents: &[InfoHash],
        rng: &mut Rng,
    ) -> Result<Sniffed, &'static str> {
        let mse = match self.mse.as_mut() {
            Some(mse) => mse,
            None => {
                self.filled += n;
                if self.buf[0] == PROTOCOL_LEN {
                    if self.filled < HANDSHAKE {
                        return Ok(Sniffed::More);
                    }
                    let info_hash = InfoHash::new(self.buf[28..48].try_into().unwrap());
                    let first = self.buf.to_vec();
                    return Ok(Sniffed::Named {
                        info_hash,
                        cipher: None,
                        first,
                    });
                }
                let mut r = Responder::new(torrents.to_vec(), mse::PLAINTEXT | mse::RC4, rng);
                r.space()[..self.filled].copy_from_slice(&self.buf[..self.filled]);
                let mse = self.mse.insert(Box::new(r));
                return Ok(match mse.filled(self.filled, rng)? {
                    Answer::More => Sniffed::More,
                    Answer::Send(out) => Sniffed::Send(out),
                    Answer::Accepted(..) => return Err("encryption ended early"),
                });
            }
        };
        Ok(match mse.filled(n, rng)? {
            Answer::More => Sniffed::More,
            Answer::Send(out) => Sniffed::Send(out),
            Answer::Accepted(accepted, answer) => {
                self.out.extend_from_slice(&answer);
                Sniffed::Named {
                    info_hash: accepted.info_hash,
                    cipher: accepted.done.cipher.map(Box::new),
                    first: accepted.done.rest,
                }
            }
        })
    }
}

impl Session {
    /// Whether a peer may connect from `addr`; the host closes the connection otherwise.
    pub fn admits(&self, addr: SocketAddr) -> bool {
        !self.config.blocks(addr)
    }

    /// A peer connected to us; its first bytes say which torrent it wants.
    pub fn accepted(&mut self, addr: SocketAddr, now: Time) -> ConnId {
        let conn = ConnId(self.out.id());
        self.incoming.insert(conn, Incoming::new(addr, now));
        conn
    }

    pub(super) fn incoming_space(&mut self, conn: ConnId) -> Option<&mut [u8]> {
        Some(self.incoming.get_mut(&conn)?.space())
    }

    pub(super) fn incoming_unsent(&self, conn: ConnId) -> Option<&[u8]> {
        let i = self.incoming.get(&conn)?;
        Some(&i.out[i.sent..])
    }

    pub(super) fn incoming_sent(&mut self, conn: ConnId, n: usize) -> bool {
        let Some(i) = self.incoming.get_mut(&conn) else {
            return false;
        };
        i.sent = (i.sent + n).min(i.out.len());
        true
    }

    /// Returns false when `conn` isn't an incoming connection still naming its torrent.
    pub(super) fn incoming_received(&mut self, conn: ConnId, n: usize, now: Time) -> bool {
        let Some(i) = self.incoming.get_mut(&conn) else {
            return false;
        };
        let torrents: Vec<InfoHash> = self.torrents.keys().copied().collect();
        match i.filled(n, &torrents, &mut self.rng) {
            Ok(Sniffed::More) => {}
            Ok(Sniffed::Send(bytes)) => {
                i.out.extend_from_slice(&bytes);
                self.out.act(Action::Flush(conn));
            }
            Ok(Sniffed::Named {
                info_hash,
                cipher,
                first,
            }) => self.hand_over(conn, info_hash, cipher.map(|c| *c), first, now),
            Err(why) => {
                log::debug!("incoming connection from {} refused: {why}", i.addr);
                self.refuse(conn);
            }
        }
        true
    }

    fn hand_over(
        &mut self,
        conn: ConnId,
        info_hash: InfoHash,
        cipher: Option<Cipher>,
        first: Vec<u8>,
        now: Time,
    ) {
        let Some(i) = self.incoming.remove(&conn) else {
            return;
        };
        let unsent = i.out[i.sent..].to_vec();
        let memory = self.memory_share();
        let Some(t) = self.torrents.get_mut(&info_hash) else {
            log::debug!(
                "incoming connection from {} for a torrent we don't have",
                i.addr
            );
            return self.out.act(Action::Close(conn));
        };
        let encrypted = cipher.is_some() || !unsent.is_empty() || i.mse.is_some();
        let adopted = t.adopt(
            conn,
            i.addr,
            cipher,
            &unsent,
            &first,
            &mut ctx!(self, now, memory),
        );
        log::debug!(
            "{info_hash}: incoming connection from {}{}{}",
            i.addr,
            if encrypted { ", encrypted" } else { "" },
            if adopted { "" } else { ", no room" }
        );
        if !adopted {
            self.out.act(Action::Close(conn));
        }
    }

    fn refuse(&mut self, conn: ConnId) {
        self.incoming.remove(&conn);
        self.out.act(Action::Close(conn));
    }

    /// Closes incoming connections that took too long to name a torrent.
    pub(super) fn expire_incoming(&mut self, now: Time) {
        let late: Vec<ConnId> = self
            .incoming
            .iter()
            .filter(|(_, i)| now.since(i.since) > NAMING)
            .map(|(c, _)| *c)
            .collect();
        for conn in late {
            self.refuse(conn);
        }
    }
}
