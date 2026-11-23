use crate::Time;
use crate::id::ConnId;
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Origin {
    Tracker,
    Dht,
    Pex,
    Hint,
    /// On the local network.
    Local,
}

const MAX_ATTEMPTS: u8 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Slot {
    Queued,
    InUse,
    Retry(Time),
    Gone,
    Banned,
}

struct Entry {
    slot: Slot,
    attempts: u8,
    seed: bool,
    /// It sent pieces that verified.
    good: bool,
    /// Try it with encryption: it closed on a plaintext handshake.
    encrypt: bool,
    /// Try it over uTP: TCP did not reach it.
    utp: bool,
    /// A peer that told us of it and can introduce us, once.
    relay: Option<ConnId>,
    introduced: bool,
}

/// An address to connect to, and how.
pub(crate) struct Dial {
    pub addr: SocketAddr,
    pub encrypt: bool,
    pub utp: bool,
}

/// Every address heard of for one torrent and which to try next.
#[derive(Default)]
pub(crate) struct PeerBook {
    entries: HashMap<SocketAddr, Entry>,
    queue: VecDeque<SocketAddr>,
    retries: Vec<SocketAddr>,
}

impl PeerBook {
    /// Returns whether the address is new. Seeds and hints are tried first.
    pub fn add(&mut self, addr: SocketAddr, origin: Origin, seed: bool) -> bool {
        if let Some(e) = self.entries.get_mut(&addr) {
            e.seed |= seed;
            return false;
        }
        self.entries.insert(
            addr,
            Entry {
                slot: Slot::Queued,
                attempts: 0,
                seed,
                good: false,
                encrypt: false,
                utp: false,
                relay: None,
                introduced: false,
            },
        );
        if seed || matches!(origin, Origin::Hint | Origin::Local) {
            self.queue.push_front(addr);
        } else {
            self.queue.push_back(addr);
        }
        true
    }

    /// The next address to connect to, now marked in use, and how.
    pub fn next(&mut self) -> Option<Dial> {
        while let Some(addr) = self.queue.pop_front() {
            if let Some(e) = self.entries.get_mut(&addr)
                && e.slot == Slot::Queued
            {
                e.slot = Slot::InUse;
                e.attempts += 1;
                return Some(Dial {
                    addr,
                    encrypt: e.encrypt,
                    utp: e.utp,
                });
            }
        }
        None
    }

    /// It closed on a plaintext handshake: tries it once more at once, encrypted.
    pub fn retry_encrypted(&mut self, addr: SocketAddr) {
        self.retry(addr, |e| &mut e.encrypt);
    }

    /// TCP did not reach it: tries it once more at once, over uTP.
    pub fn retry_utp(&mut self, addr: SocketAddr) {
        self.retry(addr, |e| &mut e.utp);
    }

    fn retry(&mut self, addr: SocketAddr, how: impl FnOnce(&mut Entry) -> &mut bool) {
        if let Some(e) = self.entries.get_mut(&addr)
            && e.slot == Slot::InUse
        {
            let flag = how(e);
            if *flag {
                return;
            }
            *flag = true;
            e.slot = Slot::Queued;
            e.attempts = e.attempts.saturating_sub(1);
            self.queue.push_front(addr);
        }
    }

    pub fn set_relay(&mut self, addr: SocketAddr, relay: ConnId) {
        if let Some(e) = self.entries.get_mut(&addr) {
            e.relay.get_or_insert(relay);
        }
    }

    /// The peer to ask for an introduction, the first time only.
    pub fn take_relay(&mut self, addr: SocketAddr) -> Option<ConnId> {
        let e = self.entries.get_mut(&addr)?;
        if std::mem::replace(&mut e.introduced, true) {
            return None;
        }
        e.relay
    }

    /// A relay introduced us: dial it over uTP at once.
    pub fn punch(&mut self, addr: SocketAddr) {
        self.add(addr, Origin::Hint, false);
        if let Some(e) = self.entries.get_mut(&addr)
            && e.slot != Slot::Banned
            && e.slot != Slot::InUse
        {
            e.utp = true;
            e.attempts = 0;
            e.slot = Slot::Queued;
            self.queue.push_front(addr);
        }
    }

    /// A connection to it ended. `reached` means it got as far as a handshake.
    pub fn ended(&mut self, addr: SocketAddr, reached: bool, now: Time) {
        let Some(e) = self.entries.get_mut(&addr) else {
            return;
        };
        if e.slot == Slot::Banned {
            return;
        }
        if reached {
            e.attempts = e.attempts.min(1);
        }
        e.slot = if e.attempts >= MAX_ATTEMPTS {
            Slot::Gone
        } else {
            let wait = if reached { 30 } else { 60 * e.attempts as u64 };
            self.retries.push(addr);
            Slot::Retry(now + Duration::from_secs(wait))
        };
    }

    pub fn mark_good(&mut self, addr: SocketAddr) {
        if let Some(e) = self.entries.get_mut(&addr) {
            e.good = true;
        }
    }

    pub fn good(&self) -> impl Iterator<Item = SocketAddr> + '_ {
        self.entries
            .iter()
            .filter(|(_, e)| e.good && e.slot != Slot::Banned)
            .map(|(addr, _)| *addr)
    }

    pub fn is_banned(&self, addr: SocketAddr) -> bool {
        self.entries
            .get(&addr)
            .is_some_and(|e| e.slot == Slot::Banned)
    }

    pub fn ban(&mut self, addr: SocketAddr) {
        if let Some(e) = self.entries.get_mut(&addr) {
            e.slot = Slot::Banned;
        }
    }

    /// Moves every address waiting to be retried back into the queue.
    pub fn wake_all(&mut self) {
        for addr in self.retries.drain(..) {
            if let Some(e) = self.entries.get_mut(&addr)
                && matches!(e.slot, Slot::Retry(_))
            {
                e.slot = Slot::Queued;
                self.queue.push_back(addr);
            }
        }
    }

    /// Moves addresses whose wait is over back into the queue.
    pub fn tick(&mut self, now: Time) {
        let entries = &mut self.entries;
        let queue = &mut self.queue;
        self.retries.retain(|addr| {
            let Some(e) = entries.get_mut(addr) else {
                return false;
            };
            match e.slot {
                Slot::Retry(at) if at <= now => {
                    e.slot = Slot::Queued;
                    queue.push_back(*addr);
                    false
                }
                Slot::Retry(_) => true,
                _ => false,
            }
        });
    }

    pub fn known(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(n: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, n], 6881))
    }

    #[test]
    fn orders_seeds_first_and_backs_off() {
        let mut book = PeerBook::default();
        assert!(book.add(addr(1), Origin::Tracker, false));
        assert!(book.add(addr(2), Origin::Pex, true));
        assert!(!book.add(addr(1), Origin::Dht, false));
        assert_eq!(book.next().map(|n| n.addr), Some(addr(2)));
        assert_eq!(book.next().map(|n| n.addr), Some(addr(1)));
        assert_eq!(book.next().map(|n| n.addr), None);

        let t0 = Time::from_millis(1000);
        book.ended(addr(1), false, t0);
        book.tick(t0 + Duration::from_secs(59));
        assert_eq!(book.next().map(|n| n.addr), None);
        book.tick(t0 + Duration::from_secs(61));
        assert_eq!(book.next().map(|n| n.addr), Some(addr(1)));

        book.ban(addr(2));
        book.ended(addr(2), true, t0);
        book.tick(t0 + Duration::from_secs(3600));
        assert_eq!(book.next().map(|n| n.addr), None);
    }

    #[test]
    fn gives_up_after_repeated_failures() {
        let mut book = PeerBook::default();
        book.add(addr(1), Origin::Tracker, false);
        let mut now = Time::ZERO;
        for _ in 0..MAX_ATTEMPTS {
            assert_eq!(book.next().map(|n| n.addr), Some(addr(1)));
            book.ended(addr(1), false, now);
            now += Duration::from_secs(3600);
            book.tick(now);
        }
        assert_eq!(book.next().map(|n| n.addr), None);
    }
}
