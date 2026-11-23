mod krpc;

use crate::action::{Action, Outbox};
use crate::{InfoHash, Time};
use krpc::{Ask, NodeId, Query as Asked, Reply, distance};
use sha1::{Digest, Sha1};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

const PARALLEL: usize = 16;
const QUERY_TIMEOUT: Duration = Duration::from_millis(1500);
const LOOKUP_LIMIT: Duration = Duration::from_secs(30);
const MAX_QUERIES: usize = 400;
/// A lookup stops widening once this many of the closest nodes have answered.
const CLOSEST: usize = 8;
const KEPT_NODES: usize = 400;
const UNKNOWN: NodeId = [0xff; 20];
/// Queries answered a second, so the node can't be used to flood others.
const MAX_ANSWERS: u32 = 200;
const SECRET_EVERY: Duration = Duration::from_secs(300);
const PEER_LIFE: Duration = Duration::from_secs(1800);
const PEERS_PER_TORRENT: usize = 100;
const TORRENTS_STORED: usize = 2000;
/// Peers handed out in one answer; more would not fit a datagram.
const VALUES: usize = 50;

struct Lookup {
    target: InfoHash,
    candidates: BTreeSet<(NodeId, SocketAddr)>,
    queried: HashSet<SocketAddr>,
    answered: BTreeSet<NodeId>,
    in_flight: usize,
    started: Time,
    /// The port to announce once the lookup ends, and the tokens nodes gave for it.
    announce: Option<u16>,
    tokens: Vec<(NodeId, SocketAddr, Vec<u8>)>,
}

struct Query {
    lookup: u64,
    due: Time,
}

/// A DHT node: it looks up peers, and unless read-only answers other nodes and keeps
/// the peers announced to it.
pub(crate) struct Dht {
    id: NodeId,
    nodes: VecDeque<(NodeId, SocketAddr)>,
    known: HashSet<SocketAddr>,
    bootstrap: Vec<String>,
    resolving: HashSet<u64>,
    lookups: HashMap<u64, Lookup>,
    queries: HashMap<u16, Query>,
    tid: u16,
    found: Vec<(InfoHash, Vec<SocketAddr>)>,
    /// The bootstrap hosts have been asked for this run.
    booted: bool,
    /// Some node answered this run.
    answered: bool,
    read_only: bool,
    /// Tokens are made from the current secret and the one before.
    secrets: [u64; 2],
    secret_at: Time,
    stored: HashMap<InfoHash, Vec<(SocketAddr, Time)>>,
    answers: u32,
    answers_at: Time,
}

impl Dht {
    pub fn new(id: NodeId, bootstrap: Vec<String>, read_only: bool, secret: u64) -> Dht {
        Dht {
            id,
            nodes: VecDeque::new(),
            known: HashSet::new(),
            bootstrap,
            resolving: HashSet::new(),
            lookups: HashMap::new(),
            queries: HashMap::new(),
            tid: 0,
            found: Vec::new(),
            booted: false,
            answered: false,
            read_only,
            secrets: [secret, secret],
            secret_at: Time::ZERO,
            stored: HashMap::new(),
            answers: 0,
            answers_at: Time::ZERO,
        }
    }

    pub fn take_found(&mut self) -> Vec<(InfoHash, Vec<SocketAddr>)> {
        std::mem::take(&mut self.found)
    }

    /// Asks for the bootstrap hosts once per run until some node has answered, even
    /// with nodes from an earlier run, which may all have gone since.
    fn boot(&mut self, out: &mut Outbox) {
        if self.booted || self.answered {
            return;
        }
        self.booted = true;
        for host in &self.bootstrap {
            let Some((name, port)) = host.rsplit_once(':') else {
                continue;
            };
            let Ok(port) = port.parse() else { continue };
            let id = out.id();
            self.resolving.insert(id);
            out.act(Action::Resolve {
                id,
                host: name.to_string(),
                port,
            });
        }
    }

    pub fn resolved(&mut self, id: u64, addrs: &[SocketAddr], now: Time, out: &mut Outbox) -> bool {
        if !self.resolving.remove(&id) {
            return false;
        }
        for addr in addrs.iter().filter(|a| a.is_ipv4()) {
            self.add_node(UNKNOWN, *addr);
            for lookup in self.lookups.values_mut() {
                lookup.candidates.insert((UNKNOWN, *addr));
            }
        }
        self.pump_all(now, out);
        true
    }

    /// A node heard of elsewhere, such as from a peer's PORT message.
    pub fn add_node(&mut self, id: NodeId, addr: SocketAddr) {
        if !self.known.insert(addr) {
            return;
        }
        self.nodes.push_back((id, addr));
        if self.nodes.len() > KEPT_NODES
            && let Some((_, old)) = self.nodes.pop_front()
        {
            self.known.remove(&old);
        }
    }

    /// Looks the torrent up; with a port, announces it to the closest nodes at the end.
    pub fn lookup(
        &mut self,
        target: InfoHash,
        announce: Option<u16>,
        now: Time,
        out: &mut Outbox,
    ) -> u64 {
        let id = out.id();
        let candidates = self
            .nodes
            .iter()
            .map(|(node, addr)| {
                (
                    if *node == UNKNOWN {
                        UNKNOWN
                    } else {
                        distance(node, target.as_bytes())
                    },
                    *addr,
                )
            })
            .collect();
        self.lookups.insert(
            id,
            Lookup {
                target,
                candidates,
                queried: HashSet::new(),
                answered: BTreeSet::new(),
                in_flight: 0,
                started: now,
                announce: announce.filter(|_| !self.read_only),
                tokens: Vec::new(),
            },
        );
        self.boot(out);
        self.pump(id, now, out);
        id
    }

    pub fn is_running(&self, lookup: u64) -> bool {
        self.lookups.contains_key(&lookup)
    }

    pub fn cancel(&mut self, lookup: u64) {
        self.lookups.remove(&lookup);
    }

    fn pump_all(&mut self, now: Time, out: &mut Outbox) {
        let ids: Vec<u64> = self.lookups.keys().copied().collect();
        for id in ids {
            self.pump(id, now, out);
        }
    }

    fn pump(&mut self, id: u64, now: Time, out: &mut Outbox) {
        let Some(l) = self.lookups.get_mut(&id) else {
            return;
        };
        while l.in_flight < PARALLEL && l.queried.len() < MAX_QUERIES {
            let Some(&(dist, addr)) = l.candidates.iter().next() else {
                break;
            };
            l.candidates.remove(&(dist, addr));
            if l.answered.len() >= CLOSEST
                && l.answered
                    .iter()
                    .nth(CLOSEST - 1)
                    .is_some_and(|far| dist > *far)
            {
                l.candidates.clear();
                break;
            }
            if !l.queried.insert(addr) {
                continue;
            }
            self.tid = self.tid.wrapping_add(1);
            let tid = self.tid;
            out.act(Action::Send {
                to: addr,
                data: krpc::get_peers(tid, &self.id, &l.target, self.read_only),
            });
            self.queries.insert(
                tid,
                Query {
                    lookup: id,
                    due: now + QUERY_TIMEOUT,
                },
            );
            l.in_flight += 1;
        }
        if l.in_flight == 0
            && (l.candidates.is_empty() || l.queried.len() >= MAX_QUERIES)
            && self.resolving.is_empty()
        {
            self.finish(id, out);
        }
    }

    /// Ends a lookup, announcing us to the closest nodes that gave a token.
    fn finish(&mut self, id: u64, out: &mut Outbox) {
        let Some(mut l) = self.lookups.remove(&id) else {
            return;
        };
        let Some(port) = l.announce else {
            return;
        };
        l.tokens.sort_by_key(|t| t.0);
        for (_, addr, token) in l.tokens.iter().take(CLOSEST) {
            self.tid = self.tid.wrapping_add(1);
            out.act(Action::Send {
                to: *addr,
                data: krpc::announce_peer(self.tid, &self.id, &l.target, port, token),
            });
        }
    }

    /// Returns whether it was a DHT message.
    pub fn datagram(&mut self, from: SocketAddr, data: &[u8], now: Time, out: &mut Outbox) -> bool {
        if data.first() != Some(&b'd') {
            return false;
        }
        if let Some(query) = krpc::parse_query(data) {
            self.answer(from, query, now, out);
            return true;
        }
        let Some(response) = krpc::parse(data) else {
            return true;
        };
        let Some(query) = self.queries.remove(&response.tid) else {
            return true;
        };
        let lookup = query.lookup;
        if let Some(node) = response.id.filter(|_| !response.error) {
            self.answered = true;
            self.add_node(node, from);
        }
        if let Some(l) = self.lookups.get_mut(&lookup) {
            l.in_flight -= 1;
            if !response.error {
                if let Some(node) = response.id {
                    let d = distance(&node, l.target.as_bytes());
                    l.answered.insert(d);
                    if let Some(token) = response.token.filter(|_| l.announce.is_some()) {
                        l.tokens.push((d, from, token));
                    }
                }
                for (node, addr) in &response.nodes {
                    if !l.queried.contains(addr) {
                        l.candidates
                            .insert((distance(node, l.target.as_bytes()), *addr));
                    }
                }
                if !response.values.is_empty() {
                    self.found.push((l.target, response.values));
                }
            }
        }
        self.pump(lookup, now, out);
        true
    }

    pub fn tick(&mut self, now: Time, out: &mut Outbox) {
        let late: Vec<u16> = self
            .queries
            .iter()
            .filter(|(_, q)| q.due <= now)
            .map(|(tid, _)| *tid)
            .collect();
        for tid in late {
            if let Some(q) = self.queries.remove(&tid)
                && let Some(l) = self.lookups.get_mut(&q.lookup)
            {
                l.in_flight -= 1;
            }
        }
        let expired: Vec<u64> = self
            .lookups
            .iter()
            .filter(|(_, l)| now.since(l.started) >= LOOKUP_LIMIT)
            .map(|(id, _)| *id)
            .collect();
        for id in expired {
            self.finish(id, out);
        }
        self.pump_all(now, out);
        if now.since(self.secret_at) >= SECRET_EVERY {
            self.secret_at = now;
            let next = Sha1::digest(self.secrets[0].to_le_bytes());
            self.secrets = [
                u64::from_le_bytes(next[..8].try_into().unwrap()),
                self.secrets[0],
            ];
            self.stored.retain(|_, peers| {
                peers.retain(|(_, at)| now.since(*at) < PEER_LIFE);
                !peers.is_empty()
            });
        }
    }

    fn token(&self, ip: IpAddr, secret: u64) -> Vec<u8> {
        let mut h = Sha1::new();
        match ip {
            IpAddr::V4(ip) => h.update(ip.octets()),
            IpAddr::V6(ip) => h.update(ip.octets()),
        }
        h.update(secret.to_le_bytes());
        h.finalize()[..8].to_vec()
    }

    fn closest(&self, target: &NodeId) -> Vec<(NodeId, SocketAddr)> {
        let mut known: Vec<(NodeId, (NodeId, SocketAddr))> = self
            .nodes
            .iter()
            .filter(|(id, _)| *id != UNKNOWN)
            .map(|n| (distance(&n.0, target), *n))
            .collect();
        known.sort_unstable_by_key(|k| k.0);
        known.into_iter().take(CLOSEST).map(|(_, n)| n).collect()
    }

    fn answer(&mut self, from: SocketAddr, query: Asked, now: Time, out: &mut Outbox) {
        if self.read_only || !from.is_ipv4() {
            return;
        }
        if now.since(self.answers_at) >= Duration::from_secs(1) {
            self.answers_at = now;
            self.answers = 0;
        }
        if self.answers >= MAX_ANSWERS {
            return;
        }
        self.answers += 1;
        if !query.read_only {
            self.add_node(query.id, from);
        }
        let token = self.token(from.ip(), self.secrets[0]);
        let (mut nodes, mut values, mut give_token) = (Vec::new(), Vec::new(), false);
        match query.kind {
            Ask::Ping => {}
            Ask::FindNode(target) => nodes = self.closest(&target),
            Ask::GetPeers(target) => {
                give_token = true;
                let peers = self
                    .stored
                    .get(&target)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                values = peers.iter().rev().take(VALUES).map(|(a, _)| *a).collect();
                if values.is_empty() {
                    nodes = self.closest(target.as_bytes());
                }
            }
            Ask::AnnouncePeer {
                target,
                port,
                token: theirs,
            } => {
                let valid = self
                    .secrets
                    .iter()
                    .any(|s| self.token(from.ip(), *s) == theirs);
                if !valid {
                    return;
                }
                let addr = SocketAddr::new(from.ip(), port.unwrap_or(from.port()));
                if self.stored.len() < TORRENTS_STORED || self.stored.contains_key(&target) {
                    let peers = self.stored.entry(target).or_default();
                    peers.retain(|(a, _)| *a != addr);
                    peers.push((addr, now));
                    if peers.len() > PEERS_PER_TORRENT {
                        peers.remove(0);
                    }
                }
            }
        }
        let reply = Reply {
            tid: &query.tid,
            id: &self.id,
            nodes: &nodes,
            values: &values,
            token: give_token.then_some(token.as_slice()),
        };
        out.act(Action::Send {
            to: from,
            data: reply.write(),
        });
    }

    /// Nodes that answered, the most recent last: worth starting from next run.
    pub fn good_nodes(&self) -> Vec<(NodeId, SocketAddr)> {
        self.nodes
            .iter()
            .filter(|(id, _)| *id != UNKNOWN)
            .copied()
            .collect()
    }

    pub fn deadline(&self) -> Option<Time> {
        self.queries.values().map(|q| q.due).min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode;

    fn query(q: &str, args: impl FnOnce(&mut bencode::DictWriter<'_>)) -> Vec<u8> {
        let mut out = Vec::new();
        bencode::write_dict(&mut out, |d| {
            d.dict("a", |a| {
                a.bytes("id", &[9; 20]);
                args(a);
            })
            .bytes("q", q.as_bytes())
            .bytes("t", b"aa")
            .bytes("y", b"q");
        });
        out
    }

    fn answer(dht: &mut Dht, from: &str, data: &[u8]) -> Option<krpc::Response> {
        let mut out = Outbox::default();
        dht.datagram(from.parse().unwrap(), data, Time::ZERO, &mut out);
        match out.actions.pop_front()? {
            Action::Send { data, .. } => krpc::parse(&data),
            _ => None,
        }
    }

    #[test]
    fn keeps_announced_peers_for_those_with_a_token() {
        let mut dht = Dht::new([1; 20], Vec::new(), false, 42);
        let hash = InfoHash::new([3; 20]);
        let get = query("get_peers", |a| {
            a.bytes("info_hash", hash.as_bytes());
        });
        let token = answer(&mut dht, "10.0.0.5:6881", &get)
            .unwrap()
            .token
            .unwrap();
        let announce = |token: &[u8]| {
            query("announce_peer", |a| {
                a.bytes("info_hash", hash.as_bytes())
                    .int("port", 51413)
                    .bytes("token", token);
            })
        };
        assert!(answer(&mut dht, "10.0.0.5:6881", &announce(b"wrong")).is_none());
        assert!(answer(&mut dht, "10.0.0.5:6881", &announce(&token)).is_some());
        let found = answer(&mut dht, "10.0.0.6:6881", &get).unwrap();
        assert_eq!(found.values, vec!["10.0.0.5:51413".parse().unwrap()]);
    }
}
