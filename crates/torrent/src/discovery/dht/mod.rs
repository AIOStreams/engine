mod krpc;

use crate::action::{Action, Outbox};
use crate::{InfoHash, Time};
use krpc::{NodeId, distance};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::time::Duration;

const PARALLEL: usize = 16;
const QUERY_TIMEOUT: Duration = Duration::from_millis(1500);
const LOOKUP_LIMIT: Duration = Duration::from_secs(30);
const MAX_QUERIES: usize = 400;
/// A lookup stops widening once this many of the closest nodes have answered.
const CLOSEST: usize = 8;
const KEPT_NODES: usize = 400;
const UNKNOWN: NodeId = [0xff; 20];

struct Lookup {
    target: InfoHash,
    candidates: BTreeSet<(NodeId, SocketAddr)>,
    queried: HashSet<SocketAddr>,
    answered: BTreeSet<NodeId>,
    in_flight: usize,
    started: Time,
}

struct Query {
    lookup: u64,
    due: Time,
}

/// A read-only DHT node: it looks up peers and answers nothing.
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
}

impl Dht {
    pub fn new(id: NodeId, bootstrap: Vec<String>) -> Dht {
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

    pub fn lookup(&mut self, target: InfoHash, now: Time, out: &mut Outbox) -> u64 {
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
                data: krpc::get_peers(tid, &self.id, &l.target),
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
            self.lookups.remove(&id);
        }
    }

    /// Returns whether it was a DHT message.
    pub fn datagram(&mut self, from: SocketAddr, data: &[u8], now: Time, out: &mut Outbox) -> bool {
        if data.first() != Some(&b'd') {
            return false;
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
                    l.answered.insert(distance(&node, l.target.as_bytes()));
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
        self.lookups
            .retain(|_, l| now.since(l.started) < LOOKUP_LIMIT);
        self.pump_all(now, out);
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
