mod http;
mod scrape;
mod udp;

pub(crate) use scrape::Scrapes;

use crate::action::{Action, Outbox};
use crate::rand::Rng;
use crate::{InfoHash, Time};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AnnounceEvent {
    None,
    Started,
    Stopped,
}

#[derive(Debug, Clone)]
pub(crate) struct AnnounceRequest {
    pub info_hash: InfoHash,
    pub downloaded: u64,
    pub uploaded: u64,
    pub left: u64,
    pub event: AnnounceEvent,
    pub numwant: u32,
    pub port: u16,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct AnnounceReply {
    pub peers: Vec<SocketAddr>,
    pub interval: Option<u32>,
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
}

/// What a tracker says a swarm holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub seeders: u32,
    pub leechers: u32,
}

pub(crate) struct TrackerResult {
    pub torrent: InfoHash,
    pub url: String,
    pub reply: Result<AnnounceReply, String>,
}

pub(crate) struct ScrapeResult {
    pub id: u64,
    pub counts: Result<Vec<(InfoHash, Counts)>, String>,
}

/// Retries of a UDP request, each after twice the wait before.
const UDP_TRIES: u8 = 3;
const UDP_WAIT: Duration = Duration::from_millis(1500);
const CONNECTION_LIFE: Duration = Duration::from_secs(60);
/// A tracker that didn't resolve or answer is left alone this long.
const DOWN_FOR: Duration = Duration::from_secs(300);
/// Hashes in one scrape; a UDP scrape of more would not fit a packet.
pub(crate) const SCRAPE_HASHES: usize = 70;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Udp,
    Http,
}

enum Job {
    Announce(AnnounceRequest),
    Scrape { id: u64, hashes: Vec<InfoHash> },
}

struct Tracker {
    kind: Kind,
    host: String,
    port: u16,
    addr: Option<SocketAddr>,
    resolving: bool,
    down_until: Time,
    connection: Option<(u64, Time)>,
    connecting: bool,
    waiting: Vec<Job>,
}

enum TxKind {
    Connect,
    Job(Job),
}

struct Tx {
    url: String,
    kind: TxKind,
    to: SocketAddr,
    data: Vec<u8>,
    due: Time,
    tries: u8,
}

/// Every tracker any torrent uses, sharing UDP connection ids across torrents.
pub(crate) struct Trackers {
    trackers: HashMap<String, Tracker>,
    resolves: HashMap<u64, String>,
    gets: HashMap<u64, (String, Job)>,
    txs: HashMap<u32, Tx>,
    addrs: HashSet<SocketAddr>,
    key: u32,
    results: Vec<TrackerResult>,
    scrapes: Vec<ScrapeResult>,
}

impl Trackers {
    pub fn new(key: u32) -> Trackers {
        Trackers {
            trackers: HashMap::new(),
            resolves: HashMap::new(),
            gets: HashMap::new(),
            txs: HashMap::new(),
            addrs: HashSet::new(),
            key,
            results: Vec::new(),
            scrapes: Vec::new(),
        }
    }

    pub fn take_results(&mut self) -> Vec<TrackerResult> {
        std::mem::take(&mut self.results)
    }

    pub fn take_scrapes(&mut self) -> Vec<ScrapeResult> {
        std::mem::take(&mut self.scrapes)
    }

    pub fn is_tracker(&self, from: &SocketAddr) -> bool {
        self.addrs.contains(from)
    }

    pub fn announce(
        &mut self,
        url: &str,
        req: AnnounceRequest,
        peer_id: &[u8; 20],
        rng: &mut Rng,
        now: Time,
        out: &mut Outbox,
    ) {
        self.submit(url, Job::Announce(req), peer_id, rng, now, out);
    }

    /// Asks for the counts of up to `SCRAPE_HASHES` torrents; one `ScrapeResult` with `id` follows.
    pub fn scrape(
        &mut self,
        url: &str,
        id: u64,
        hashes: Vec<InfoHash>,
        rng: &mut Rng,
        now: Time,
        out: &mut Outbox,
    ) {
        self.submit(url, Job::Scrape { id, hashes }, &[0; 20], rng, now, out);
    }

    fn submit(
        &mut self,
        url: &str,
        job: Job,
        peer_id: &[u8; 20],
        rng: &mut Rng,
        now: Time,
        out: &mut Outbox,
    ) {
        if !self.trackers.contains_key(url) {
            match parse(url) {
                Some(t) => {
                    self.trackers.insert(url.to_string(), t);
                }
                None => {
                    self.fail(url, job, "unsupported tracker");
                    return;
                }
            }
        }
        let t = self.trackers.get_mut(url).unwrap();
        match t.kind {
            Kind::Http => {
                let target = match &job {
                    Job::Announce(req) => Some(http::announce_url(url, req, peer_id, self.key)),
                    Job::Scrape { hashes, .. } => http::scrape_url(url, hashes),
                };
                let Some(target) = target else {
                    self.fail(url, job, "tracker has no scrape address");
                    return;
                };
                let id = out.id();
                self.gets.insert(id, (url.to_string(), job));
                out.act(Action::Get {
                    id,
                    url: target,
                    range: None,
                });
            }
            Kind::Udp => {
                if now < t.down_until {
                    self.fail(url, job, "tracker is down");
                    return;
                }
                if t.addr.is_none() {
                    t.waiting.push(job);
                    if !t.resolving {
                        t.resolving = true;
                        let id = out.id();
                        self.resolves.insert(id, url.to_string());
                        out.act(Action::Resolve {
                            id,
                            host: t.host.clone(),
                            port: t.port,
                        });
                    }
                    return;
                }
                match t.connection {
                    Some((connection, until)) if until > now => {
                        let tid = rng.next_u32();
                        let data = match &job {
                            Job::Announce(req) => {
                                udp::announce(connection, tid, req, peer_id, self.key)
                            }
                            Job::Scrape { hashes, .. } => udp::scrape(connection, tid, hashes),
                        };
                        let to = t.addr.unwrap();
                        self.send(
                            tid,
                            Tx {
                                url: url.to_string(),
                                kind: TxKind::Job(job),
                                to,
                                data,
                                due: now,
                                tries: 0,
                            },
                            now,
                            out,
                        );
                    }
                    _ => {
                        t.waiting.push(job);
                        self.connect(url, rng, now, out);
                    }
                }
            }
        }
    }

    fn connect(&mut self, url: &str, rng: &mut Rng, now: Time, out: &mut Outbox) {
        let Some(t) = self.trackers.get_mut(url) else {
            return;
        };
        let Some(to) = t.addr else { return };
        if t.connecting {
            return;
        }
        t.connecting = true;
        let tid = rng.next_u32();
        self.send(
            tid,
            Tx {
                url: url.to_string(),
                kind: TxKind::Connect,
                to,
                data: udp::connect(tid),
                due: now,
                tries: 0,
            },
            now,
            out,
        );
    }

    fn send(&mut self, tid: u32, mut tx: Tx, now: Time, out: &mut Outbox) {
        tx.due = now + UDP_WAIT * (1 << tx.tries);
        out.act(Action::Send {
            to: tx.to,
            data: tx.data.clone(),
        });
        self.txs.insert(tid, tx);
    }

    pub fn resolved(
        &mut self,
        id: u64,
        addrs: &[SocketAddr],
        rng: &mut Rng,
        now: Time,
        out: &mut Outbox,
    ) -> bool {
        let Some(url) = self.resolves.remove(&id) else {
            return false;
        };
        let Some(t) = self.trackers.get_mut(&url) else {
            return true;
        };
        t.resolving = false;
        match addrs.iter().find(|a| a.is_ipv4()) {
            Some(addr) => {
                t.addr = Some(*addr);
                self.addrs.insert(*addr);
                self.connect(&url, rng, now, out);
            }
            None => {
                t.down_until = now + DOWN_FOR;
                self.fail_waiting(&url, "tracker host did not resolve");
            }
        }
        true
    }

    /// Returns whether the datagram was a tracker's.
    pub fn datagram(
        &mut self,
        from: SocketAddr,
        data: &[u8],
        peer_id: &[u8; 20],
        rng: &mut Rng,
        now: Time,
        out: &mut Outbox,
    ) -> bool {
        let Some(response) = udp::parse(data) else {
            return false;
        };
        let Some(tx) = self.txs.get(&response.tid()) else {
            return false;
        };
        if tx.to != from {
            return false;
        }
        let tx = self.txs.remove(&response.tid()).unwrap();
        match (response, tx.kind) {
            (udp::Response::Connect { connection, .. }, TxKind::Connect) => {
                let Some(t) = self.trackers.get_mut(&tx.url) else {
                    return true;
                };
                t.connecting = false;
                t.connection = Some((connection, now + CONNECTION_LIFE));
                for job in std::mem::take(&mut t.waiting) {
                    self.submit(&tx.url, job, peer_id, rng, now, out);
                }
            }
            (udp::Response::Error { message, .. }, TxKind::Connect) => {
                self.fail_waiting(&tx.url, &message)
            }
            (udp::Response::Announce { reply, .. }, TxKind::Job(Job::Announce(req))) => {
                self.results.push(TrackerResult {
                    torrent: req.info_hash,
                    url: tx.url,
                    reply: Ok(reply),
                });
            }
            (udp::Response::Scrape { counts, .. }, TxKind::Job(Job::Scrape { id, hashes })) => {
                self.scrapes.push(ScrapeResult {
                    id,
                    counts: Ok(hashes.into_iter().zip(counts).collect()),
                });
            }
            (udp::Response::Error { message, .. }, TxKind::Job(job)) => {
                self.fail(&tx.url, job, &message)
            }
            _ => {}
        }
        true
    }

    pub fn fetched(&mut self, id: u64, result: Result<Vec<u8>, String>) -> bool {
        let Some((url, job)) = self.gets.remove(&id) else {
            return false;
        };
        match job {
            Job::Announce(req) => self.results.push(TrackerResult {
                torrent: req.info_hash,
                url,
                reply: result.and_then(|body| http::parse_announce(&body)),
            }),
            Job::Scrape { id, .. } => self.scrapes.push(ScrapeResult {
                id,
                counts: result.and_then(|body| http::parse_scrape(&body)),
            }),
        }
        true
    }

    pub fn tick(&mut self, now: Time, out: &mut Outbox) {
        let due: Vec<u32> = self
            .txs
            .iter()
            .filter(|(_, tx)| tx.due <= now)
            .map(|(tid, _)| *tid)
            .collect();
        for tid in due {
            let mut tx = self.txs.remove(&tid).unwrap();
            tx.tries += 1;
            if tx.tries < UDP_TRIES {
                self.send(tid, tx, now, out);
                continue;
            }
            match tx.kind {
                TxKind::Connect => {
                    if let Some(t) = self.trackers.get_mut(&tx.url) {
                        t.down_until = now + DOWN_FOR;
                    }
                    self.fail_waiting(&tx.url, "tracker did not answer")
                }
                TxKind::Job(job) => {
                    if let Some(t) = self.trackers.get_mut(&tx.url) {
                        t.connection = None;
                    }
                    self.fail(&tx.url, job, "tracker did not answer");
                }
            }
        }
    }

    /// When the next retransmission is due.
    pub fn deadline(&self) -> Option<Time> {
        self.txs.values().map(|tx| tx.due).min()
    }

    fn fail_waiting(&mut self, url: &str, why: &str) {
        let Some(t) = self.trackers.get_mut(url) else {
            return;
        };
        t.connecting = false;
        for job in std::mem::take(&mut t.waiting) {
            self.fail(url, job, why);
        }
    }

    fn fail(&mut self, url: &str, job: Job, why: &str) {
        match job {
            Job::Announce(req) => self.results.push(TrackerResult {
                torrent: req.info_hash,
                url: url.to_string(),
                reply: Err(why.to_string()),
            }),
            Job::Scrape { id, .. } => self.scrapes.push(ScrapeResult {
                id,
                counts: Err(why.to_string()),
            }),
        }
    }
}

/// `scheme://host[:port]/...` into a tracker; only UDP, HTTP and HTTPS.
fn parse(url: &str) -> Option<Tracker> {
    let (scheme, rest) = url.split_once("://")?;
    let kind = match scheme.to_ascii_lowercase().as_str() {
        "udp" => Kind::Udp,
        "http" | "https" => Kind::Http,
        _ => return None,
    };
    let authority = rest.split(['/', '?']).next()?;
    let authority = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let (host, after) = rest.split_once(']')?;
        (host, after.strip_prefix(':').and_then(|p| p.parse().ok()))
    } else {
        match authority.rsplit_once(':') {
            Some((host, port)) => (host, port.parse().ok()),
            None => (authority, None),
        }
    };
    let port = match (kind, port) {
        (_, Some(port)) => port,
        (Kind::Http, None) if scheme.eq_ignore_ascii_case("https") => 443,
        (Kind::Http, None) => 80,
        (Kind::Udp, None) => return None,
    };
    if host.is_empty() || port == 0 {
        return None;
    }
    Some(Tracker {
        kind,
        host: host.to_string(),
        port,
        addr: None,
        resolving: false,
        down_until: Time::ZERO,
        connection: None,
        connecting: false,
        waiting: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> AnnounceRequest {
        AnnounceRequest {
            info_hash: InfoHash::new([9; 20]),
            downloaded: 0,
            uploaded: 0,
            left: 100,
            event: AnnounceEvent::Started,
            numwant: 200,
            port: 0,
        }
    }

    #[test]
    fn parses_tracker_urls() {
        let t = parse("udp://tracker.example:1337/announce").unwrap();
        assert_eq!(
            (t.kind, t.host.as_str(), t.port),
            (Kind::Udp, "tracker.example", 1337)
        );
        assert_eq!(parse("https://x.example/announce?k=1").unwrap().port, 443);
        assert_eq!(parse("http://[::1]:8080/a").unwrap().host, "::1");
        assert!(parse("udp://no-port.example/announce").is_none());
        assert!(parse("wss://x.example").is_none());
        assert!(parse("http://retracker.local/announce").is_some());
    }

    #[test]
    fn udp_resolve_connect_announce() {
        let mut t = Trackers::new(1);
        let mut out = Outbox::default();
        let mut rng = Rng::new(1);
        let url = "udp://t.example:80/announce";
        let peer_id = [3; 20];
        let now = Time::ZERO;
        t.announce(url, request(), &peer_id, &mut rng, now, &mut out);
        let Some(Action::Resolve { id, .. }) = out.actions.pop_front() else {
            panic!("should resolve")
        };
        let addr: SocketAddr = "10.0.0.1:80".parse().unwrap();
        assert!(t.resolved(id, &[addr], &mut rng, now, &mut out));
        let Some(Action::Send { data, .. }) = out.actions.pop_front() else {
            panic!("should connect")
        };
        let tid = &data[12..16];
        let mut answer = vec![0, 0, 0, 0];
        answer.extend_from_slice(tid);
        answer.extend_from_slice(&99u64.to_be_bytes());
        assert!(t.datagram(addr, &answer, &peer_id, &mut rng, now, &mut out));
        let Some(Action::Send { data, .. }) = out.actions.pop_front() else {
            panic!("should announce")
        };
        assert_eq!(&data[..8], &99u64.to_be_bytes());

        let mut reply = vec![0, 0, 0, 1];
        reply.extend_from_slice(&data[12..16]);
        reply.extend_from_slice(&[0, 0, 0, 60, 0, 0, 0, 1, 0, 0, 0, 2, 10, 0, 0, 9, 0, 80]);
        assert!(t.datagram(addr, &reply, &peer_id, &mut rng, now, &mut out));
        let results = t.take_results();
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].reply.as_ref().unwrap().peers,
            vec!["10.0.0.9:80".parse().unwrap()]
        );
    }

    #[test]
    fn retries_then_gives_up() {
        let mut t = Trackers::new(1);
        let mut out = Outbox::default();
        let mut rng = Rng::new(1);
        let url = "udp://t.example:80/announce";
        t.announce(url, request(), &[0; 20], &mut rng, Time::ZERO, &mut out);
        let Some(Action::Resolve { id, .. }) = out.actions.pop_front() else {
            panic!()
        };
        t.resolved(
            id,
            &["10.0.0.1:80".parse().unwrap()],
            &mut rng,
            Time::ZERO,
            &mut out,
        );
        out.actions.clear();
        for _ in 0..UDP_TRIES {
            let due = t.deadline().unwrap();
            t.tick(due, &mut out);
        }
        assert_eq!(out.actions.len(), (UDP_TRIES - 1) as usize);
        let results = t.take_results();
        assert_eq!(
            results[0].reply.as_ref().unwrap_err(),
            "tracker did not answer"
        );
        assert!(t.deadline().is_none());
    }
}
