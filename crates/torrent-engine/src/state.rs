use std::collections::HashMap;
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use torrent::{InfoHash, Totals};

/// Failures are forgotten after this long, since swarms change.
const FAILURE_LIFE: Duration = Duration::from_secs(6 * 3600);
const PLAYED_LIFE: Duration = Duration::from_secs(7 * 24 * 3600);
/// Metainfo and peers unused for this long go, unless the torrent still has pieces on disk.
const UNUSED_LIFE: Duration = Duration::from_secs(30 * 24 * 3600);
pub(crate) const PEERS_KEPT: usize = 50;

/// How a torrent last went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Played, with the swarm sending this many bytes a second at the end.
    Played {
        rate: u64,
    },
    /// Played, but running short of data when it closed.
    Struggled {
        rate: u64,
    },
    NoPeers,
    NoMetadata,
    /// The peers found didn't hold what the file needs.
    Unavailable,
    BadData,
}

impl Outcome {
    /// Its name in hosts' JSON.
    pub fn name(self) -> &'static str {
        match self {
            Outcome::Played { .. } => "played",
            Outcome::Struggled { .. } => "struggled",
            Outcome::NoPeers => "noPeers",
            Outcome::NoMetadata => "noMetadata",
            Outcome::Unavailable => "unavailable",
            Outcome::BadData => "badData",
        }
    }

    fn code(self) -> (&'static str, u64) {
        match self {
            Outcome::Played { rate } => ("played", rate),
            Outcome::Struggled { rate } => ("struggled", rate),
            Outcome::NoPeers => ("no-peers", 0),
            Outcome::NoMetadata => ("no-metadata", 0),
            Outcome::Unavailable => ("unavailable", 0),
            Outcome::BadData => ("bad-data", 0),
        }
    }

    fn parse(code: &str, rate: u64) -> Option<Outcome> {
        Some(match code {
            "played" => Outcome::Played { rate },
            "struggled" => Outcome::Struggled { rate },
            "no-peers" => Outcome::NoPeers,
            "no-metadata" => Outcome::NoMetadata,
            "unavailable" => Outcome::Unavailable,
            "bad-data" => Outcome::BadData,
            _ => return None,
        })
    }

    fn life(self) -> Duration {
        match self {
            Outcome::Played { .. } | Outcome::Struggled { .. } => PLAYED_LIFE,
            _ => FAILURE_LIFE,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct LastOutcome {
    pub outcome: Outcome,
    pub at: SystemTime,
}

/// What the engine keeps between runs: each torrent's metainfo, the peers that
/// sent it good data, and how it last went.
pub(crate) struct State {
    dir: PathBuf,
    outcomes: Mutex<HashMap<InfoHash, LastOutcome>>,
}

impl State {
    pub fn open(dir: PathBuf) -> io::Result<State> {
        fs::create_dir_all(dir.join("metainfo"))?;
        fs::create_dir_all(dir.join("peers"))?;
        fs::create_dir_all(dir.join("kept"))?;
        let outcomes = fs::read_to_string(dir.join("outcomes"))
            .map(|text| text.lines().filter_map(parse_outcome).collect())
            .unwrap_or_default();
        Ok(State {
            dir,
            outcomes: Mutex::new(outcomes),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn metainfo_path(&self, hash: InfoHash) -> PathBuf {
        self.dir.join("metainfo").join(format!("{hash}.torrent"))
    }

    /// Its metainfo, marked as used so the sweep leaves it.
    pub fn metainfo(&self, hash: InfoHash) -> Option<Vec<u8>> {
        let path = self.metainfo_path(hash);
        let bytes = fs::read(&path).ok()?;
        if let Ok(file) = fs::File::options().write(true).open(&path) {
            let _ = file.set_modified(SystemTime::now());
        }
        Some(bytes)
    }

    pub fn forget(&self, hash: InfoHash) {
        let _ = fs::remove_file(self.metainfo_path(hash));
        let _ = fs::remove_file(self.peers_path(hash));
    }

    /// Forgets torrents unused for a while whose pieces `on_disk` no longer finds.
    pub fn sweep(&self, on_disk: impl Fn(InfoHash) -> bool) {
        let now = SystemTime::now();
        for entry in fs::read_dir(self.dir.join("metainfo")).into_iter().flatten().flatten() {
            let name = entry.file_name();
            let Some(hash) = name
                .to_str()
                .and_then(|n| n.strip_suffix(".torrent"))
                .and_then(|n| n.parse::<InfoHash>().ok())
            else {
                continue;
            };
            let used = entry.metadata().and_then(|m| m.modified()).unwrap_or(now);
            if now.duration_since(used).unwrap_or_default() > UNUSED_LIFE && !on_disk(hash) {
                self.forget(hash);
            }
        }
    }

    pub fn peers_path(&self, hash: InfoHash) -> PathBuf {
        self.dir.join("peers").join(hash.to_string())
    }

    pub fn peers(&self, hash: InfoHash) -> Vec<SocketAddr> {
        fs::read_to_string(self.peers_path(hash))
            .map(|text| text.lines().filter_map(|l| l.parse().ok()).collect())
            .unwrap_or_default()
    }

    fn totals_path(&self, hash: InfoHash) -> PathBuf {
        self.dir.join("kept").join(format!("{hash}.totals"))
    }

    /// A kept torrent's totals from earlier runs.
    pub fn totals(&self, hash: InfoHash) -> Totals {
        let text = fs::read_to_string(self.totals_path(hash)).unwrap_or_default();
        let mut n = text
            .split_whitespace()
            .map(|v| v.parse::<u64>().unwrap_or(0));
        let mut next = || n.next().unwrap_or(0);
        Totals {
            downloaded: next(),
            uploaded: next(),
            seeding: Duration::from_secs(next()),
        }
    }

    pub fn forget_totals(&self, hash: InfoHash) {
        let _ = fs::remove_file(self.totals_path(hash));
    }

    pub fn totals_file(&self, hash: InfoHash, t: Totals) -> (PathBuf, Vec<u8>) {
        let text = format!("{} {} {}\n", t.downloaded, t.uploaded, t.seeding.as_secs());
        (self.totals_path(hash), text.into_bytes())
    }

    /// DHT nodes that answered last run.
    pub fn dht_nodes(&self) -> Vec<([u8; 20], SocketAddr)> {
        let text = fs::read_to_string(self.dir.join("dht")).unwrap_or_default();
        text.lines()
            .filter_map(|line| {
                let (id, addr) = line.split_once(' ')?;
                let id: InfoHash = id.parse().ok()?;
                Some((*id.as_bytes(), addr.parse().ok()?))
            })
            .collect()
    }

    /// The DHT nodes file to write.
    pub fn dht_file(&self, nodes: &[([u8; 20], SocketAddr)]) -> (PathBuf, Vec<u8>) {
        let text: String = nodes
            .iter()
            .map(|(id, addr)| format!("{} {addr}\n", InfoHash::new(*id)))
            .collect();
        (self.dir.join("dht"), text.into_bytes())
    }

    pub fn last(&self, hash: InfoHash) -> Option<LastOutcome> {
        let last = *self.outcomes.lock().unwrap().get(&hash)?;
        let age = SystemTime::now()
            .duration_since(last.at)
            .unwrap_or_default();
        (age < last.outcome.life()).then_some(last)
    }

    /// Notes how a torrent went; returns the outcomes file to write.
    pub fn record(&self, hash: InfoHash, outcome: Outcome) -> (PathBuf, Vec<u8>) {
        let mut outcomes = self.outcomes.lock().unwrap();
        let now = SystemTime::now();
        outcomes.insert(hash, LastOutcome { outcome, at: now });
        outcomes.retain(|_, o| now.duration_since(o.at).unwrap_or_default() < o.outcome.life());
        let mut text = String::new();
        for (hash, o) in outcomes.iter() {
            let (code, rate) = o.outcome.code();
            let at =
                o.at.duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
            text.push_str(&format!("{hash} {at} {code} {rate}\n"));
        }
        (self.dir.join("outcomes"), text.into_bytes())
    }
}

fn parse_outcome(line: &str) -> Option<(InfoHash, LastOutcome)> {
    let mut parts = line.split(' ');
    let hash = parts.next()?.parse().ok()?;
    let at = UNIX_EPOCH + Duration::from_secs(parts.next()?.parse().ok()?);
    let code = parts.next()?;
    let rate = parts.next()?.parse().ok()?;
    let outcome = Outcome::parse(code, rate)?;
    Some((hash, LastOutcome { outcome, at }))
}

/// Writes a file whole: a reader sees the old one or the new one, never part of either.
/// Each write has its own temporary file, as two can write the same file at once.
pub(crate) fn write_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let tmp = path.with_file_name(format!("{name}.{n}.tmp"));
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path).inspect_err(|_| {
        let _ = fs::remove_file(&tmp);
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcomes_survive_a_restart() {
        let dir = std::env::temp_dir().join(format!("torrent-state-{}", std::process::id()));
        let hash = InfoHash::new([7; 20]);
        let state = State::open(dir.clone()).unwrap();
        let (path, bytes) = state.record(hash, Outcome::Played { rate: 1234 });
        write_file(&path, &bytes).unwrap();
        let again = State::open(dir.clone()).unwrap();
        assert_eq!(
            again.last(hash).map(|l| l.outcome),
            Some(Outcome::Played { rate: 1234 })
        );
        fs::remove_dir_all(dir).unwrap();
    }
}
