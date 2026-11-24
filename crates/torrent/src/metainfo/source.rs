use super::{InfoHash, Magnet, Metainfo};
use crate::Error;
use std::net::SocketAddr;
use std::sync::Arc;

/// What a torrent is added from: at least its info hash, ideally its metainfo too.
#[derive(Debug, Clone)]
pub struct Source {
    pub(crate) info_hash: InfoHash,
    pub(crate) metainfo: Option<Arc<Metainfo>>,
    pub(crate) trackers: Vec<String>,
    pub(crate) peers: Vec<SocketAddr>,
    pub(crate) web_seeds: Vec<String>,
    pub(crate) name: Option<String>,
}

impl Source {
    pub fn hash(info_hash: InfoHash) -> Source {
        Source {
            info_hash,
            metainfo: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            web_seeds: Vec::new(),
            name: None,
        }
    }

    pub fn metainfo(meta: Metainfo) -> Source {
        let mut source = Source::hash(meta.info_hash());
        source.trackers = meta.trackers().to_vec();
        source.web_seeds = meta.web_seeds().to_vec();
        source.name = Some(meta.name().to_string());
        source.metainfo = Some(Arc::new(meta));
        source
    }

    /// An info hash (hex or base32) or a magnet link.
    pub fn parse(s: &str) -> Result<Source, Error> {
        let s = s.trim();
        if s.starts_with("magnet:") {
            let magnet: Magnet = s.parse()?;
            let mut source = Source::hash(magnet.info_hash);
            source.trackers = magnet.trackers;
            source.peers = magnet.peers;
            source.web_seeds = magnet.web_seeds;
            source.name = magnet.name;
            return Ok(source);
        }
        Ok(Source::hash(s.parse()?))
    }

    /// The contents of a `.torrent` file.
    pub fn torrent(data: &[u8]) -> Result<Source, Error> {
        Ok(Source::metainfo(Metainfo::from_torrent(data)?))
    }

    pub fn tracker(mut self, url: impl Into<String>) -> Source {
        let url = url.into();
        if !url.is_empty() && !self.trackers.contains(&url) {
            self.trackers.push(url);
        }
        self
    }

    /// Sources as addons list them: `tracker:<url>`, `dht:<info hash>`, or a bare tracker URL.
    pub fn sources<S: AsRef<str>>(mut self, sources: impl IntoIterator<Item = S>) -> Source {
        for source in sources {
            let source = source.as_ref().trim();
            if source.starts_with("dht:") {
                continue;
            }
            if let Some(addr) = source.strip_prefix("peer:") {
                if let Ok(addr) = addr.parse() {
                    self = self.peer(addr);
                }
                continue;
            }
            let url = source.strip_prefix("tracker:").unwrap_or(source);
            if url.contains("://") {
                self = self.tracker(url);
            }
        }
        self
    }

    pub fn peer(mut self, addr: SocketAddr) -> Source {
        if !self.peers.contains(&addr) {
            self.peers.push(addr);
        }
        self
    }

    pub fn info_hash(&self) -> InfoHash {
        self.info_hash
    }

    /// What both sources bring about the same torrent.
    pub fn merge(mut self, other: Source) -> Source {
        if other.info_hash != self.info_hash {
            return self;
        }
        for url in other.trackers {
            self = self.tracker(url);
        }
        for addr in other.peers {
            self = self.peer(addr);
        }
        for url in other.web_seeds {
            if !self.web_seeds.contains(&url) {
                self.web_seeds.push(url);
            }
        }
        self.metainfo = self.metainfo.or(other.metainfo);
        self.name = self.name.or(other.name);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_listed_sources() {
        let s = Source::parse("5b1e0d988fc7a0c9e99bd852071681a59974b39f")
            .unwrap()
            .sources([
                "tracker:udp://a.example:1337/announce",
                "dht:5b1e0d988fc7a0c9e99bd852071681a59974b39f",
                "http://b.example/announce",
                "tracker:udp://a.example:1337/announce",
                "junk",
            ]);
        assert_eq!(
            s.trackers,
            ["udp://a.example:1337/announce", "http://b.example/announce"]
        );
    }
}
