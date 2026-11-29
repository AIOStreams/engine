use crate::peer::Blocklist;
use crate::rand::Rng;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    pub agent: String,
    pub peer_id_prefix: [u8; 8],
}

const PEER_ID_CHARS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_.!~*()";

impl Identity {
    pub fn aiostreams(version: &str) -> Identity {
        let release = version.split(|c: char| !c.is_ascii_digit() && c != '.').next().unwrap_or("");
        let mut digits = release.bytes().filter(u8::is_ascii_digit);
        let mut peer_id_prefix = *b"-AS0000-";
        for b in &mut peer_id_prefix[3..7] {
            *b = digits.next().unwrap_or(b'0');
        }
        Identity {
            agent: format!("AIOStreams/{version}"),
            peer_id_prefix,
        }
    }

    pub(crate) fn peer_id(&self, rng: &mut Rng) -> [u8; 20] {
        let mut id = [0; 20];
        id[..8].copy_from_slice(&self.peer_id_prefix);
        for b in &mut id[8..] {
            *b = PEER_ID_CHARS[rng.next_u32() as usize % PEER_ID_CHARS.len()];
        }
        id
    }
}

/// The kind of device the engine runs on; sets every default below.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    Phone,
    Tv,
    /// TV service runtimes and the weakest sticks.
    Lite,
    Desktop,
    Server,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub profile: Profile,
    pub identity: Identity,
    /// Live peers per torrent while a stream starts, then once it is steady.
    pub start_peers: usize,
    pub steady_peers: usize,
    /// Connection attempts in flight across all torrents.
    pub half_open: usize,
    /// Bytes of piece data held in memory across all torrents.
    pub memory: u64,
    /// Trackers added to every public torrent.
    pub trackers: Vec<String>,
    pub dht: bool,
    /// Answer other DHT nodes and announce ourselves to them, rather than only look peers up.
    pub dht_node: bool,
    pub dht_bootstrap: Vec<String>,
    /// Announce torrents to the local network and take peers it announces; the host
    /// passes on what arrives at `LSD_GROUP`.
    pub lsd: bool,
    /// Requests we accept in flight from one peer.
    pub reqq: u32,
    /// Reach peers over IPv6 too. The engine turns it off on hosts without a global IPv6
    /// address, and when traffic is bound or proxied.
    pub ipv6: bool,
    /// Open connections encrypted, rather than only retrying encrypted when a peer closes on plaintext.
    pub encrypt_first: bool,
    /// The port peers can connect to us on, when the host listens.
    pub listen: Option<u16>,
    /// Try peers TCP could not reach over uTP.
    pub utp: bool,
    /// Open every connection over uTP, to measure it.
    pub utp_only: bool,
    /// Bytes of verified pieces kept on disk across torrents when the host gives
    /// the engine somewhere to keep them; none by default.
    pub disk: u64,
    /// Torrents holding connections at once. Opening one more parks the least
    /// recently used torrent without a stream.
    pub max_active: usize,
    /// Bytes a second sent to peers across all torrents: 0 sends nothing, `u64::MAX` has no cap.
    pub upload_rate: u64,
    /// Peers unchoked at once per torrent, besides one picked at random.
    pub upload_slots: usize,
    /// A kept torrent seeds once complete until it has sent this many times what it
    /// received or for `seed_time`, whichever comes first; with neither it stops when idle.
    pub seed_ratio: f64,
    pub seed_time: Duration,
    /// Torrents not kept with pieces in the disk cache keep seeding without a stream,
    /// rather than parking, while `max_active` allows.
    pub seed_cached: bool,
    /// Peers at these addresses are neither dialled nor accepted.
    pub blocklist: Option<Arc<Blocklist>>,
}

impl Config {
    pub fn blocks(&self, addr: std::net::SocketAddr) -> bool {
        self.blocklist
            .as_ref()
            .is_some_and(|b| b.contains(addr.ip()))
    }
}

pub const DEFAULT_TRACKERS: &[&str] = &[
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://explodie.org:6969/announce",
    "udp://tracker.qu.ax:6969/announce",
    "udp://tracker.dler.org:6969/announce",
    "udp://open.tracker.cl:1337/announce",
    "udp://tracker-udp.gbitt.info:80/announce",
    "udp://tracker.tryhackx.org:6969/announce",
    "udp://tracker.bittor.pw:1337/announce",
    "udp://tracker.theoks.net:6969/announce",
    "udp://tracker.gmi.gd:6969/announce",
    "udp://p4p.arenabg.com:1337/announce",
];

pub const DEFAULT_DHT_BOOTSTRAP: &[&str] = &[
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
    "dht.libtorrent.org:25401",
    "dht.aelitis.com:6881",
];

impl Config {
    pub fn new(profile: Profile) -> Config {
        let (start_peers, steady_peers, half_open, memory, max_active) = match profile {
            Profile::Phone => (40, 20, 24, 48 << 20, 3),
            Profile::Tv => (40, 20, 24, 48 << 20, 3),
            Profile::Lite => (30, 15, 16, 40 << 20, 2),
            Profile::Desktop => (100, 40, 64, 128 << 20, 6),
            Profile::Server => (120, 50, 96, 512 << 20, 32),
        };
        let upload_rate = match profile {
            Profile::Tv | Profile::Lite => 0,
            Profile::Phone => 256 << 10,
            Profile::Desktop => 2 << 20,
            Profile::Server => u64::MAX,
        };
        Config {
            profile,
            identity: Identity::aiostreams(env!("CARGO_PKG_VERSION")),
            start_peers,
            steady_peers,
            half_open,
            memory,
            trackers: DEFAULT_TRACKERS.iter().map(|s| s.to_string()).collect(),
            dht: true,
            dht_node: matches!(profile, Profile::Desktop | Profile::Server),
            lsd: true,
            dht_bootstrap: DEFAULT_DHT_BOOTSTRAP
                .iter()
                .map(|s| s.to_string())
                .collect(),
            reqq: 500,
            ipv6: true,
            encrypt_first: false,
            listen: None,
            utp: true,
            utp_only: false,
            disk: 0,
            max_active,
            upload_rate,
            upload_slots: 4,
            seed_ratio: 0.0,
            seed_time: Duration::ZERO,
            seed_cached: false,
            blocklist: None,
        }
    }
}
