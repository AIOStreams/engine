use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use torrent_engine::Stats;

/// What an app asks of the host.
#[derive(Debug, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase"
)]
pub enum Request {
    /// Streams a file of a torrent or a usenet release; answered with `stream-ready` once
    /// a player can open it, or `stream-files` when the release's file is the page's to
    /// choose.
    StreamOpen {
        id: String,
        torrent: Option<TorrentSource>,
        usenet: Option<UsenetSource>,
        /// Bytes a second.
        bitrate: Option<u64>,
    },
    /// The file of a `stream-files` list to play, by its selector.
    StreamChoose { id: String, selector: String },
    /// Closes every stream without an `id`, as a page that loaded again sends.
    StreamClose { id: Option<String> },
    /// Sends `stream-stats` for the stream twice a second while on.
    StreamStats { id: String, on: bool },
    /// Answered with `torrent-scraped` carrying the same `request`.
    TorrentScrape {
        request: String,
        torrents: Vec<TorrentSource>,
    },
    /// Taken up the next time the engine starts.
    TorrentSettings(Settings),
    /// Answered with `torrent-cache`; `clear` empties it first while no stream is open.
    TorrentCache {
        #[serde(default)]
        clear: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentSource {
    pub info_hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_idx: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    /// As Stremio lists them: `tracker:<url>` and `dht:<info hash>`.
    #[serde(default)]
    pub sources: Vec<String>,
}

/// A usenet release as Stremio streams one: its NZB and the servers to fetch it from.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsenetSource {
    pub nzb_url: String,
    /// `nntps://user:password@host:port/connections`, or `nntp://` without TLS.
    pub servers: Vec<String>,
    /// The file to play; without it, the release's only playable file, else the page
    /// chooses one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    /// Sent when fetching the NZB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<String>,
}

/// A torrent or usenet release the app holds itself, such as for a download.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Held {
    pub torrent: Option<TorrentSource>,
    pub usenet: Option<UsenetSource>,
    /// Where to ask which file to serve when the release holds several and names none: the
    /// files are posted as `{"Files": [{"Name", "Size"}]}`, and the answer's `Index` picks
    /// one. Without it, the largest.
    pub choose: Option<String>,
}

/// A file the page may choose, by its selector.
#[derive(Debug, Clone, Serialize)]
pub struct FileChoice {
    pub selector: String,
    pub name: String,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    /// Bytes a second sent to peers; `None` has no cap.
    pub upload: Option<u64>,
    /// Bytes of what was played kept on disk.
    pub cache: u64,
    /// Takes connections from peers and asks the router to forward the port.
    pub incoming: bool,
}

/// What the host tells the app.
#[derive(Debug, Serialize)]
#[serde(
    tag = "type",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase"
)]
pub enum Message {
    /// The file is known and its first bytes can be read at `url`.
    StreamReady {
        id: String,
        url: String,
    },
    /// The release's playable files, for the page to answer with `stream-choose`.
    StreamFiles {
        id: String,
        files: Vec<FileChoice>,
    },
    /// Why the stream looks unable to start: `noPeers`, `noMetadata` or `unavailable`. It
    /// keeps trying.
    StreamProblem {
        id: String,
        problem: &'static str,
    },
    StreamFailed {
        id: String,
        reason: String,
    },
    /// Bytes already read were wrong, so the player should load the stream again.
    StreamCorrupt {
        id: String,
    },
    StreamStats {
        id: String,
        stats: Stats,
    },
    TorrentScraped {
        request: String,
        torrents: BTreeMap<String, Scrape>,
    },
    /// Bytes the disk cache holds and may hold.
    TorrentCache {
        used: u64,
        limit: u64,
    },
}

/// What trackers report for a torrent, and how it last went here.
#[derive(Debug, Serialize)]
pub struct Scrape {
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    /// `played`, `struggled`, `noPeers`, `noMetadata`, `unavailable` or `badData`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last: Option<&'static str>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn speaks_the_page_shapes() {
        let open = r#"{"type":"stream-open","id":"1","torrent":{"infoHash":"ab","fileIdx":2,"sources":["tracker:udp://t"]},"bitrate":null}"#;
        let Ok(Request::StreamOpen { id, torrent: Some(torrent), .. }) = serde_json::from_str(open) else {
            panic!("not a torrent stream-open");
        };
        assert_eq!((id.as_str(), torrent.file_idx), ("1", Some(2)));
        let ready = Message::StreamReady {
            id: "1".into(),
            url: "http://x".into(),
        };
        assert_eq!(
            serde_json::to_string(&ready).unwrap(),
            r#"{"type":"stream-ready","id":"1","url":"http://x"}"#
        );
    }
}
