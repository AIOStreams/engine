use serde::Serialize;
use serde_json::{Map, Value};

/// How a stream is doing, for a player to show. The top level means the same
/// for any engine behind a stream; `detail` is the engine's own.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Stats {
    /// The engine: `torrent`, say.
    pub kind: &'static str,
    pub state: State,
    pub waiting: Option<Waiting>,
    /// Why the stream looks unable to start, as a code; the engine keeps trying.
    pub problem: Option<&'static str>,
    /// Bytes a second, when known.
    pub bitrate: Option<u64>,
    pub buffered: Buffered,
    pub rate: Rate,
    pub sources: Sources,
    pub detail: Map<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum State {
    /// No bytes delivered yet.
    Starting,
    /// A read is waiting after playback began.
    Buffering,
    Streaming,
    /// Streaming, but running short of data ahead.
    Struggling,
    Failed,
}

/// What a stream that can't deliver yet is waiting for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Waiting {
    Sources,
    Connecting,
    /// The file's details, such as a torrent's metadata.
    Details,
    /// Connected to sources that aren't sending yet.
    Sending,
    Data,
}

/// Bytes held in order from where the stream is read.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Buffered {
    pub bytes: u64,
    /// At the bitrate, when known.
    pub seconds: Option<f64>,
}

/// Bytes a second.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Rate {
    pub down: u64,
    pub up: u64,
}

/// Peers for a torrent, connections for other engines.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Sources {
    pub known: usize,
    pub connected: usize,
    pub sending: usize,
}
