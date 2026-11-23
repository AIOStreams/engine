use aiostreams_stream::{Buffered, Rate, Sources, State, Stats, Waiting};
use aiostreams_torrent::{Failure, Phase, StreamStatus, Verdict};
use serde_json::{Map, Value, json};

/// A stream's status in the shape players render.
pub(crate) fn from_status(s: &StreamStatus) -> Stats {
    let held = if s.started {
        State::Buffering
    } else {
        State::Starting
    };
    let (state, waiting) = match s.phase {
        None => (State::Starting, None),
        Some(Phase::FindingPeers) => (held, Some(Waiting::Sources)),
        Some(Phase::Connecting) => (held, Some(Waiting::Connecting)),
        Some(Phase::GettingDetails) => (held, Some(Waiting::Details)),
        Some(Phase::Choked) => (held, Some(Waiting::Sending)),
        Some(Phase::Buffering) => (held, Some(Waiting::Data)),
        // Nothing waits on a read before the player's first, so the start is still downloading.
        Some(Phase::Streaming | Phase::Struggling) if !s.started => {
            (State::Starting, Some(Waiting::Data))
        }
        Some(Phase::Streaming) => (State::Streaming, None),
        Some(Phase::Struggling) => (State::Struggling, None),
        Some(Phase::Failed(_)) => (State::Failed, None),
    };
    let problem = match (s.phase, s.verdict) {
        (Some(Phase::Failed(f)), _) => Some(match f {
            Failure::NoFile => "noFile",
            Failure::Closed => "closed",
            Failure::Corrupt => "corrupt",
        }),
        (_, Some(Verdict::NoPeers)) => Some("noPeers"),
        (_, Some(Verdict::NoMetadata)) => Some("noMetadata"),
        (_, Some(Verdict::Unavailable)) => Some("unavailable"),
        _ => None,
    };
    let share = |part: f64, whole: f64| if whole > 0.0 { part / whole } else { 0.0 };
    let mut detail = Map::new();
    let mut put = |key: &str, value: Value| {
        detail.insert(key.to_string(), value);
    };
    put("seeds", json!(s.seeds));
    put("unchoked", json!(s.unchoked));
    put("pieceSize", json!(s.piece_length));
    put("held", json!(share(s.held as f64, s.pieces as f64)));
    put("downloaded", json!(s.downloaded));
    put("uploaded", json!(s.uploaded));
    put("wasted", json!(share(s.wasted as f64, s.downloaded as f64)));
    put("hashFailures", json!(s.hash_fails));
    Stats {
        kind: "torrent",
        state,
        waiting,
        problem,
        bitrate: s.bitrate,
        buffered: Buffered {
            bytes: s.buffered,
            seconds: s.runway,
        },
        rate: Rate {
            down: s.down_rate as u64,
            up: s.up_rate as u64,
        },
        sources: Sources {
            known: s.known_peers,
            connected: s.connected,
            sending: s.sending,
        },
        detail,
    }
}
