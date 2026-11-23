use super::Torrent;
use crate::action::{Event, Failure};
use crate::id::StreamId;
use crate::peer::State;
use crate::{Time, action::Outbox};
use std::time::Duration;

const NO_PEERS: Duration = Duration::from_secs(8);
const NO_METADATA: Duration = Duration::from_secs(10);
const UNAVAILABLE: Duration = Duration::from_secs(5);
/// A read waiting longer than this is buffering rather than streaming.
const BUFFERING: Duration = Duration::from_millis(500);
/// Seconds held ahead under which a stream struggles, when the end of what is held in order
/// moves slower than this share of the bitrate.
const STRUGGLING: f64 = 20.0;
const SLOW_FILL: f64 = 0.8;
/// A struggling stream recovers with this many seconds ahead, or once that end keeps pace.
const RECOVERED: f64 = 30.0;
const FILL_WINDOW: Duration = Duration::from_secs(4);

/// What a stream is doing, as a player's loading screen would show it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    FindingPeers,
    Connecting,
    /// Connected; asking peers for the torrent's metadata.
    GettingDetails,
    /// Connected to peers that are not sending to us yet.
    Choked,
    Buffering,
    Streaming,
    /// Streaming, but running short of data ahead.
    Struggling,
    Failed(Failure),
}

/// Why a stream looks unable to start. The torrent keeps trying regardless.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    NoPeers,
    NoMetadata,
    /// The peers found don't hold the data a reader is waiting for.
    Unavailable,
}

#[derive(Debug, Clone, Default)]
pub struct StreamStatus {
    pub phase: Option<Phase>,
    /// Bytes have been delivered.
    pub started: bool,
    pub verdict: Option<Verdict>,
    pub position: u64,
    /// Bytes held in order from `position`.
    pub buffered: u64,
    /// `buffered` in seconds, when the bitrate is known.
    pub runway: Option<f64>,
    pub bitrate: Option<u64>,
    /// Bytes a second, all peers.
    pub down_rate: f64,
    pub up_rate: f64,
    pub known_peers: usize,
    pub connected: usize,
    pub unchoked: usize,
    pub sending: usize,
    pub seeds: usize,
    pub piece_length: u32,
    pub pieces: u32,
    pub held: u32,
    pub downloaded: u64,
    pub uploaded: u64,
    pub wasted: u64,
    pub hash_fails: u32,
}

impl Torrent {
    pub fn status(&self, stream: StreamId, now: Time) -> Option<StreamStatus> {
        let s = self.streams.iter().find(|s| s.id == stream)?;
        let stats = self.stats();
        let (position, buffered) = self.buffered(stream).unwrap_or((s.cursor, 0));
        let (phase, verdict) = self.phase(stream, now);
        Some(StreamStatus {
            phase: Some(phase),
            started: s.delivered > 0,
            verdict,
            position,
            buffered,
            runway: s.opts.bitrate.map(|b| buffered as f64 / b as f64),
            bitrate: s.opts.bitrate,
            down_rate: stats.down_rate,
            up_rate: stats.up_rate,
            known_peers: stats.known_peers,
            connected: stats.connected,
            unchoked: stats.unchoked,
            sending: stats.sending,
            seeds: stats.seeds,
            piece_length: stats.piece_length,
            pieces: stats.pieces,
            held: stats.held,
            downloaded: stats.downloaded,
            uploaded: stats.uploaded,
            wasted: stats.wasted,
            hash_fails: stats.hash_fails,
        })
    }

    fn phase(&self, stream: StreamId, now: Time) -> (Phase, Option<Verdict>) {
        let Some(s) = self.streams.iter().find(|s| s.id == stream) else {
            return (Phase::Failed(Failure::Closed), None);
        };
        if s.failed {
            return (Phase::Failed(Failure::NoFile), None);
        }
        let active = self
            .peers
            .values()
            .filter(|p| p.state == State::Active)
            .count();
        let Some(meta) = self.meta.as_ref() else {
            if self.book.known() == 0 {
                let verdict = (now.since(self.added) > NO_PEERS).then_some(Verdict::NoPeers);
                return (Phase::FindingPeers, verdict);
            }
            return match self.first_handshake {
                None => {
                    let verdict = (now.since(self.added) > NO_PEERS).then_some(Verdict::NoPeers);
                    (Phase::Connecting, verdict)
                }
                Some(at) => {
                    let verdict = (now.since(at) > NO_METADATA).then_some(Verdict::NoMetadata);
                    (
                        if active == 0 {
                            Phase::Connecting
                        } else {
                            Phase::GettingDetails
                        },
                        verdict,
                    )
                }
            };
        };
        let readers: Vec<_> = s.readers.iter().map(|r| r.id).collect();
        let waiting = self
            .waiters
            .iter()
            .filter(|w| readers.contains(&w.reader))
            .filter_map(|w| Some((w.at?, w.since)))
            .find(|(_, since)| now.since(*since) > BUFFERING);
        let Some((at, since)) = waiting else {
            let phase = if s.struggling {
                Phase::Struggling
            } else {
                Phase::Streaming
            };
            return (phase, None);
        };
        if active == 0 {
            let phase = if self.first_handshake.is_some() {
                Phase::Connecting
            } else {
                Phase::FindingPeers
            };
            let verdict = (now.since(self.added) > NO_PEERS && self.first_handshake.is_none())
                .then_some(Verdict::NoPeers);
            return (phase, verdict);
        }
        let piece = meta.piece_at(at);
        let held_somewhere = self
            .pieces
            .as_ref()
            .is_some_and(|p| p.seeds > 0 || p.availability[piece as usize] > 0);
        if !held_somewhere {
            let verdict = (now.since(since) > UNAVAILABLE).then_some(Verdict::Unavailable);
            return (Phase::Buffering, verdict);
        }
        if self.peers.values().all(|p| p.choking_us) {
            return (Phase::Choked, None);
        }
        (Phase::Buffering, None)
    }

    /// Marks streams running short of data ahead. True when one has just started to.
    pub(super) fn check_runway(&mut self, now: Time) -> bool {
        let held: Vec<Option<(u64, u64)>> =
            self.streams.iter().map(|s| self.buffered(s.id)).collect();
        let mut started = false;
        for (s, held) in self.streams.iter_mut().zip(held) {
            let (Some(f), Some((position, bytes))) = (s.file, held) else {
                continue;
            };
            let rate = s.bitrate() as f64;
            let runway = bytes as f64 / rate;
            let end = position + bytes;
            match s.fill_mark {
                Some((at, _)) if now.since(at) < FILL_WINDOW => {}
                Some((at, mark)) => {
                    s.filling =
                        (end >= mark).then(|| (end - mark) as f64 / now.since(at).as_secs_f64());
                    s.fill_mark = Some((now, end));
                }
                None => s.fill_mark = Some((now, end)),
            }
            let to_end = end >= f.length;
            let slow = s.filling.is_some_and(|fill| fill < rate * SLOW_FILL);
            let short = s.delivered > 0 && !to_end && runway < STRUGGLING && slow;
            let recovered =
                to_end || runway >= RECOVERED || s.filling.is_none_or(|fill| fill >= rate);
            if short && !s.struggling {
                s.struggling = true;
                started = true;
            } else if recovered {
                s.struggling = false;
            }
        }
        started
    }

    /// Emits a `Verdict` the first time one holds for each stream.
    pub(super) fn report_verdicts(&mut self, now: Time, out: &mut Outbox) {
        let ids: Vec<StreamId> = self.streams.iter().map(|s| s.id).collect();
        for id in ids {
            let (_, verdict) = self.phase(id, now);
            let Some(s) = self.streams.iter_mut().find(|s| s.id == id) else {
                continue;
            };
            if let Some(v) = verdict
                && verdict != s.verdict
            {
                out.emit(Event::Verdict {
                    stream: id,
                    verdict: v,
                });
            }
            s.verdict = verdict;
        }
    }
}
