use super::status::Verdict;
use crate::id::{ReaderId, StreamId};
use crate::{FileChoice, Metainfo, Time};
use std::collections::HashSet;
use std::time::Duration;

/// Bytes a second assumed for a file whose bitrate isn't given.
const DEFAULT_BITRATE: u64 = 2_500_000;
const URGENT_SECS: u64 = 3;
const MIN_URGENT: u64 = 2 << 20;
const READ_AHEAD_SECS: u64 = 60;
/// What a read with no bitrate fetches ahead: seconds of its own pace, and at least this.
const PACE_AHEAD_SECS: f64 = 2.0;
const PACE_FLOOR: u64 = 32 << 20;
/// Seconds behind a player kept for it to go back to.
const BEHIND_SECS: u64 = 10;
const HEAD: u64 = 2 << 20;
const TAIL: u64 = 2 << 20;

#[derive(Debug, Clone, Default)]
pub struct StreamOptions {
    /// The file's bitrate in bytes a second, when known.
    pub bitrate: Option<u64>,
    /// Waits for each piece's hash before handing out its bytes.
    pub verified_only: bool,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct FileSpan {
    pub index: usize,
    pub offset: u64,
    pub length: u64,
}

pub(crate) struct Reader {
    pub id: ReaderId,
    pub pos: u64,
    pub last: Time,
    /// Gets the piece it reads after every player's, and steers nothing else.
    pub background: bool,
}

/// Who has opened a stream so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Opened {
    Nobody,
    /// Only background readers, so it fetches nothing they don't read.
    Background,
    Players,
}

pub(crate) struct Stream {
    pub id: StreamId,
    pub choice: FileChoice,
    pub file: Option<FileSpan>,
    pub failed: bool,
    /// `Event::StreamFiles` was sent and no choice has come yet.
    pub asked: bool,
    pub opts: StreamOptions,
    pub readers: Vec<Reader>,
    pub opened: Opened,
    /// Where the latest read was, for when no reader is open.
    pub cursor: u64,
    pub last_read: Time,
    pub delivered: u64,
    /// Readers whose next read fails because bytes they were given turned out wrong.
    pub corrupted: Vec<ReaderId>,
    pub verdict: Option<Verdict>,
    /// The file's end has been fetched once.
    pub tail_done: bool,
    pub struggling: bool,
    /// `Event::Readable` has been sent.
    pub readable: bool,
    /// Where data held in order ended, and when, to measure how fast that end moves.
    pub fill_mark: Option<(Time, u64)>,
    /// Bytes a second the end of the data held in order moved over the last window.
    pub filling: Option<f64>,
    /// Where in the file its duration is looked for, until it is found.
    pub timing: Option<u64>,
}

/// A piece some reader is waiting for or will soon reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Want {
    pub piece: u32,
    pub urgent: bool,
    pub reverse: bool,
    /// How soon a reader reaches it at the stream's bitrate.
    pub due: Duration,
}

impl Stream {
    pub fn new(id: StreamId, choice: FileChoice, opts: StreamOptions, now: Time) -> Stream {
        Stream {
            id,
            choice,
            file: None,
            failed: false,
            asked: false,
            timing: Some(0),
            opts,
            readers: Vec::new(),
            opened: Opened::Nobody,
            cursor: 0,
            last_read: now,
            delivered: 0,
            corrupted: Vec::new(),
            verdict: None,
            tail_done: false,
            struggling: false,
            readable: false,
            fill_mark: None,
            filling: None,
        }
    }

    pub fn bitrate(&self) -> u64 {
        self.opts
            .bitrate
            .filter(|b| *b > 0)
            .unwrap_or(DEFAULT_BITRATE)
    }

    pub fn urgent_bytes(&self) -> u64 {
        (self.bitrate() * URGENT_SECS).max(MIN_URGENT)
    }

    /// A minute at the stream's bitrate; without one, what keeps up with the pace it fills at.
    pub fn read_ahead_bytes(&self, budget: u64) -> u64 {
        let ahead = match self.opts.bitrate.filter(|b| *b > 0) {
            Some(rate) => rate * READ_AHEAD_SECS,
            None => ((self.filling.unwrap_or(0.0) * PACE_AHEAD_SECS) as u64).max(PACE_FLOOR),
        };
        ahead.min(budget).max(self.urgent_bytes())
    }

    pub fn behind_bytes(&self) -> u64 {
        self.opts.bitrate.filter(|b| *b > 0).map_or(0, |rate| rate * BEHIND_SECS)
    }

    /// Where the newest player's read-ahead ends: its window within 60% of `share`, and no
    /// more whole pieces from the playhead's than fit in `share` beside the head and tail.
    fn ahead_end(&self, f: FileSpan, pos: u64, meta: &Metainfo, share: u64) -> u64 {
        let at = f.offset + pos.min(f.length);
        let window = self.read_ahead_bytes(share / 10 * 6);
        let span = meta.piece_offset(meta.piece_at(at)) + share.saturating_sub(HEAD + TAIL);
        (f.offset + (pos + window).min(f.length)).min(meta.piece_offset(meta.piece_at(span)))
    }

    /// The torrent bytes the stream keeps in memory: the file's head and tail, and around
    /// each reader.
    pub fn held(&self, meta: &Metainfo, share: u64) -> Vec<Range> {
        let Some(f) = self.file else {
            return Vec::new();
        };
        let end = f.offset + f.length;
        let mut zones: Vec<Range> = self.head_range().into_iter().chain(self.tail_range()).collect();
        for (i, pos) in self.positions().into_iter().enumerate() {
            let at = f.offset + pos.min(f.length);
            let urgent = (at + self.urgent_bytes()).min(end);
            let ahead = match i {
                0 => self.ahead_end(f, pos, meta, share).max(urgent),
                _ => urgent,
            };
            zones.push((at.saturating_sub(self.behind_bytes()).max(f.offset), ahead.max(at + 1)));
        }
        for r in self.readers.iter().filter(|r| r.background && r.pos < f.length) {
            let at = f.offset + r.pos;
            zones.push((at, (at + self.urgent_bytes()).min(end)));
        }
        zones
    }

    /// Player positions, the most recent first; the cursor when none is open.
    pub fn positions(&self) -> Vec<u64> {
        let mut readers: Vec<&Reader> = self.readers.iter().filter(|r| !r.background).collect();
        readers.sort_by_key(|r| std::cmp::Reverse(r.last));
        let mut out: Vec<u64> = readers.iter().map(|r| r.pos).collect();
        if out.is_empty() {
            out.push(self.cursor);
        }
        out
    }

    /// The opening bytes kept for a player that opens the file again.
    pub fn head_range(&self) -> Option<(u64, u64)> {
        let f = self.file?;
        Some((f.offset, f.offset + HEAD.min(f.length)))
    }

    pub fn tail_range(&self) -> Option<(u64, u64)> {
        let f = self.file?;
        let start = f.length.saturating_sub(TAIL);
        Some((f.offset + start, f.offset + f.length))
    }
}

/// The pieces streams want, most pressing first: the newest player's next seconds,
/// the file's end until fetched once, other players' next seconds, read-ahead, then the
/// pieces background readers are at. `needs` is asked with the torrent bytes of the piece
/// a zone covers.
pub(crate) fn wanted(
    streams: &[&Stream],
    meta: &Metainfo,
    needs: impl Fn(u32, u64, u64) -> bool,
    memory: u64,
) -> Vec<Want> {
    let share = memory / streams.len().max(1) as u64;
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut push = |range: Range, from: u64, rate: u64, urgent: bool, reverse: bool| {
        let pieces = meta.pieces_in(range.0, range.1);
        let pieces: Box<dyn Iterator<Item = u32>> = if reverse {
            Box::new(pieces.rev())
        } else {
            Box::new(pieces)
        };
        for piece in pieces {
            let start = meta.piece_offset(piece);
            let end = start + meta.piece_size(piece) as u64;
            if needs(piece, start.max(range.0), end.min(range.1)) && seen.insert(piece) {
                let ahead = start.saturating_sub(from);
                let due = Duration::from_secs_f64(ahead as f64 / rate as f64);
                out.push(Want {
                    piece,
                    urgent,
                    reverse,
                    due,
                });
            }
        }
    };
    let mut ahead = Vec::new();
    for s in streams {
        let Some(f) = s.file else { continue };
        if s.opened == Opened::Background {
            continue;
        }
        let urgent = s.urgent_bytes();
        let rate = s.bitrate();
        for (i, pos) in s.positions().into_iter().enumerate() {
            let at = f.offset + pos.min(f.length);
            let end = f.offset + (pos + urgent).min(f.length);
            push((at, end), at, rate, true, false);
            if i == 0 {
                if !s.tail_done
                    && let Some((start, end)) = s.tail_range()
                {
                    push((start, end), start, rate, true, true);
                }
                let stop = s.ahead_end(f, pos, meta, share);
                ahead.push(((end, stop.max(end)), at, rate));
            }
        }
    }
    for (range, from, rate) in ahead {
        push(range, from, rate, false, false);
    }
    for s in streams {
        let Some(f) = s.file else { continue };
        for r in s.readers.iter().filter(|r| r.background && r.pos < f.length) {
            let at = f.offset + r.pos;
            push((at, at + 1), at, s.bitrate(), false, false);
        }
    }
    out
}

type Range = (u64, u64);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::tests::torrent;

    fn meta() -> Metainfo {
        Metainfo::from_torrent(&torrent(
            &[("a.nfo", 1 << 20), ("b.mkv", 200 << 20)],
            1 << 20,
        ))
        .unwrap()
    }

    fn stream(meta: &Metainfo) -> Stream {
        let mut s = Stream::new(
            StreamId(1),
            FileChoice::Largest,
            StreamOptions {
                bitrate: Some(1 << 20),
                ..Default::default()
            },
            Time::ZERO,
        );
        let index = meta.choose(&s.choice).unwrap();
        let f = &meta.files()[index];
        s.file = Some(FileSpan {
            index,
            offset: f.offset(),
            length: f.length(),
        });
        s
    }

    #[test]
    fn head_then_tail_then_read_ahead() {
        let meta = meta();
        let s = stream(&meta);
        let w = wanted(&[&s], &meta, |_, _, _| true, 100 << 20);
        let urgent: Vec<u32> = w.iter().filter(|w| w.urgent).map(|w| w.piece).collect();
        assert_eq!(urgent, vec![1, 2, 3, 200, 199]);
        assert!(w.iter().filter(|w| w.reverse).all(|w| w.piece >= 199));
        let ahead: Vec<u32> = w.iter().filter(|w| !w.urgent).map(|w| w.piece).collect();
        assert_eq!(ahead.first(), Some(&4));
        assert_eq!(ahead.len(), 60 - 3);
    }

    #[test]
    fn follows_the_newest_reader_and_skips_held_pieces() {
        let meta = meta();
        let mut s = stream(&meta);
        s.tail_done = true;
        s.readers.push(Reader {
            id: ReaderId(1),
            pos: 0,
            last: Time::from_millis(1),
            background: false,
        });
        s.readers.push(Reader {
            id: ReaderId(2),
            pos: 100 << 20,
            last: Time::from_millis(2),
            background: false,
        });
        let w = wanted(&[&s], &meta, |p, _, _| p != 102, 14 << 20);
        let urgent: Vec<u32> = w.iter().filter(|w| w.urgent).map(|w| w.piece).collect();
        assert_eq!(urgent, vec![101, 103, 1, 2, 3]);
        let ahead: Vec<u32> = w.iter().filter(|w| !w.urgent).map(|w| w.piece).collect();
        assert_eq!(ahead, vec![104, 105, 106, 107, 108, 109]);
    }

    #[test]
    fn read_ahead_takes_only_whole_pieces_memory_holds() {
        let meta = Metainfo::from_torrent(&torrent(&[("a.mkv", 64 << 20)], 4 << 20)).unwrap();
        let s = stream(&meta);
        let ahead = |memory: u64| -> Vec<u32> {
            let w = wanted(&[&s], &meta, |_, _, _| true, memory);
            w.iter().filter(|w| !w.urgent).map(|w| w.piece).collect()
        };
        assert_eq!(ahead(12 << 20), vec![1]);
        assert!(ahead(10 << 20).is_empty());
    }
}
