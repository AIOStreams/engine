//! Articles: a BODY response read into decoded bytes as it arrives, and the checks a
//! decoded article must pass before anything uses it.

use crate::memory::{Buffer, Memory};
use crate::yenc::{self, Begin, Decoder, End, Stop};
use std::fmt;

/// Lines outside the data longer than this are cut short; real ones are far shorter.
const LINE_CAP: usize = 4096;

/// The decoded bytes of an article a fetch keeps; the rest is decoded only to be counted
/// and checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    All,
    Span { skip: u32, len: u32 },
    /// The last `len` bytes.
    Tail(u32),
}

impl Keep {
    pub const fn head(len: u32) -> Keep {
        Keep::Span { skip: 0, len }
    }

    /// The bytes set aside for what is kept, or `None` for the whole article.
    pub fn bytes(self) -> Option<usize> {
        match self {
            Keep::All => None,
            Keep::Span { len, .. } | Keep::Tail(len) => Some(len as usize),
        }
    }

    /// Whether what this keeps includes what `other` keeps, whatever the article's size.
    pub fn covers(self, other: Keep) -> bool {
        match (self, other) {
            (Keep::All, _) => true,
            (Keep::Span { skip: a, len: n }, Keep::Span { skip: b, len: m }) => a <= b && b as u64 + m as u64 <= a as u64 + n as u64,
            (Keep::Tail(n), Keep::Tail(m)) => n >= m,
            _ => false,
        }
    }
}

/// What the NZB says of an article, to check it against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Expected {
    /// The segment number. A reused message-id can serve another post's article, whose
    /// `part=` gives it away.
    pub part: u32,
    /// Where its bytes start in the posted file, when known.
    pub begin: Option<u64>,
}

/// A decoded article that passed its checks.
#[derive(Debug)]
pub struct Article {
    /// The decoded bytes kept, from `skip`.
    pub data: Buffer,
    pub skip: u64,
    /// Decoded bytes in the whole article.
    pub size: u64,
    pub begin: Begin,
    /// Where the article's bytes sit in the posted file, from `=ypart`.
    pub range: Option<(u64, u64)>,
    pub crc: u32,
}

impl Article {
    pub fn is_whole(&self) -> bool {
        self.skip == 0 && self.data.len() as u64 == self.size
    }

    /// The article's first bytes, as many as are kept.
    pub fn head(&self) -> &[u8] {
        if self.skip == 0 { &self.data } else { &[] }
    }

    pub fn has_end(&self) -> bool {
        self.skip + self.data.len() as u64 == self.size
    }

    pub fn kept(&self) -> Keep {
        match self.is_whole() {
            true => Keep::All,
            false => Keep::Span { skip: self.skip as u32, len: self.data.len() as u32 },
        }
    }

    pub fn holds(&self, keep: Keep) -> bool {
        let end = self.skip + self.data.len() as u64;
        match keep {
            Keep::All => self.is_whole(),
            Keep::Span { skip, len } => self.skip <= skip as u64 && (skip as u64 + len as u64).min(self.size) <= end,
            Keep::Tail(len) => self.has_end() && self.skip <= self.size.saturating_sub(len as u64),
        }
    }

    /// A copy keeping only what `keep` asks for, when this keeps more.
    pub fn trimmed(&self, keep: Keep, memory: &Memory) -> Option<Article> {
        let (from, to) = match keep {
            Keep::All => return None,
            Keep::Span { skip, len } => (skip as u64, skip as u64 + len as u64),
            Keep::Tail(len) => (self.size.saturating_sub(len as u64), self.size),
        };
        let held = (self.skip, self.skip + self.data.len() as u64);
        let (from, to) = (from.max(held.0), to.min(held.1));
        if from >= to || (from, to) == held {
            return None;
        }
        let mut data = memory.take((to - from) as usize);
        let bytes = &self.data[(from - self.skip) as usize..(to - self.skip) as usize];
        data.spare()[..bytes.len()].copy_from_slice(bytes);
        data.commit(bytes.len());
        Some(Article {
            data,
            skip: from,
            size: self.size,
            begin: self.begin.clone(),
            range: self.range,
            crc: self.crc,
        })
    }

    /// Whether what it holds is all zeros, as a post of a torrent's missing pieces is.
    pub fn is_zeroed(&self) -> bool {
        // Nearly every article shows a byte that isn't within its first few.
        let head = self.data.len().min(64);
        !self.data.is_empty() && self.data[..head].iter().all(|&b| b == 0) && self.data[head..].iter().all(|&b| b == 0)
    }
}

/// Why an article could not be used. Each faults the provider's copy, not the post, so
/// another provider may still have it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    NoStart,
    NoEnd,
    WrongPart { found: u32, expected: u32 },
    /// Bytes from elsewhere in the file.
    WrongBegin { found: u64, expected: u64 },
    SizeMismatch { claimed: u64, decoded: u64 },
    CrcMismatch { claimed: u32, computed: u32 },
    /// A `=y` line other than `=yend` inside the data.
    Malformed,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::NoStart => f.write_str("no_start_found"),
            DecodeError::NoEnd => f.write_str("no_end_found"),
            DecodeError::WrongPart { found, expected } => {
                write!(f, "wrong_part (=ybegin part={found}, NZB segment {expected})")
            }
            DecodeError::WrongBegin { found, expected } => {
                write!(f, "wrong_begin (=ypart begin={}, expected {})", found + 1, expected + 1)
            }
            DecodeError::SizeMismatch { claimed, decoded } => {
                write!(f, "size_mismatch (claimed {claimed}, decoded {decoded})")
            }
            DecodeError::CrcMismatch { claimed, computed } => {
                write!(f, "crc_mismatch (trailer {claimed:08x}, computed {computed:08x})")
            }
            DecodeError::Malformed => f.write_str("malformed"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// Lines before `=ybegin`, which some posts have.
    Junk,
    /// `=ybegin` read; `=y` lines until the data.
    Header,
    Data,
    /// A `=y` line inside the data.
    Control,
    /// After `=yend`, until the article's `.` line.
    Trailer,
}

/// A BODY response's payload being decoded, from the line after the status line to the
/// article's `.` line.
pub struct Body {
    stage: Stage,
    line: Vec<u8>,
    decoder: Decoder,
    out: Buffer,
    keep: Keep,
    size: u64,
    crc: u32,
    begin: Option<Begin>,
    range: Option<(u64, u64)>,
    multipart: bool,
    end: Option<End>,
    malformed: bool,
}

impl Body {
    /// Decodes into `out` what `keep` asks for.
    pub fn new(out: Buffer, keep: Keep) -> Body {
        Body {
            stage: Stage::Junk,
            line: Vec::with_capacity(256),
            decoder: Decoder::new(),
            out,
            keep,
            size: 0,
            crc: 0,
            begin: None,
            range: None,
            multipart: false,
            end: None,
            malformed: false,
        }
    }

    /// Takes payload bytes; returns how many it used and whether the article ended.
    /// `scratch` receives decoded bytes that aren't kept.
    pub fn feed(&mut self, input: &[u8], scratch: &mut [u8]) -> (usize, bool) {
        let mut at = 0;
        while at < input.len() {
            if self.stage == Stage::Data {
                let (used, stop) = self.decode(&input[at..], scratch);
                at += used;
                match stop {
                    Stop::More => {}
                    Stop::Control => {
                        self.stage = Stage::Control;
                        self.line.clear();
                        self.line.extend_from_slice(b"=y");
                    }
                    Stop::Article => return (at, true),
                }
                continue;
            }
            if self.stage == Stage::Header && self.line.len() < 2 {
                // Two bytes tell a header line from the first data line.
                let take = (2 - self.line.len()).min(input.len() - at);
                self.line.extend_from_slice(&input[at..at + take]);
                at += take;
                if self.line.len() < 2 {
                    break;
                }
                if !self.line.starts_with(b"=y") {
                    self.stage = Stage::Data;
                    let start = std::mem::take(&mut self.line);
                    let (used, stop) = self.decode(&start, scratch);
                    debug_assert_eq!(used, start.len());
                    debug_assert_eq!(stop, Stop::More);
                    continue;
                }
            }
            let rest = &input[at..];
            let (taken, complete) = match rest.iter().position(|&b| b == b'\n') {
                Some(i) => (i + 1, true),
                None => (rest.len(), false),
            };
            let room = LINE_CAP.saturating_sub(self.line.len()).min(taken);
            self.line.extend_from_slice(&rest[..room]);
            at += taken;
            if complete && self.line_done() {
                return (at, true);
            }
        }
        (at, false)
    }

    /// Handles the line just completed; true when it was the article's `.` line.
    fn line_done(&mut self) -> bool {
        let mut line = std::mem::take(&mut self.line);
        while matches!(line.last(), Some(b'\n' | b'\r')) {
            line.pop();
        }
        let mut ended = false;
        match self.stage {
            Stage::Junk | Stage::Trailer if line == b"." => ended = true,
            Stage::Junk if line.starts_with(b"=ybegin ") => {
                let begin = Begin::parse(&line);
                self.multipart = begin.part.is_some();
                self.begin = Some(begin);
                self.stage = Stage::Header;
            }
            Stage::Header if line.starts_with(b"=ypart ") => {
                self.multipart = true;
                self.range = yenc::part_range(&line);
            }
            Stage::Control => {
                if line.starts_with(b"=yend") {
                    self.end = Some(End::parse(&line));
                } else {
                    self.malformed = true;
                }
                self.stage = Stage::Trailer;
            }
            _ => {}
        }
        line.clear();
        self.line = line;
        ended
    }

    /// Decodes data bytes into the kept bytes, or `scratch` outside them.
    fn decode(&mut self, input: &[u8], scratch: &mut [u8]) -> (usize, Stop) {
        let mut at = 0;
        while at < input.len() {
            // Bytes before a span go to `scratch`, never reaching into it: a byte of input
            // decodes to at most one.
            let (keeping, room) = match self.keep {
                Keep::All => (true, usize::MAX),
                Keep::Span { skip, .. } if self.size < skip as u64 => (false, (skip as u64 - self.size) as usize),
                Keep::Span { skip, len } => (self.size < skip as u64 + len as u64, usize::MAX),
                Keep::Tail(_) => (false, usize::MAX),
            };
            if keeping && self.out.spare().is_empty() {
                self.out.reserve(input.len() - at);
            }
            let dst = if keeping {
                self.out.spare()
            } else {
                &mut scratch[..]
            };
            let n = (input.len() - at).min(dst.len()).min(room);
            let (read, written, stop, crc) = self.decoder.decode_crc(&input[at..at + n], &mut dst[..n], self.crc);
            self.crc = crc;
            if keeping {
                self.out.commit(written);
            } else if let Keep::Tail(len) = self.keep {
                self.keep_last(&scratch[..written], len as usize);
            }
            self.size += written as u64;
            at += read;
            if stop != Stop::More {
                return (at, stop);
            }
        }
        (at, Stop::More)
    }

    /// Adds `bytes` to the kept ones, keeping only the last `len` of all added.
    fn keep_last(&mut self, bytes: &[u8], len: usize) {
        let bytes = &bytes[bytes.len().saturating_sub(len)..];
        let stay = len - bytes.len();
        let held = self.out.len();
        if held > stay {
            self.out.copy_within(held - stay..held, 0);
            self.out.truncate(stay);
        }
        self.out.reserve(bytes.len());
        self.out.spare()[..bytes.len()].copy_from_slice(bytes);
        self.out.commit(bytes.len());
    }

    /// The article, once `feed` has reported its end.
    pub fn finish(mut self, expected: Expected) -> Result<Article, DecodeError> {
        let begin = self.begin.take().ok_or(DecodeError::NoStart)?;
        let end = self.end.ok_or(DecodeError::NoEnd)?;
        if self.malformed {
            return Err(DecodeError::Malformed);
        }
        if let Some(found) = begin.part
            && found != expected.part
        {
            return Err(DecodeError::WrongPart {
                found,
                expected: expected.part,
            });
        }
        if let (Some(expected), Some((found, _))) = (expected.begin, self.range)
            && found != expected
        {
            return Err(DecodeError::WrongBegin { found, expected });
        }
        if let Some((from, to)) = self.range
            && to.saturating_sub(from) != self.size
        {
            return Err(DecodeError::SizeMismatch {
                claimed: to.saturating_sub(from),
                decoded: self.size,
            });
        }
        // A bare crc32 covers the whole file, so it describes this article only when the
        // post is a single part.
        let claimed_crc = end.part_crc.or(end.crc.filter(|_| !self.multipart));
        match (claimed_crc, end.size) {
            (Some(claimed), _) if claimed != self.crc => {
                return Err(DecodeError::CrcMismatch {
                    claimed,
                    computed: self.crc,
                });
            }
            (None, Some(claimed)) if claimed != self.size => {
                return Err(DecodeError::SizeMismatch {
                    claimed,
                    decoded: self.size,
                });
            }
            _ => {}
        }
        let skip = match self.keep {
            Keep::All => 0,
            Keep::Span { skip, len } => {
                self.out.truncate(len as usize);
                (skip as u64).min(self.size)
            }
            Keep::Tail(_) => self.size - self.out.len() as u64,
        };
        Ok(Article {
            data: self.out,
            skip,
            size: self.size,
            begin,
            range: self.range,
            crc: self.crc,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::Memory;

    /// yEnc-encodes `data` as one part of a post, dot-stuffed, with the article's `.` line.
    fn article(data: &[u8], part: u32, junk: &str, pcrc: Option<u32>) -> Vec<u8> {
        let mut out = format!(
            "{junk}=ybegin part={part} total=9 line=128 size=999999 name=a file.mkv\r\n=ypart begin=1 end={}\r\n",
            data.len()
        )
        .into_bytes();
        let mut column = 0;
        for (i, &b) in data.iter().enumerate() {
            let e = b.wrapping_add(42);
            let last = i + 1 == data.len();
            let escape = matches!(e, 0 | b'\n' | b'\r' | b'=')
                || (matches!(e, b'\t' | b' ') && (column == 0 || last))
                || (e == b'.' && column == 0);
            if escape {
                out.extend_from_slice(&[b'=', e.wrapping_add(64)]);
                column += 2;
            } else {
                out.push(e);
                column += 1;
            }
            if column >= 128 && !last {
                out.extend_from_slice(b"\r\n");
                column = 0;
            }
        }
        let crc = pcrc.unwrap_or_else(|| yenc::crc32(data, 0));
        // Dropped leading zeros, as some posters write it.
        out.extend_from_slice(format!("\r\n=yend size={} part={part} pcrc32={crc:x}\r\n.\r\n", data.len()).as_bytes());
        let mut stuffed = Vec::with_capacity(out.len());
        for (i, &b) in out.iter().enumerate() {
            let line_start = i == 0 || out[i - 1] == b'\n';
            let terminator = i + 3 == out.len();
            if b == b'.' && line_start && !terminator {
                stuffed.push(b'.');
            }
            stuffed.push(b);
        }
        stuffed
    }

    fn read(wire: &[u8], keep: Keep, split: usize, expected: u32) -> Result<Article, DecodeError> {
        let memory = Memory::new(64 << 20);
        let mut body = Body::new(memory.take(4096), keep);
        let mut scratch = vec![0u8; 1000];
        let mut used = 0;
        for chunk in wire.chunks(split) {
            let (n, done) = body.feed(chunk, &mut scratch);
            used += n;
            if done {
                break;
            }
        }
        assert_eq!(used, wire.len(), "framing: every byte up to the `.` line read");
        body.finish(Expected { part: expected, begin: None })
    }

    #[test]
    fn decodes_across_any_split_and_checks() {
        // Every byte value, plus a CRC with a leading zero.
        let data: Vec<u8> = (0..70_000u32).map(|i| (i * 7 + i / 255) as u8).collect();
        let wire = article(&data, 3, "junk line\r\n..dotted junk\r\n", None);
        for split in [1, 2, 3, 7, 128, 16 << 10, wire.len()] {
            let a = read(&wire, Keep::All, split, 3).expect("decodes");
            assert_eq!(&a.data[..], &data[..], "split {split}");
            assert_eq!(a.range, Some((0, data.len() as u64)));
            assert_eq!(a.begin.name.as_deref(), Some("a file.mkv"));
            let span = read(&wire, Keep::Span { skip: 30_001, len: 5000 }, split, 3).expect("span");
            assert_eq!((span.skip, &span.data[..]), (30_001, &data[30_001..35_001]), "split {split}");
            let tail = read(&wire, Keep::Tail(3000), split, 3).expect("tail");
            assert_eq!((tail.skip, &tail.data[..]), (67_000, &data[67_000..]), "split {split}");
        }
        let head = read(&wire, Keep::head(100), 5000, 3).expect("head");
        assert_eq!((head.data.len(), head.size), (100, data.len() as u64));

        assert_eq!(
            read(&wire, Keep::All, 4096, 4).unwrap_err(),
            DecodeError::WrongPart { found: 3, expected: 4 }
        );
        let bad = article(&data, 3, "", Some(1));
        assert!(matches!(read(&bad, Keep::All, 4096, 3), Err(DecodeError::CrcMismatch { .. })));
        assert_eq!(read(b"no yenc here\r\n.\r\n", Keep::All, 3, 1).unwrap_err(), DecodeError::NoStart);
        let cut = b"=ybegin part=1 name=x\r\n=ypart begin=1 end=3\r\nabc\r\n.\r\n";
        assert_eq!(read(cut, Keep::All, 4, 1).unwrap_err(), DecodeError::NoEnd);
    }
}
