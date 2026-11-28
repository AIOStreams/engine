//! Padded bytes in a Matroska file rewritten into valid EBML as they are served, so a
//! demuxer skips the damage instead of failing on it.
//!
//! - Zeros inside a leaf whose header is intact stay, except at a Block or SimpleBlock's
//!   first payload byte, which becomes 0x81: strict demuxers read the track number there.
//! - From the first element boundary inside damage, Void elements span each enclosing
//!   master to its end, innermost first.
//! - Damage that outlives its Cluster becomes one Segment-level Void to the next
//!   validated Cluster, looked for at most `LOOKAHEAD` bytes ahead.
//!
//! The output is always as long as the input, the original bytes riding through as Void
//! payload, so overlapping range requests agree. Whatever can't be rewritten is served
//! as it is, and the rewriter looks for the next Cluster to carry on from.

mod tracker;
mod vint;

pub(crate) use vint::{Vint, read_id, read_size};

use crate::store::ZEROS;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};
use tracker::{Cluster, Frame, Position, Tracker, cluster_at};
use vint::{vint_len, void_header};

const SEGMENT: u32 = 0x1853_8067;
const CLUSTER: u32 = 0x1f43_b675;
const BLOCK_GROUP: u32 = 0xa0;
const SIMPLE_BLOCK: u32 = 0xa3;
const BLOCK: u32 = 0xa1;
const TIMESTAMP: u32 = 0xe7;
const CRC32: u32 = 0xbf;
const VOID: u8 = 0xec;
const CLUSTER_MAGIC: [u8; 4] = [0x1f, 0x43, 0xb6, 0x75];

/// An element header's most bytes: a 4-byte id and an 8-byte size.
const MAX_HEADER: usize = 12;
/// The longest Cluster header prefix that can straddle two chunks.
const SCAN_CARRY: usize = 27;
/// Bytes after a carry that decide a header starting inside it.
const SCAN_HEAD: usize = 64;
/// How far ahead a Segment-level Void looks for the next Cluster.
const LOOKAHEAD: u64 = 16 << 20;
/// Clusters larger than this are taken for misreads.
const MAX_CLUSTER: u64 = 512 << 20;

/// Segment-level Voids placed in a file, shared by its requests, so one starting where a
/// player computed the next Cluster to be gets the same Void. Locked for each lookup and
/// placement alone, never while bytes go out: a write can wait on a player that stopped
/// reading.
#[derive(Debug, Default)]
pub struct Plan {
    voids: Mutex<HashMap<u64, u64>>,
}

impl Plan {
    fn void_at(&self, start: u64) -> Option<u64> {
        self.voids().get(&start).copied()
    }

    fn place(&self, start: u64, end: u64) {
        self.voids().entry(start).or_insert(end);
    }

    fn voids(&self) -> MutexGuard<'_, HashMap<u64, u64>> {
        self.voids.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Real bytes scanned for a Cluster start, with a copied tail for one straddling chunks.
#[derive(Default)]
struct Scan {
    carry: Vec<u8>,
    carry_at: u64,
}

enum Withheld {
    Zeros(u64),
    Data(Vec<u8>),
}

/// A Segment-level Void being decided: the bytes since it starts, held back until the
/// next Cluster shows how long it is.
struct Pending {
    start: u64,
    parts: Vec<Withheld>,
    held: u64,
    scan: Scan,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    /// Looking for a Cluster to start tracking from; bytes go out as they came.
    Sync,
    Tracking,
    /// A Void header going out in place of the same number of bytes.
    Header,
    /// The bytes a Void covers going out as its payload.
    Payload,
    /// Holding bytes back until the next Cluster.
    Seeking,
}

/// The rewriter for one request: fed the file's bytes in order from where the request
/// starts, with the file's padded ranges as known at the time.
pub struct Fill {
    tracker: Tracker,
    mode: Mode,
    /// The offset of the next byte fed.
    cursor: u64,
    sync: Scan,
    header: Vec<u8>,
    header_at: usize,
    payload_left: u64,
    resume_at: Option<u64>,
    pending: Option<Pending>,
    started: bool,
    fed: u64,
    sent: u64,
    logged: Vec<&'static str>,
}

impl Fill {
    pub fn new(start: u64, size: u64) -> Fill {
        Fill {
            tracker: Tracker::new(size),
            mode: Mode::Sync,
            cursor: start,
            sync: Scan::default(),
            header: Vec::new(),
            header_at: 0,
            payload_left: 0,
            resume_at: None,
            pending: None,
            started: false,
            fed: 0,
            sent: 0,
            logged: Vec::new(),
        }
    }

    /// Takes the next bytes of the file, at `cursor`; `holes` are the padded ranges,
    /// sorted. What goes out, as long as what came in, goes to `out`.
    pub fn feed(&mut self, input: &[u8], holes: &[(u64, u64)], plan: &Plan, out: &mut dyn FnMut(&[u8])) {
        self.fed += input.len() as u64;
        if !self.started {
            self.started = true;
            // A request starting inside damage would serve zeros where the player
            // expects an element; a Void to the next Cluster stands there instead.
            if in_hole(holes, self.cursor) && plan.void_at(self.cursor).is_none() {
                self.seek_cluster();
            }
        }
        let mut i = 0;
        while i < input.len() {
            i = match self.mode {
                Mode::Header => self.run_header(input, i, out),
                Mode::Payload => self.run_payload(input, i, out),
                Mode::Sync => self.run_sync(input, i, holes, plan, out),
                Mode::Tracking => self.run_tracking(input, i, holes, out),
                Mode::Seeking => self.run_seeking(input, i, holes, plan, out),
            };
        }
    }

    /// The request's bytes have all been fed: what is still held back goes out as it was.
    pub fn finish(&mut self, out: &mut dyn FnMut(&[u8])) {
        self.abandon("range ended", out);
        if self.fed != self.sent {
            log::error!("hole fill drifted: {} bytes in, {} out", self.fed, self.sent);
        }
    }

    fn span_end(&self, len: usize, i: usize, holes: &[(u64, u64)]) -> usize {
        match next_edge(holes, self.cursor) {
            Some(edge) => len.min(i + (edge - self.cursor) as usize),
            None => len,
        }
    }

    fn emit(&mut self, bytes: &[u8], out: &mut dyn FnMut(&[u8])) {
        if !bytes.is_empty() {
            out(bytes);
            self.sent += bytes.len() as u64;
        }
    }

    /// Emits bytes the tracker follows: always valid EBML once tracking.
    fn emit_tracked(&mut self, bytes: &[u8], out: &mut dyn FnMut(&[u8])) {
        self.emit(bytes, out);
        self.tracker.advance(bytes);
    }

    /// Gives up on rewriting here: bytes go out as they come until the next Cluster.
    fn fall_back(&mut self, why: &'static str, out: &mut dyn FnMut(&[u8])) {
        if !self.logged.contains(&why) {
            self.logged.push(why);
            let lost = self.tracker.lost.as_deref().unwrap_or("-");
            log::warn!("hole fill serves damage as it is from {}: {why}; tracker: {lost}", self.cursor);
        }
        self.abandon(why, out);
        self.mode = Mode::Sync;
        self.sync = Scan::default();
    }

    fn run_sync(&mut self, input: &[u8], i: usize, holes: &[(u64, u64)], plan: &Plan, out: &mut dyn FnMut(&[u8])) -> usize {
        // A request starting where a Void was placed gets the same Void.
        if let Some(end) = plan.void_at(self.cursor)
            && end >= self.cursor + 2
            && let Some(header) = void_header(end - self.cursor)
        {
            self.payload_left = end - self.cursor - header.len() as u64;
            self.header = header;
            self.header_at = 0;
            self.resume_at = Some(end);
            self.mode = Mode::Header;
            return i;
        }
        let end = self.span_end(input.len(), i, holes);
        let span = &input[i..end];
        self.emit(span, out);
        if in_hole(holes, self.cursor) {
            // Zeros hold no Cluster.
            self.sync = Scan::default();
        } else if let Some(found) = scan(&mut self.sync, span, self.cursor) {
            // The tracker catches up over what already went out past the Cluster's start.
            let tail: Vec<u8> = match found >= self.cursor {
                true => span[(found - self.cursor) as usize..].to_vec(),
                false => [&self.sync.carry[(found - self.sync.carry_at) as usize..], span].concat(),
            };
            self.tracker.resync(found);
            self.tracker.advance(&tail);
            self.mode = Mode::Tracking;
        }
        self.cursor += span.len() as u64;
        end
    }

    fn run_tracking(&mut self, input: &[u8], i: usize, holes: &[(u64, u64)], out: &mut dyn FnMut(&[u8])) -> usize {
        let end = self.span_end(input.len(), i, holes);
        if !in_hole(holes, self.cursor) {
            self.emit_tracked(&input[i..end], out);
            self.cursor += (end - i) as u64;
            if self.tracker.lost.is_some() {
                self.fall_back("tracker lost the structure", out);
            }
            return end;
        }
        match self.tracker.position() {
            Position::InLeaf { id, payload, end: leaf_end } => {
                if self.cursor == payload && (id == SIMPLE_BLOCK || id == BLOCK) {
                    self.emit_tracked(&[0x81], out);
                    self.cursor += 1;
                    return i + 1;
                }
                // Damage inside a payload stays; the leaf's end is a boundary next time.
                let take = (end - i).min((leaf_end - self.cursor) as usize);
                self.emit_tracked(&input[i..i + take], out);
                self.cursor += take as u64;
                i + take
            }
            Position::Boundary => {
                self.void_step(out);
                i
            }
            Position::InHeader => {
                self.fall_back("damage inside an element header", out);
                i
            }
            Position::OpenEnded => {
                self.fall_back("damage under an unknown-size element", out);
                i
            }
            Position::Lost => {
                self.fall_back("tracker lost the structure", out);
                i
            }
        }
    }

    /// From an element boundary inside damage: a Void to the innermost master's end, or
    /// one to the next Cluster when no master but the Segment is left.
    fn void_step(&mut self, out: &mut dyn FnMut(&[u8])) {
        loop {
            let frame = self.tracker.innermost();
            let Some(Frame { id, end }) = frame.filter(|f| f.id != SEGMENT) else {
                self.seek_cluster();
                return;
            };
            let Some(end) = end else {
                self.fall_back("damage under an unknown-size element", out);
                return;
            };
            if end <= self.cursor {
                self.tracker.stack.pop();
                continue;
            }
            let span = end - self.cursor;
            let Some(header) = void_header(span) else {
                self.fall_back("a gap too short for a Void", out);
                return;
            };
            log::debug!("hole at {} rewritten as a {span}-byte Void in master {id:x}", self.cursor);
            self.payload_left = span - header.len() as u64;
            self.header = header;
            self.header_at = 0;
            self.mode = Mode::Header;
            return;
        }
    }

    fn seek_cluster(&mut self) {
        self.pending = Some(Pending {
            start: self.cursor,
            parts: Vec::new(),
            held: 0,
            scan: Scan::default(),
        });
        self.mode = Mode::Seeking;
    }

    fn run_header(&mut self, input: &[u8], i: usize, out: &mut dyn FnMut(&[u8])) -> usize {
        let take = (self.header.len() - self.header_at).min(input.len() - i);
        let header = std::mem::take(&mut self.header);
        self.emit_tracked(&header[self.header_at..self.header_at + take], out);
        self.header = header;
        self.header_at += take;
        self.cursor += take as u64;
        if self.header_at == self.header.len() {
            self.mode = Mode::Payload;
            self.end_payload_if_done();
        }
        i + take
    }

    /// The bytes a Void covers ride through as its payload.
    fn run_payload(&mut self, input: &[u8], i: usize, out: &mut dyn FnMut(&[u8])) -> usize {
        let take = (self.payload_left.min((input.len() - i) as u64)) as usize;
        self.emit_tracked(&input[i..i + take], out);
        self.payload_left -= take as u64;
        self.cursor += take as u64;
        self.end_payload_if_done();
        i + take
    }

    fn end_payload_if_done(&mut self) {
        if self.payload_left == 0 {
            // A replayed Void ends at a Cluster the unsynced tracker starts from.
            if let Some(at) = self.resume_at.take() {
                self.tracker.resync(at);
            }
            self.mode = Mode::Tracking;
        }
    }

    fn run_seeking(&mut self, input: &[u8], i: usize, holes: &[(u64, u64)], plan: &Plan, out: &mut dyn FnMut(&[u8])) -> usize {
        let held = self.pending.as_ref().map_or(0, |p| p.held);
        let room = LOOKAHEAD.saturating_sub(held);
        if room == 0 {
            self.fall_back("no Cluster within the lookahead", out);
            return i;
        }
        let end = self.span_end(input.len(), i, holes).min(i + room as usize);
        let span = &input[i..end];
        let (at, hole) = (self.cursor, in_hole(holes, self.cursor));
        self.cursor += span.len() as u64;
        let pending = self.pending.as_mut().expect("seeking");
        pending.held += span.len() as u64;
        if hole {
            pending.parts.push(Withheld::Zeros(span.len() as u64));
            pending.scan = Scan::default();
        } else {
            pending.parts.push(Withheld::Data(span.to_vec()));
            let start = pending.start;
            if let Some(found) = scan(&mut pending.scan, span, at).filter(|&f| f >= start + 2) {
                self.place(found, plan, out);
                return end;
            }
        }
        if pending.held >= LOOKAHEAD {
            self.fall_back("no Cluster within the lookahead", out);
        }
        end
    }

    /// Emits the Segment-level Void to the Cluster at `found`, the held bytes its payload.
    fn place(&mut self, found: u64, plan: &Plan, out: &mut dyn FnMut(&[u8])) {
        let pending = self.pending.take().expect("seeking");
        let span = found - pending.start;
        let Some(header) = void_header(span) else {
            self.pending = Some(pending);
            self.fall_back("a gap too short for a Void", out);
            return;
        };
        plan.place(pending.start, found);
        log::debug!("hole at {} rewritten as a {span}-byte Void to the Cluster at {found}", pending.start);
        self.emit(&header, out);
        let mut skip = header.len() as u64;
        for part in &pending.parts {
            skip = self.emit_part(part, skip, out);
        }
        // The rest of the last span, after the Cluster's start, is tracked from it.
        self.tracker.resync(found);
        let mut tail = Vec::new();
        let mut at = pending.start;
        for part in &pending.parts {
            let len = match part {
                Withheld::Zeros(n) => *n,
                Withheld::Data(d) => d.len() as u64,
            };
            if at + len > found
                && let Withheld::Data(d) = part
            {
                tail.extend_from_slice(&d[found.saturating_sub(at) as usize..]);
            }
            at += len;
        }
        self.tracker.advance(&tail);
        self.mode = Mode::Tracking;
    }

    /// Emits a held part past its first `skip` bytes; the bytes left to skip after it.
    fn emit_part(&mut self, part: &Withheld, skip: u64, out: &mut dyn FnMut(&[u8])) -> u64 {
        match part {
            Withheld::Data(d) if skip < d.len() as u64 => {
                self.emit(&d[skip as usize..], out);
                0
            }
            Withheld::Data(d) => skip - d.len() as u64,
            Withheld::Zeros(n) if skip < *n => {
                let mut left = n - skip;
                while left > 0 {
                    let take = left.min(ZEROS.len() as u64) as usize;
                    self.emit(&ZEROS[..take], out);
                    left -= take as u64;
                }
                0
            }
            Withheld::Zeros(n) => skip - n,
        }
    }

    /// Lets held bytes go out exactly as they came.
    fn abandon(&mut self, why: &str, out: &mut dyn FnMut(&[u8])) {
        let Some(pending) = self.pending.take() else { return };
        if pending.held > 0 {
            log::warn!("Void from {} abandoned ({why}): {} held bytes go out as they came", pending.start, pending.held);
        }
        for part in &pending.parts {
            self.emit_part(part, 0, out);
        }
    }
}

fn in_hole(holes: &[(u64, u64)], at: u64) -> bool {
    holes.iter().any(|&(a, b)| at >= a && at < b)
}

/// The nearest hole edge after `at`.
fn next_edge(holes: &[(u64, u64)], at: u64) -> Option<u64> {
    holes.iter().flat_map(|&(a, b)| [a, b]).filter(|&e| e > at).min()
}

/// The next validated Cluster start in what `state` carries and `span`, at `span_at`;
/// keeps a copied tail for a header straddling the next chunk.
fn scan(state: &mut Scan, span: &[u8], span_at: u64) -> Option<u64> {
    let carried = state.carry.len();
    let joined: Vec<u8>;
    let mut passes: Vec<(&[u8], u64, usize)> = Vec::new();
    if carried > 0 {
        joined = [&state.carry[..], &span[..span.len().min(SCAN_HEAD)]].concat();
        passes.push((&joined, state.carry_at, carried));
    }
    passes.push((span, span_at, span.len()));
    for (work, work_at, limit) in passes {
        let mut from = 0;
        while let Some(c) = memchr::memmem::find(&work[from..], &CLUSTER_MAGIC).map(|c| c + from) {
            if c >= limit {
                break;
            }
            match cluster_at(work, c) {
                Cluster::At => return Some(work_at + c as u64),
                Cluster::NeedMore => {
                    let at = work_at + c as u64;
                    state.carry = match at < span_at {
                        true => [&state.carry[(at - state.carry_at) as usize..], span].concat(),
                        false => span[(at - span_at) as usize..].to_vec(),
                    };
                    state.carry_at = at;
                    return None;
                }
                Cluster::Not => from = c + 1,
            }
        }
    }
    // A span shorter than the carry window keeps the old carry's tail too.
    let (src, src_at): (Cow<[u8]>, u64) = match carried > 0 && span.len() < SCAN_CARRY {
        true => (Cow::Owned([&state.carry[..], span].concat()), state.carry_at),
        false => (Cow::Borrowed(span), span_at),
    };
    let tail = src.len().min(SCAN_CARRY);
    state.carry = src[src.len() - tail..].to_vec();
    state.carry_at = src_at + (src.len() - tail) as u64;
    None
}
