//! Following a Matroska file's element structure through the bytes served.

use super::*;
use super::vint::descends;

pub(super) enum Cluster {
    At,
    Not,
    NeedMore,
}

/// Whether a Cluster starts at `pos`: its id, a sane known size, then a Timestamp, or
/// a 4-byte CRC-32 and then a Timestamp, as some muxers write.
pub(super) fn cluster_at(buf: &[u8], pos: usize) -> Cluster {
    let (id, id_len) = match read_id(buf, pos) {
        Vint::Ok(id, len) => (id, len),
        Vint::Short => return Cluster::NeedMore,
        Vint::Bad => return Cluster::Not,
    };
    if id != CLUSTER {
        return Cluster::Not;
    }
    let size_len = match read_size(buf, pos + id_len) {
        Vint::Ok((size, false), len) if size > 0 && size <= MAX_CLUSTER => len,
        Vint::Ok(..) | Vint::Bad => return Cluster::Not,
        Vint::Short => return Cluster::NeedMore,
    };
    let child = pos + id_len + size_len;
    match read_id(buf, child) {
        Vint::Ok(TIMESTAMP, _) => Cluster::At,
        Vint::Ok(CRC32, len) => match read_size(buf, child + len) {
            Vint::Ok((4, false), crc_len) => match read_id(buf, child + len + crc_len + 4) {
                Vint::Ok(TIMESTAMP, _) => Cluster::At,
                Vint::Short => Cluster::NeedMore,
                _ => Cluster::Not,
            },
            Vint::Short => Cluster::NeedMore,
            Vint::Ok(..) | Vint::Bad => Cluster::Not,
        },
        Vint::Short => Cluster::NeedMore,
        _ => Cluster::Not,
    }
}

/// An open master element; `end` is unknown for an unknown-size master.
#[derive(Debug, Clone, Copy)]
pub(super) struct Frame {
    pub(super) id: u32,
    pub(super) end: Option<u64>,
}

pub(super) enum Position {
    Boundary,
    InHeader,
    InLeaf { id: u32, payload: u64, end: u64 },
    OpenEnded,
    Lost,
}

/// Follows a Matroska file's element headers through the bytes served, skipping leaf
/// payloads by size, so the rewriter can ask what encloses a byte and where it ends.
pub(super) struct Tracker {
    size: u64,
    pos: u64,
    synced: bool,
    pub(super) lost: Option<String>,
    pub(super) stack: Vec<Frame>,
    leaf: Option<(u32, u64, u64)>,
    /// A header cut by the end of a chunk.
    carry: Vec<u8>,
}

impl Tracker {
    pub(super) fn new(size: u64) -> Tracker {
        Tracker {
            size,
            pos: 0,
            synced: false,
            lost: None,
            stack: Vec::new(),
            leaf: None,
            carry: Vec::new(),
        }
    }

    fn tracking(&self) -> bool {
        self.synced && self.lost.is_none()
    }

    pub(super) fn advance(&mut self, buf: &[u8]) {
        if !self.tracking() || buf.is_empty() {
            self.pos += buf.len() as u64;
            return;
        }
        let carried = self.carry.len() as u64;
        let work: Cow<[u8]> = match carried {
            0 => Cow::Borrowed(buf),
            _ => Cow::Owned([std::mem::take(&mut self.carry).as_slice(), buf].concat()),
        };
        let base = self.pos - carried;
        let mut i = 0;
        while i < work.len() {
            if let Some((_, _, end)) = self.leaf {
                let left = end - (base + i as u64);
                if left > (work.len() - i) as u64 {
                    i = work.len();
                    break;
                }
                i += left as usize;
                self.leaf = None;
                self.pop_done(base + i as u64);
                continue;
            }
            self.pop_done(base + i as u64);
            if work.len() - i < MAX_HEADER && !header_fits(&work, i) {
                self.carry = work[i..].to_vec();
                i = work.len();
                break;
            }
            let (id, id_len) = match read_id(&work, i) {
                Vint::Ok(id, len) => (id, len),
                _ => {
                    self.lose("bad element id", &work, i, base, None);
                    break;
                }
            };
            let ((size, unknown), size_len) = match read_size(&work, i + id_len) {
                Vint::Ok(size, len) => (size, len),
                _ => {
                    self.lose("bad element size", &work, i, base, Some(id));
                    break;
                }
            };
            let header = id_len + size_len;
            let payload = base + (i + header) as u64;
            if unknown {
                if id == SEGMENT || descends(id) {
                    let end = (id == SEGMENT).then_some(self.size);
                    self.stack.push(Frame { id, end });
                    i += header;
                    continue;
                }
                self.lose("unknown-size leaf", &work, i, base, Some(id));
                break;
            }
            let end = payload + size;
            if self.stack.last().and_then(|f| f.end).is_some_and(|parent| end > parent) {
                self.lose("element runs past its parent", &work, i, base, Some(id));
                break;
            }
            if descends(id) {
                // A Cluster closes an unknown-size one before it.
                if id == CLUSTER && self.stack.last().is_some_and(|f| f.id == CLUSTER && f.end.is_none()) {
                    self.stack.pop();
                }
                self.stack.push(Frame { id, end: Some(end) });
                i += header;
                continue;
            }
            i += header;
            self.leaf = Some((id, payload, end));
        }
        self.pos = base + i as u64;
    }

    fn lose(&mut self, why: &str, work: &[u8], i: usize, base: u64, id: Option<u32>) {
        if self.lost.is_some() {
            return;
        }
        let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        let stack: Vec<String> = self.stack.iter().map(|f| format!("{:x}..{:?}", f.id, f.end)).collect();
        self.lost = Some(format!(
            "{why} at {}{} under [{}]: {} | {}",
            base + i as u64,
            id.map(|id| format!(" (id {id:x})")).unwrap_or_default(),
            stack.join(", "),
            hex(&work[i.saturating_sub(16)..i]),
            hex(&work[i..(i + 48).min(work.len())]),
        ));
    }

    fn pop_done(&mut self, at: u64) {
        while self.stack.last().and_then(|f| f.end).is_some_and(|end| at >= end) {
            self.stack.pop();
        }
    }

    /// What the next byte is part of.
    pub(super) fn position(&mut self) -> Position {
        if !self.tracking() {
            return Position::Lost;
        }
        if !self.carry.is_empty() {
            return Position::InHeader;
        }
        self.pop_done(self.pos);
        if self.stack.last().is_some_and(|f| f.end.is_none()) {
            return Position::OpenEnded;
        }
        match self.leaf {
            Some((id, payload, end)) if end > self.pos => Position::InLeaf { id, payload, end },
            Some(_) => {
                // A leaf ending here: its end is a boundary.
                self.leaf = None;
                self.pop_done(self.pos);
                Position::Boundary
            }
            None => Position::Boundary,
        }
    }

    pub(super) fn innermost(&mut self) -> Option<Frame> {
        self.pop_done(self.pos);
        self.stack.last().copied()
    }

    /// Tracks again from a validated Cluster start, under a Segment to the end of the file.
    pub(super) fn resync(&mut self, at: u64) {
        self.pos = at;
        self.synced = true;
        self.lost = None;
        self.leaf = None;
        self.carry.clear();
        self.stack = vec![Frame {
            id: SEGMENT,
            end: Some(self.size),
        }];
    }
}

/// Whether a whole element header starts at `work[i]`.
pub(super) fn header_fits(work: &[u8], i: usize) -> bool {
    let Some(id_len) = vint_len(work[i], 4) else { return false };
    let Some(&first) = work.get(i + id_len) else { return false };
    vint_len(first, 8).is_some_and(|size_len| i + id_len + size_len <= work.len())
}

