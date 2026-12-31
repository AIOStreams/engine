//! Where a file's bytes are among the posted files: one model for plain files, files in
//! archives, files in archives in archives, and stored encrypted files.

use crate::archive::Crypt;
use crate::archive::crypto::Keys;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Layout {
    /// Runs of posted files, in order.
    Pieces(Vec<Piece>),
    /// A stored encrypted file: AES-CBC over another layout's bytes.
    Decrypt(Box<Decrypt>),
    /// Runs of a layout that can't be flattened into posted files because it decrypts.
    Slice(Box<Layout>, Vec<Piece>),
    /// Layouts read one after another: runs of volumes that each decrypt on their own.
    Join(Vec<Layout>),
}

/// A run of bytes: of a posted file in `Pieces`, of the parent layout in `Slice`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Piece {
    pub file: u32,
    pub offset: u64,
    pub len: u64,
    /// Placed by the geometry around it rather than read from its own volume's header;
    /// checked before its bytes are served.
    pub inferred: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decrypt {
    pub cipher: Layout,
    pub crypt: Crypt,
    /// The plaintext file's size.
    pub size: u64,
}

/// Posted files read in place of others: each pair's second wherever a layout reads its
/// first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Moves(Vec<(u32, u32)>);

impl Moves {
    pub fn new(pairs: impl IntoIterator<Item = (u32, u32)>) -> Moves {
        let mut pairs: Vec<(u32, u32)> = pairs.into_iter().filter(|(from, to)| from != to).collect();
        pairs.sort_unstable();
        Moves(pairs)
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn to(&self, file: u32) -> u32 {
        self.0.binary_search_by_key(&file, |&(from, _)| from).map_or(file, |i| self.0[i].1)
    }

    /// These, then `next` over the files they read.
    pub fn then(&mut self, next: &Moves) {
        let mine: Vec<(u32, u32)> = self.0.iter().map(|&(from, to)| (from, next.to(to))).collect();
        let theirs = next.0.iter().copied().filter(|&(from, _)| self.to(from) == from);
        let all: Vec<(u32, u32)> = mine.into_iter().chain(theirs).collect();
        *self = Moves::new(all);
    }
}

impl Layout {
    pub fn posted(file: u32, size: u64) -> Layout {
        Layout::Pieces(vec![Piece {
            file,
            offset: 0,
            len: size,
            inferred: false,
        }])
    }

    /// Layouts read one after another, as one: posted runs stay `Pieces`, and parts that
    /// decrypt make a `Join`.
    pub fn joined(mut parts: Vec<Layout>) -> Layout {
        if parts.iter().all(|p| matches!(p, Layout::Pieces(_))) {
            let pieces = parts.into_iter().flat_map(|p| if let Layout::Pieces(p) = p { p } else { Vec::new() });
            return Layout::Pieces(pieces.collect());
        }
        match parts.len() {
            1 => parts.remove(0),
            _ => Layout::Join(parts),
        }
    }

    /// The posted files its bytes come from.
    pub fn files(&self) -> Vec<u32> {
        let mut out = Vec::new();
        self.collect_files(&mut out);
        out.sort_unstable();
        out.dedup();
        out
    }

    fn collect_files(&self, out: &mut Vec<u32>) {
        match self {
            Layout::Pieces(pieces) => out.extend(pieces.iter().map(|p| p.file)),
            Layout::Decrypt(d) => d.cipher.collect_files(out),
            Layout::Slice(parent, _) => parent.collect_files(out),
            Layout::Join(parts) => parts.iter().for_each(|part| part.collect_files(out)),
        }
    }

    pub fn size(&self) -> u64 {
        match self {
            Layout::Pieces(pieces) | Layout::Slice(_, pieces) => pieces.iter().map(|p| p.len).sum(),
            Layout::Decrypt(d) => d.size,
            Layout::Join(parts) => parts.iter().map(Layout::size).sum(),
        }
    }

    pub fn inferred(&self) -> bool {
        match self {
            Layout::Pieces(pieces) => pieces.iter().any(|p| p.inferred),
            Layout::Slice(parent, pieces) => parent.inferred() || pieces.iter().any(|p| p.inferred),
            Layout::Decrypt(d) => d.cipher.inferred(),
            Layout::Join(parts) => parts.iter().any(Layout::inferred),
        }
    }

    pub fn move_files(&mut self, moves: &Moves) {
        match self {
            Layout::Pieces(pieces) => pieces.iter_mut().for_each(|p| p.file = moves.to(p.file)),
            Layout::Decrypt(d) => d.cipher.move_files(moves),
            Layout::Slice(parent, _) => parent.move_files(moves),
            Layout::Join(parts) => parts.iter_mut().for_each(|part| part.move_files(moves)),
        }
    }

    pub fn unlocks(&self, keys: &Keys) -> bool {
        match self {
            Layout::Pieces(_) => true,
            Layout::Slice(parent, _) => parent.unlocks(keys),
            Layout::Decrypt(d) => d.crypt.check(keys).is_ok() && d.cipher.unlocks(keys),
            Layout::Join(parts) => parts.iter().all(|p| p.unlocks(keys)),
        }
    }

    /// The runs `(offset, len)` of this layout's bytes as a layout of their own.
    pub fn slice(&self, runs: &[Piece]) -> Layout {
        let Layout::Pieces(pieces) = self else {
            return Layout::Slice(Box::new(self.clone()), runs.to_vec());
        };
        let mut out = Vec::new();
        for run in runs {
            let mut at = run.offset;
            let end = run.offset + run.len;
            let mut base = 0;
            for p in pieces {
                let p_end = base + p.len;
                if at < p_end && at < end {
                    let from = at - base;
                    let take = (p_end.min(end)) - at;
                    let piece = Piece {
                        file: p.file,
                        offset: p.offset + from,
                        len: take,
                        inferred: p.inferred || run.inferred,
                    };
                    match out.last_mut() {
                        Some(Piece { file, offset, len, inferred })
                            if *file == piece.file && *offset + *len == piece.offset && *inferred == piece.inferred =>
                        {
                            *len += take
                        }
                        _ => out.push(piece),
                    }
                    at += take;
                }
                base = p_end;
                if at >= end {
                    break;
                }
            }
        }
        Layout::Pieces(out)
    }
}

/// Where `[start, end)` meets consecutive spans of `lens` bytes: each span's index, and
/// the offset and length within it.
pub(crate) fn overlaps(lens: impl IntoIterator<Item = u64>, start: u64, end: u64) -> impl Iterator<Item = (usize, u64, u64)> {
    let mut lens = lens.into_iter().enumerate();
    let mut base = 0;
    std::iter::from_fn(move || {
        while base < end {
            let (i, len) = lens.next()?;
            let (lo, hi) = (base, base + len);
            base = hi;
            if start < hi {
                let from = start.max(lo);
                return Some((i, from - lo, end.min(hi) - from));
            }
        }
        None
    })
}
