//! Where a file's bytes are among the posted files: one model for plain files, files in
//! archives, files in archives in archives, and stored encrypted files.

use crate::archive::Crypt;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Layout {
    /// Runs of posted files, in order.
    Pieces(Vec<Piece>),
    /// A stored encrypted file: AES-CBC over another layout's bytes.
    Decrypt(Box<Decrypt>),
    /// Runs of a layout that can't be flattened into posted files because it decrypts.
    Slice(Box<Layout>, Vec<Piece>),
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

impl Layout {
    pub fn posted(file: u32, size: u64) -> Layout {
        Layout::Pieces(vec![Piece {
            file,
            offset: 0,
            len: size,
            inferred: false,
        }])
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
        }
    }

    pub fn size(&self) -> u64 {
        match self {
            Layout::Pieces(pieces) | Layout::Slice(_, pieces) => pieces.iter().map(|p| p.len).sum(),
            Layout::Decrypt(d) => d.size,
        }
    }

    pub fn inferred(&self) -> bool {
        match self {
            Layout::Pieces(pieces) => pieces.iter().any(|p| p.inferred),
            Layout::Slice(parent, pieces) => parent.inferred() || pieces.iter().any(|p| p.inferred),
            Layout::Decrypt(d) => d.cipher.inferred(),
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
