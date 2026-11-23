use aiostreams_torrent::Metainfo;
use std::cmp::Reverse;
use std::fs;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};

/// Longest path component written, in bytes; filesystems allow 255.
const MAX_NAME: usize = 200;

/// Where a torrent's files go below a download folder: a one-file torrent's file under
/// its name, else a folder named for the torrent with the files' paths inside it.
#[derive(Debug, Clone)]
pub(crate) struct Layout {
    files: Vec<Span>,
    piece_length: u64,
    length: u64,
    /// A many-file torrent's own folder.
    folder: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub(crate) struct Span {
    pub path: PathBuf,
    pub offset: u64,
    pub length: u64,
    pub padding: bool,
}

/// The bytes of a piece that fall in one file.
pub(crate) struct Part<'a> {
    pub file: &'a Span,
    /// Where they start in the file.
    pub at: u64,
    /// Where they start in the piece.
    pub within: usize,
    pub len: usize,
}

impl Layout {
    pub fn new(meta: &Metainfo, root: &Path) -> Layout {
        let files = meta
            .files()
            .iter()
            .map(|f| {
                let mut path = root.join(safe(meta.name()));
                if !meta.is_single_file() {
                    path.extend(f.path().iter().map(|c| safe(c)));
                }
                Span {
                    path,
                    offset: f.offset(),
                    length: f.length(),
                    padding: f.is_padding(),
                }
            })
            .collect();
        Layout {
            files,
            piece_length: meta.piece_length() as u64,
            length: meta.length(),
            folder: (!meta.is_single_file()).then(|| root.join(safe(meta.name()))),
        }
    }

    pub fn piece_count(&self) -> u32 {
        self.length.div_ceil(self.piece_length) as u32
    }

    pub fn piece_size(&self, piece: u32) -> usize {
        let start = piece as u64 * self.piece_length;
        (self.length.min(start + self.piece_length) - start) as usize
    }

    pub fn files(&self) -> &[Span] {
        &self.files
    }

    pub fn parts(&self, piece: u32) -> Vec<Part<'_>> {
        let start = piece as u64 * self.piece_length;
        let end = start + self.piece_size(piece) as u64;
        self.files
            .iter()
            .filter(|f| f.length > 0 && f.offset < end && f.offset + f.length > start)
            .map(|f| {
                let from = start.max(f.offset);
                let to = end.min(f.offset + f.length);
                Part {
                    file: f,
                    at: from - f.offset,
                    within: (from - start) as usize,
                    len: (to - from) as usize,
                }
            })
            .collect()
    }

    /// The pieces holding some of the file's bytes.
    pub fn pieces_of(&self, file: &Span) -> Range<u32> {
        if file.length == 0 {
            return 0..0;
        }
        let first = file.offset / self.piece_length;
        let last = (file.offset + file.length - 1) / self.piece_length;
        first as u32..last as u32 + 1
    }

    /// Deletes the files, then the torrent's folders they leave empty.
    pub fn delete(&self) {
        for file in &self.files {
            if let Err(e) = fs::remove_file(&file.path)
                && e.kind() != io::ErrorKind::NotFound
            {
                log::warn!("could not delete {}: {e}", file.path.display());
            }
        }
        let Some(folder) = &self.folder else {
            return;
        };
        let mut dirs: Vec<&Path> = self
            .files
            .iter()
            .flat_map(|f| f.path.ancestors().skip(1))
            .filter(|d| d.starts_with(folder))
            .collect();
        dirs.sort_by_key(|d| Reverse(d.components().count()));
        dirs.dedup();
        for dir in dirs {
            let _ = fs::remove_dir(dir);
        }
    }
}

/// A name from a torrent as one path component every filesystem accepts, which can't
/// climb out of the download folder.
fn safe(name: &str) -> String {
    const RESERVED: &[&str] = &[
        "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
        "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    ];
    let mut out: String = name
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    if out.len() > MAX_NAME {
        let mut end = MAX_NAME;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
    }
    out.truncate(out.trim_end_matches([' ', '.']).len());
    let stem = out.split('.').next().unwrap_or("").to_ascii_uppercase();
    if out.is_empty() || RESERVED.contains(&stem.as_str()) {
        out.insert(0, '_');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_stay_inside_the_folder() {
        assert_eq!(safe(".."), "_");
        assert_eq!(safe("a/../b"), "a_.._b");
        assert_eq!(safe("con.txt"), "_con.txt");
        assert_eq!(safe("Movie: Part 2. "), "Movie_ Part 2");
    }

    #[test]
    fn a_piece_splits_across_the_files_it_spans() {
        let span = |offset, length| Span {
            path: PathBuf::new(),
            offset,
            length,
            padding: false,
        };
        let layout = Layout {
            files: vec![span(0, 5), span(5, 0), span(5, 10)],
            piece_length: 4,
            length: 15,
            folder: None,
        };
        let parts: Vec<(u64, usize, usize)> = layout
            .parts(1)
            .iter()
            .map(|p| (p.at, p.within, p.len))
            .collect();
        assert_eq!(parts, [(4, 0, 1), (0, 1, 3)]);
        assert_eq!(layout.piece_size(3), 3);
        assert_eq!(layout.pieces_of(&layout.files[2]), 1..4);
    }
}
