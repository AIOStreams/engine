mod info_hash;
mod magnet;
mod source;

pub use info_hash::InfoHash;
pub use magnet::Magnet;
pub use source::Source;

use crate::Error;
use crate::bencode::{self, Dict, Value};
use sha1::{Digest, Sha1};
use std::ops::Range;
use std::sync::Arc;

const MAX_PIECE_LENGTH: u64 = 1 << 28;

/// A torrent's info dictionary, parsed, with the trackers its `.torrent` named.
#[derive(Debug, Clone)]
pub struct Metainfo {
    info_hash: InfoHash,
    info: Arc<[u8]>,
    name: String,
    piece_length: u32,
    hashes: Box<[[u8; 20]]>,
    files: Box<[File]>,
    single: bool,
    length: u64,
    private: bool,
    trackers: Vec<String>,
    web_seeds: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct File {
    path: Box<[String]>,
    offset: u64,
    length: u64,
    padding: bool,
}

/// Which file of a torrent to stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileChoice {
    /// Its place in the torrent's file list, padding files included.
    Index(usize),
    /// Its name or full path.
    Name(String),
    /// The largest video file, else the largest file.
    Largest,
}

impl Metainfo {
    /// From a `.torrent` file.
    pub fn from_torrent(data: &[u8]) -> Result<Metainfo, Error> {
        let root = bencode::decode(data)?;
        let root = root.as_dict().ok_or(Error::Metainfo("not a dictionary"))?;
        let info = root
            .raw("info")
            .ok_or(Error::Metainfo("no info dictionary"))?;
        let mut meta = Metainfo::from_info(info)?;
        let mut trackers = Vec::new();
        if let Some(url) = root.str("announce") {
            trackers.push(url.to_string());
        }
        for tier in root.list("announce-list").unwrap_or_default() {
            for url in tier.as_list().unwrap_or_default() {
                if let Some(url) = url.as_str()
                    && !trackers.iter().any(|t| t == url)
                {
                    trackers.push(url.to_string());
                }
            }
        }
        meta.trackers = trackers;
        meta.web_seeds = match root.get("url-list") {
            Some(Value::Bytes(_)) => root
                .str("url-list")
                .map(str::to_string)
                .into_iter()
                .collect(),
            Some(Value::List(urls)) => urls
                .iter()
                .filter_map(|u| u.as_str())
                .map(str::to_string)
                .collect(),
            _ => Vec::new(),
        };
        Ok(meta)
    }

    /// From the bencoded info dictionary alone, as peers send it.
    pub fn from_info(info: &[u8]) -> Result<Metainfo, Error> {
        let value = bencode::decode(info)?;
        let dict = value
            .as_dict()
            .ok_or(Error::Metainfo("info is not a dictionary"))?;
        let name = text(dict, "name").ok_or(Error::Metainfo("no name"))?;
        let piece_length = dict
            .int("piece length")
            .ok_or(Error::Metainfo("no piece length"))?;
        if piece_length <= 0 || piece_length as u64 > MAX_PIECE_LENGTH {
            return Err(Error::Metainfo("bad piece length"));
        }
        let pieces = dict
            .bytes("pieces")
            .ok_or(Error::Metainfo("no v1 piece hashes"))?;
        if pieces.len() % 20 != 0 {
            return Err(Error::Metainfo("bad piece hashes"));
        }
        let hashes: Box<[[u8; 20]]> = pieces
            .chunks_exact(20)
            .map(|c| c.try_into().unwrap())
            .collect();
        let files = parse_files(dict, &name)?;
        let length = files.last().map_or(0, |f| f.offset + f.length);
        if length == 0 {
            return Err(Error::Metainfo("empty torrent"));
        }
        if length.div_ceil(piece_length as u64) != hashes.len() as u64 {
            return Err(Error::Metainfo("piece count does not match the length"));
        }
        Ok(Metainfo {
            info_hash: InfoHash::new(Sha1::digest(info).into()),
            info: info.into(),
            name,
            piece_length: piece_length as u32,
            hashes,
            files,
            single: dict.list("files").is_none(),
            length,
            private: dict.int("private") == Some(1),
            trackers: Vec::new(),
            web_seeds: Vec::new(),
        })
    }

    pub fn info_hash(&self) -> InfoHash {
        self.info_hash
    }

    /// The info dictionary as it was encoded.
    pub fn info_bytes(&self) -> &[u8] {
        &self.info
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn piece_length(&self) -> u32 {
        self.piece_length
    }

    pub fn piece_count(&self) -> u32 {
        self.hashes.len() as u32
    }

    pub fn piece_hash(&self, piece: u32) -> &[u8; 20] {
        &self.hashes[piece as usize]
    }

    pub fn piece_offset(&self, piece: u32) -> u64 {
        piece as u64 * self.piece_length as u64
    }

    pub fn piece_size(&self, piece: u32) -> u32 {
        (self.length - self.piece_offset(piece)).min(self.piece_length as u64) as u32
    }

    /// The piece holding the byte at `offset` of the torrent.
    pub fn piece_at(&self, offset: u64) -> u32 {
        (offset / self.piece_length as u64) as u32
    }

    /// Pieces overlapping `[start, end)` of the torrent.
    pub fn pieces_in(&self, start: u64, end: u64) -> Range<u32> {
        if end <= start {
            return 0..0;
        }
        self.piece_at(start)..self.piece_at(end - 1) + 1
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    /// A one-file torrent's name is its file's; otherwise it names the folder holding the files.
    pub fn is_single_file(&self) -> bool {
        self.single
    }

    pub fn files(&self) -> &[File] {
        &self.files
    }

    pub fn is_private(&self) -> bool {
        self.private
    }

    pub fn trackers(&self) -> &[String] {
        &self.trackers
    }

    pub fn web_seeds(&self) -> &[String] {
        &self.web_seeds
    }

    pub fn choose(&self, choice: &FileChoice) -> Option<usize> {
        let files = &self.files;
        match choice {
            FileChoice::Index(i) => files.get(*i).filter(|f| !f.padding).map(|_| *i),
            FileChoice::Name(name) => {
                let exact = |f: &File| f.name() == name || f.path().join("/") == *name;
                let loose = |f: &File| f.name().eq_ignore_ascii_case(name);
                let real = || files.iter().enumerate().filter(|(_, f)| !f.padding);
                real()
                    .find(|(_, f)| exact(f))
                    .or_else(|| real().find(|(_, f)| loose(f)))
                    .map(|(i, _)| i)
            }
            FileChoice::Largest => {
                let real = || files.iter().enumerate().filter(|(_, f)| !f.padding);
                real()
                    .filter(|(_, f)| f.is_video())
                    .max_by_key(|(_, f)| f.length)
                    .or_else(|| real().max_by_key(|(_, f)| f.length))
                    .map(|(i, _)| i)
            }
        }
    }

    /// A `.torrent` file for it, with its trackers.
    pub fn to_torrent(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.info.len() + 256);
        bencode::write_dict(&mut out, |d| {
            if let Some(first) = self.trackers.first() {
                d.bytes("announce", first.as_bytes());
            }
            if self.trackers.len() > 1 {
                d.list("announce-list", |l| {
                    for url in &self.trackers {
                        l.list(|tier| {
                            tier.bytes(url.as_bytes());
                        });
                    }
                });
            }
            d.raw("info", &self.info);
            if !self.web_seeds.is_empty() {
                d.list("url-list", |l| {
                    for url in &self.web_seeds {
                        l.bytes(url.as_bytes());
                    }
                });
            }
        });
        out
    }
}

impl File {
    /// The path below the torrent's name; a one-file torrent's path is its name.
    pub fn path(&self) -> &[String] {
        &self.path
    }

    pub fn name(&self) -> &str {
        self.path.last().map_or("", String::as_str)
    }

    /// Where the file starts in the torrent.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn is_padding(&self) -> bool {
        self.padding
    }

    pub fn is_video(&self) -> bool {
        const VIDEO: &[&str] = &[
            "mkv", "mp4", "m4v", "avi", "mov", "webm", "ts", "m2ts", "mts", "wmv", "flv", "mpg",
            "mpeg", "ogv",
        ];
        let name = self.name();
        name.rsplit_once('.')
            .is_some_and(|(_, ext)| VIDEO.iter().any(|v| ext.eq_ignore_ascii_case(v)))
    }
}

/// A `.utf-8` variant wins over the plain key.
fn text(dict: &Dict<'_>, key: &str) -> Option<String> {
    let bytes = dict
        .bytes(&format!("{key}.utf-8"))
        .or_else(|| dict.bytes(key))?;
    Some(String::from_utf8_lossy(bytes).into_owned())
}

fn parse_files(info: &Dict<'_>, name: &str) -> Result<Box<[File]>, Error> {
    let Some(list) = info.list("files") else {
        let length = info.int("length").ok_or(Error::Metainfo("no length"))?;
        if length < 0 {
            return Err(Error::Metainfo("negative length"));
        }
        return Ok(Box::new([File {
            path: Box::new([name.to_string()]),
            offset: 0,
            length: length as u64,
            padding: false,
        }]));
    };
    let mut files = Vec::with_capacity(list.len());
    let mut offset = 0u64;
    for entry in list {
        let entry = entry.as_dict().ok_or(Error::Metainfo("bad file entry"))?;
        let length = entry
            .int("length")
            .filter(|l| *l >= 0)
            .ok_or(Error::Metainfo("bad file length"))? as u64;
        let path = entry
            .list("path.utf-8")
            .or_else(|| entry.list("path"))
            .ok_or(Error::Metainfo("file without a path"))?;
        let path: Box<[String]> = path
            .iter()
            .filter_map(|p| p.as_bytes())
            .map(|p| String::from_utf8_lossy(p).into_owned())
            .collect();
        if path.is_empty() {
            return Err(Error::Metainfo("empty file path"));
        }
        let padding = entry.bytes("attr").is_some_and(|a| a.contains(&b'p'))
            || path
                .last()
                .is_some_and(|p| p.starts_with("_____padding_file_"));
        files.push(File {
            path,
            offset,
            length,
            padding,
        });
        offset = offset
            .checked_add(length)
            .ok_or(Error::Metainfo("length overflow"))?;
    }
    if files.is_empty() {
        return Err(Error::Metainfo("no files"));
    }
    Ok(files.into())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A torrent of `files` (name, length) with zeroed piece hashes.
    pub(crate) fn torrent(files: &[(&str, u64)], piece_length: u32) -> Vec<u8> {
        let total: u64 = files.iter().map(|f| f.1).sum();
        let pieces = vec![0u8; total.div_ceil(piece_length as u64) as usize * 20];
        let mut out = Vec::new();
        bencode::write_dict(&mut out, |d| {
            d.bytes("announce", b"udp://tracker.example:80");
            d.dict("info", |info| {
                if files.len() == 1 {
                    info.int("length", files[0].1 as i64);
                } else {
                    info.list("files", |l| {
                        for (name, len) in files {
                            l.dict(|f| {
                                if name.starts_with("pad") {
                                    f.bytes("attr", b"p");
                                }
                                f.int("length", *len as i64).list("path", |p| {
                                    for part in name.split('/') {
                                        p.bytes(part.as_bytes());
                                    }
                                });
                            });
                        }
                    });
                }
                info.bytes("name", b"Show")
                    .int("piece length", piece_length as i64)
                    .bytes("pieces", &pieces);
            });
        });
        out
    }

    #[test]
    fn parses_a_multi_file_torrent() {
        let data = torrent(
            &[("Season 1/a.mkv", 100_000), ("pad1", 31_072), ("b.nfo", 50)],
            32768,
        );
        let m = Metainfo::from_torrent(&data).unwrap();
        assert_eq!(m.name(), "Show");
        assert_eq!(m.length(), 131_122);
        assert_eq!(m.piece_count(), 5);
        assert_eq!(m.piece_size(4), 131_122 - 4 * 32768);
        assert_eq!(m.files()[0].path(), ["Season 1", "a.mkv"]);
        assert!(m.files()[1].is_padding());
        assert_eq!(m.files()[2].offset(), 131_072);
        assert_eq!(m.trackers(), ["udp://tracker.example:80"]);
        assert_eq!(m.pieces_in(32768, 65537), 1..3);
        assert_eq!(m.pieces_in(5, 5), 0..0);
        let again = Metainfo::from_torrent(&m.to_torrent()).unwrap();
        assert_eq!(again.info_hash(), m.info_hash());
    }

    #[test]
    fn chooses_files() {
        let data = torrent(
            &[
                ("a.nfo", 900_000),
                ("pad", 100),
                ("Movie.MKV", 500_000),
                ("sample.mp4", 1000),
            ],
            16384,
        );
        let m = Metainfo::from_torrent(&data).unwrap();
        assert_eq!(m.choose(&FileChoice::Largest), Some(2));
        assert_eq!(m.choose(&FileChoice::Index(3)), Some(3));
        assert_eq!(m.choose(&FileChoice::Index(1)), None);
        assert_eq!(m.choose(&FileChoice::Index(9)), None);
        assert_eq!(m.choose(&FileChoice::Name("movie.mkv".into())), Some(2));
        assert_eq!(m.choose(&FileChoice::Name("Show/x".into())), None);
    }

    #[test]
    fn rejects_inconsistent_info() {
        let mut bad = Vec::new();
        bencode::write_dict(&mut bad, |d| {
            d.int("length", 100)
                .bytes("name", b"x")
                .int("piece length", 16)
                .bytes("pieces", &[0; 40]);
        });
        assert_eq!(
            Metainfo::from_info(&bad).unwrap_err(),
            Error::Metainfo("piece count does not match the length")
        );
        assert!(Metainfo::from_torrent(b"d4:infoi1ee").is_err());
    }
}
