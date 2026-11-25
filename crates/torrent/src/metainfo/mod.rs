mod info_hash;
mod magnet;
pub mod merkle;
mod source;

pub use info_hash::InfoHash;
pub use magnet::Magnet;
pub use source::Source;

use crate::Error;
use crate::action::Digest;
use crate::bencode::{self, Dict, Value};
use merkle::{LEAF, Node};
use sha1::{Digest as _, Sha1};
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
    pieces: u32,
    /// Empty for a pure v2 torrent, whose pieces are checked against its trees.
    hashes: Box<[[u8; 20]]>,
    /// SHA-256 of the info dictionary, for v2 and hybrid torrents.
    v2: Option<Node>,
    trees: Box<[Tree]>,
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

/// A pure v2 torrent's file, as a merkle tree over its blocks.
#[derive(Debug, Clone)]
pub(crate) struct Tree {
    pub root: Node,
    /// Its first piece in the torrent.
    pub first: u32,
    pub pieces: u32,
    pub length: u64,
    /// Its pieces' hashes, which only files longer than a piece have. A torrent from
    /// peers rather than a `.torrent` gets them from peers too.
    pub layer: Option<Arc<[Node]>>,
}

/// What a piece must hash to. A v2 piece's digest is the root over its first `len`
/// bytes, the rest being padding, with zero leaves up to `leaves`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Check {
    Sha1([u8; 20]),
    Merkle { root: Node, leaves: u32, len: u32 },
}

impl Check {
    pub fn matches(&self, digest: &Digest) -> bool {
        match (self, digest) {
            (Check::Sha1(want), Digest::Sha1(got)) => want == got,
            (Check::Merkle { root, .. }, Digest::Sha256(got)) => root == got,
            _ => false,
        }
    }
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
    /// The named file, else the video at `index`, else the only main video, else the stream
    /// waits for a choice from `Event::StreamFiles`. Indexes from elsewhere may count a
    /// pack's files differently, so the name comes first.
    Hint {
        name: Option<String>,
        index: Option<usize>,
    },
}

/// A video smaller than the largest divided by this is a sample or an extra.
const MAIN_VIDEO_DIVISOR: u64 = 10;

impl Metainfo {
    /// From a `.torrent` file.
    pub fn from_torrent(data: &[u8]) -> Result<Metainfo, Error> {
        let root = bencode::decode(data)?;
        let root = root.as_dict().ok_or(Error::Metainfo("not a dictionary"))?;
        let info = root
            .raw("info")
            .ok_or(Error::Metainfo("no info dictionary"))?;
        let mut meta = Metainfo::from_info(info)?;
        for (root, layer) in root
            .dict("piece layers")
            .map(Dict::iter)
            .into_iter()
            .flatten()
        {
            let (Ok(root), Some(layer)) = (Node::try_from(root), layer.as_bytes()) else {
                continue;
            };
            let layer: Arc<[Node]> = layer.as_chunks().0.into();
            if let Some(tree) = meta.trees.iter().position(|t| t.root == root)
                && meta.fits(tree, &layer)
            {
                meta.trees[tree].layer = Some(layer);
            }
        }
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
        let piece_length = piece_length as u32;
        let tree = dict
            .dict("file tree")
            .filter(|_| dict.int("meta version") == Some(2));
        let v2 = tree.map(|_| merkle::sha256(info));
        let (hashes, files, trees, single) = match (dict.bytes("pieces"), tree) {
            (Some(pieces), _) => {
                if pieces.len() % 20 != 0 {
                    return Err(Error::Metainfo("bad piece hashes"));
                }
                let hashes: Box<[[u8; 20]]> = pieces.as_chunks().0.into();
                let files = parse_files(dict, &name)?;
                (hashes, files, Box::default(), dict.list("files").is_none())
            }
            (None, Some(tree)) => {
                if !piece_length.is_power_of_two() || (piece_length as u64) < LEAF {
                    return Err(Error::Metainfo("bad piece length"));
                }
                let layout = parse_tree(tree, piece_length)?;
                (Box::default(), layout.files, layout.trees, layout.single)
            }
            (None, None) => return Err(Error::Metainfo("no piece hashes")),
        };
        let length = files.last().map_or(0, |f| f.offset + f.length);
        if length == 0 {
            return Err(Error::Metainfo("empty torrent"));
        }
        let pieces = length.div_ceil(piece_length as u64);
        if !hashes.is_empty() && pieces != hashes.len() as u64 {
            return Err(Error::Metainfo("piece count does not match the length"));
        }
        let info_hash = match (hashes.is_empty(), v2) {
            (true, Some(v2)) => InfoHash::new(v2[..20].try_into().unwrap()),
            _ => InfoHash::new(Sha1::digest(info).into()),
        };
        Ok(Metainfo {
            info_hash,
            info: info.into(),
            name,
            piece_length,
            pieces: u32::try_from(pieces).map_err(|_| Error::Metainfo("too many pieces"))?,
            hashes,
            v2,
            trees,
            files,
            single,
            length,
            private: dict.int("private") == Some(1),
            trackers: Vec::new(),
            web_seeds: Vec::new(),
        })
    }

    pub fn info_hash(&self) -> InfoHash {
        self.info_hash
    }

    /// Whether `hash` names this torrent: its info hash, or a hybrid's other one.
    pub fn matches(&self, hash: InfoHash) -> bool {
        hash == self.info_hash || self.v2.is_some_and(|v2| v2[..20] == hash.as_bytes()[..])
    }

    /// The same torrent, known by `hash`, one of those it matches.
    pub(crate) fn known_as(mut self, hash: InfoHash) -> Metainfo {
        self.info_hash = hash;
        self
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
        self.pieces
    }

    /// `None` while the piece's hash has yet to come from peers.
    pub(crate) fn piece_check(&self, piece: u32) -> Option<Check> {
        if let Some(hash) = self.hashes.get(piece as usize) {
            return Some(Check::Sha1(*hash));
        }
        let tree = &self.trees[self.tree_of(piece)?];
        let start = (piece - tree.first) as u64 * self.piece_length as u64;
        let len = (tree.length - start).min(self.piece_length as u64) as u32;
        if tree.pieces == 1 {
            let leaves = tree.length.div_ceil(LEAF).next_power_of_two() as u32;
            let root = tree.root;
            return Some(Check::Merkle { root, leaves, len });
        }
        let root = *tree.layer.as_ref()?.get((piece - tree.first) as usize)?;
        let leaves = (self.piece_length as u64 / LEAF) as u32;
        Some(Check::Merkle { root, leaves, len })
    }

    pub(crate) fn trees(&self) -> &[Tree] {
        &self.trees
    }

    pub(crate) fn tree_of(&self, piece: u32) -> Option<usize> {
        let i = self.trees.partition_point(|t| t.first + t.pieces <= piece);
        (i < self.trees.len() && self.trees[i].first <= piece).then_some(i)
    }

    /// The hash a piece layer is padded with: the root over a piece of zero leaves.
    pub(crate) fn layer_pad(&self) -> Node {
        merkle::zeros((self.piece_length as u64 / LEAF).trailing_zeros())
    }

    /// Whether `layer` leads to the tree's root.
    pub(crate) fn fits(&self, tree: usize, layer: &[Node]) -> bool {
        let t = &self.trees[tree];
        let width = (t.pieces as usize).next_power_of_two();
        t.pieces > 1
            && layer.len() == t.pieces as usize
            && merkle::root(layer, width, self.layer_pad()) == t.root
    }

    pub(crate) fn with_layer(&self, tree: usize, layer: Arc<[Node]>) -> Metainfo {
        let mut meta = self.clone();
        meta.trees[tree].layer = Some(layer);
        meta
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
        match choice {
            FileChoice::Index(i) => self.at(*i),
            FileChoice::Name(name) => self.named(name),
            FileChoice::Largest => self.largest(),
            FileChoice::Hint { name, index } => name
                .as_deref()
                .and_then(|name| self.named(name))
                .or_else(|| index.and_then(|i| self.at(i)).filter(|i| self.files[*i].is_video()))
                .or_else(|| match self.main_videos().as_slice() {
                    [only] => Some(*only),
                    [] => self.largest(),
                    _ => None,
                }),
        }
    }

    pub fn main_videos(&self) -> Vec<usize> {
        let videos = || self.real().filter(|(_, f)| f.is_video());
        let largest = videos().map(|(_, f)| f.length).max().unwrap_or(0);
        videos()
            .filter(|(_, f)| f.length * MAIN_VIDEO_DIVISOR >= largest)
            .map(|(i, _)| i)
            .collect()
    }

    fn real(&self) -> impl Iterator<Item = (usize, &File)> {
        self.files.iter().enumerate().filter(|(_, f)| !f.padding)
    }

    fn at(&self, index: usize) -> Option<usize> {
        self.files.get(index).filter(|f| !f.padding).map(|_| index)
    }

    fn named(&self, name: &str) -> Option<usize> {
        let exact = |f: &File| f.name() == name || f.path().join("/") == name;
        let loose = |f: &File| f.name().eq_ignore_ascii_case(name);
        self.real()
            .find(|(_, f)| exact(f))
            .or_else(|| self.real().find(|(_, f)| loose(f)))
            .map(|(i, _)| i)
    }

    fn largest(&self) -> Option<usize> {
        self.real()
            .filter(|(_, f)| f.is_video())
            .max_by_key(|(_, f)| f.length)
            .or_else(|| self.real().max_by_key(|(_, f)| f.length))
            .map(|(i, _)| i)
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
            let mut layers: Vec<(&Node, &[Node])> = self
                .trees
                .iter()
                .filter_map(|t| Some((&t.root, &**t.layer.as_ref()?)))
                .collect();
            if !layers.is_empty() {
                layers.sort();
                d.dict("piece layers", |l| {
                    for (root, layer) in layers {
                        l.bytes(root, layer.as_flattened());
                    }
                });
            }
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

struct Layout {
    files: Box<[File]>,
    trees: Box<[Tree]>,
    single: bool,
}

/// A v2 file tree's files in order, each padded to the next piece but the last.
fn parse_tree(tree: &Dict<'_>, piece_length: u32) -> Result<Layout, Error> {
    let mut found = Vec::new();
    walk(tree, &mut Vec::new(), &mut found)?;
    let single = matches!(&found[..], [f] if f.path.len() == 1);
    let last = found.iter().rposition(|f| f.length > 0);
    let (mut files, mut trees, mut offset) = (Vec::new(), Vec::new(), 0u64);
    let piece_length = piece_length as u64;
    for (i, Found { path, length, root }) in found.into_iter().enumerate() {
        files.push(File {
            path: path.into(),
            offset,
            length,
            padding: false,
        });
        if length == 0 {
            continue;
        }
        let root = root.ok_or(Error::Metainfo("file without a pieces root"))?;
        trees.push(Tree {
            root,
            first: u32::try_from(offset / piece_length)
                .map_err(|_| Error::Metainfo("too many pieces"))?,
            pieces: u32::try_from(length.div_ceil(piece_length))
                .map_err(|_| Error::Metainfo("too many pieces"))?,
            length,
            layer: None,
        });
        offset = offset
            .checked_add(length)
            .ok_or(Error::Metainfo("length overflow"))?;
        let pad = (piece_length - length % piece_length) % piece_length;
        if pad > 0 && Some(i) != last {
            let path = [".pad".to_string(), pad.to_string()];
            files.push(File {
                path: path.into(),
                offset,
                length: pad,
                padding: true,
            });
            offset += pad;
        }
    }
    if files.is_empty() {
        return Err(Error::Metainfo("no files"));
    }
    Ok(Layout {
        files: files.into(),
        trees: trees.into(),
        single,
    })
}

struct Found {
    path: Vec<String>,
    length: u64,
    root: Option<Node>,
}

/// A dictionary holding `""` is a file, with its length and pieces root under it.
fn walk(dir: &Dict<'_>, path: &mut Vec<String>, out: &mut Vec<Found>) -> Result<(), Error> {
    const MAX_DEPTH: usize = 64;
    if path.len() >= MAX_DEPTH {
        return Err(Error::Metainfo("file tree too deep"));
    }
    for (name, node) in dir.iter() {
        let node = node.as_dict().ok_or(Error::Metainfo("bad file tree"))?;
        if name.is_empty() {
            return Err(Error::Metainfo("bad file tree"));
        }
        path.push(String::from_utf8_lossy(name).into_owned());
        match node.dict("").filter(|f| f.int("length").is_some()) {
            Some(file) => {
                let length = file
                    .int("length")
                    .filter(|l| *l >= 0)
                    .ok_or(Error::Metainfo("bad file length"))? as u64;
                let root = file.bytes("pieces root").and_then(|r| r.try_into().ok());
                out.push(Found {
                    path: path.clone(),
                    length,
                    root,
                });
            }
            None => walk(node, path, out)?,
        }
        path.pop();
    }
    Ok(())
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
        let hint = |name: Option<&str>, index| FileChoice::Hint {
            name: name.map(String::from),
            index,
        };
        assert_eq!(m.choose(&hint(Some("Show.S01"), Some(3))), Some(3));
        assert_eq!(m.choose(&hint(None, Some(0))), Some(2));
        let pack = torrent(&[("S01E01.mkv", 400_000), ("S01E02.mkv", 410_000)], 16384);
        let pack = Metainfo::from_torrent(&pack).unwrap();
        assert_eq!(pack.choose(&hint(None, None)), None);
        assert_eq!(pack.main_videos(), [0, 1]);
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
