//! NZBs: the strict parse, the file and segment model, and the content hash that names a
//! release.

mod obfuscation;
mod scan;
pub mod subject;

pub use obfuscation::is_probably_obfuscated;

use scan::{ScannedFile, ScannedSegment};
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::fmt;
use std::ops::Range;

/// An NZB that is not one, or not one this parser is sure of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NzbError(pub String);

impl fmt::Display for NzbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid NZB: {}", self.0)
    }
}

impl std::error::Error for NzbError {}

/// JavaScript's whitespace (`trim`, `\s`), which existing names and hashes were made with.
pub(crate) fn is_js_space(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n'
            | '\u{b}'
            | '\u{c}'
            | '\r'
            | ' '
            | '\u{a0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
    )
}

/// A release's identity: SHA-1 over its sorted, distinct message-ids, each followed by a
/// line feed. Stored rows are keyed by it, so it must never change.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ContentHash(pub [u8; 20]);

impl fmt::Display for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

impl fmt::Debug for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl std::str::FromStr for ContentHash {
    type Err = ();

    fn from_str(s: &str) -> Result<ContentHash, ()> {
        if s.len() != 40 || !s.is_ascii() {
            return Err(());
        }
        let mut out = [0u8; 20];
        for (i, byte) in out.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).map_err(|_| ())?;
        }
        Ok(ContentHash(out))
    }
}

#[derive(Clone)]
pub struct Nzb {
    pub files: Vec<File>,
    pub segments: Segments,
    /// `<head><meta type>` values, the last of a type winning.
    pub meta: Vec<(String, String)>,
    pub hash: ContentHash,
}

impl Nzb {
    pub fn parse(bytes: &[u8]) -> Result<Nzb, NzbError> {
        let doc = scan::scan(bytes)?;
        let files = merge_segment_per_file(doc.files);
        if files.is_empty() {
            return Err(NzbError("no files with segments found".into()));
        }
        let mut table = Vec::new();
        let mut out = Vec::with_capacity(files.len());
        for f in files {
            if f.segments.is_empty() {
                return Err(NzbError(format!("file has no segments (subject \"{}\")", f.subject)));
            }
            let mut segments = f.segments;
            for (i, s) in segments.iter_mut().enumerate() {
                if s.number <= 0 {
                    s.number = i as i64 + 1;
                }
            }
            segments.sort_by_key(|s| s.number);
            let start = table.len();
            let mut encoded_size = 0;
            for s in &segments {
                let bytes = s.bytes.clamp(0, u32::MAX as i64) as u32;
                encoded_size += bytes as u64;
                table.push(Entry {
                    id: s.id.0,
                    id_len: s.id.1,
                    number: s.number.min(u32::MAX as i64) as u32,
                    bytes,
                });
            }
            out.push(File {
                name: subject::filename(&f.subject),
                subject: f.subject,
                poster: f.poster,
                date: f.date,
                groups: f.groups,
                segments: start..table.len(),
                encoded_size,
            });
        }
        let segments = Segments {
            ids: doc.ids,
            table,
        };
        let hash = segments.content_hash();
        Ok(Nzb {
            files: out,
            segments,
            meta: doc.meta,
            hash,
        })
    }

    pub fn meta(&self, kind: &str) -> Option<&str> {
        self.meta
            .iter()
            .find(|(k, _)| k == kind)
            .map(|(_, v)| v.as_str())
    }

    /// The segments of `file`, in number order.
    pub fn segments_of(&self, file: &File) -> impl ExactSizeIterator<Item = Segment<'_>> + '_ {
        file.segments.clone().map(|i| self.segments.get(i))
    }

    pub fn encoded_size(&self) -> u64 {
        self.files.iter().map(|f| f.encoded_size).sum()
    }
}

#[derive(Debug, Clone)]
pub struct File {
    pub subject: String,
    pub poster: Option<String>,
    pub date: Option<i64>,
    pub groups: Vec<String>,
    /// Where its segments sit in `Nzb::segments`.
    pub segments: Range<usize>,
    /// The name its subject gives, if any.
    pub name: Option<String>,
    /// The declared sizes of its articles, summed.
    pub encoded_size: u64,
}

impl File {
    /// The size its subject gives, when that fits the articles: yEnc and its headers make
    /// them a few percent larger than the file, never smaller.
    pub fn declared_size(&self) -> Option<u64> {
        subject::size(&self.subject).filter(|&size| size <= self.encoded_size && size >= self.encoded_size / 10 * 9)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Segment<'a> {
    /// Without the angle brackets.
    pub id: &'a str,
    pub number: u32,
    /// The declared size on the wire, which is not exact.
    pub bytes: u32,
}

/// Every segment of an NZB in one table, message-ids in one arena, since an NZB can list
/// over a million.
#[derive(Clone)]
pub struct Segments {
    ids: String,
    table: Vec<Entry>,
}

#[derive(Clone, Copy)]
struct Entry {
    id: u32,
    id_len: u32,
    number: u32,
    bytes: u32,
}

impl Segments {
    pub fn len(&self) -> usize {
        self.table.len()
    }

    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    pub fn get(&self, i: usize) -> Segment<'_> {
        let e = self.table[i];
        Segment {
            id: &self.ids[e.id as usize..(e.id + e.id_len) as usize],
            number: e.number,
            bytes: e.bytes,
        }
    }

    fn content_hash(&self) -> ContentHash {
        let mut ids: Vec<&str> = (0..self.len()).map(|i| self.get(i).id).collect();
        // By UTF-16 units, which existing hashes were made with; the same as bytes for ASCII.
        if self.ids.is_ascii() {
            // Each id's first bytes beside it settle most comparisons without a cache miss.
            let mut keyed: Vec<(u64, &str)> = ids.iter().map(|id| (prefix(id), *id)).collect();
            keyed.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)));
            ids = keyed.into_iter().map(|(_, id)| id).collect();
        } else {
            ids.sort_unstable_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
        }
        ids.dedup();
        let mut sha = Sha1::new();
        for id in ids {
            sha.update(id.as_bytes());
            sha.update(b"\n");
        }
        ContentHash(sha.finalize().into())
    }
}

/// The first 8 bytes, zero-padded, ordered as the bytes are.
fn prefix(id: &str) -> u64 {
    let mut head = [0u8; 8];
    let n = id.len().min(8);
    head[..n].copy_from_slice(&id.as_bytes()[..n]);
    u64::from_be_bytes(head)
}

/// Merges NZBs that put each article in a `<file>` of its own: single-segment files with
/// the same subject name whose numbers (or subject counters) form a whole 1..N run.
fn merge_segment_per_file(files: Vec<ScannedFile>) -> Vec<ScannedFile> {
    if files.len() < 2 {
        return files;
    }
    let mut by_name: Vec<(String, Vec<usize>)> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for (i, f) in files.iter().enumerate() {
        if f.segments.len() != 1 {
            continue;
        }
        let Some(name) = subject::filename(&f.subject) else {
            continue;
        };
        match index.get(&name) {
            Some(&g) => by_name[g].1.push(i),
            None => {
                index.insert(name.clone(), by_name.len());
                by_name.push((name, vec![i]));
            }
        }
    }
    let mut merged: HashMap<usize, Vec<usize>> = HashMap::new();
    let mut absorbed = vec![false; files.len()];
    let mut parts: Vec<(usize, i64)> = Vec::new();
    for (name, group) in &by_name {
        if group.len() < 2 {
            continue;
        }
        let Some(ordered) = complete_run(&files, group) else {
            continue;
        };
        log::warn!(
            "nzb lists one file per article; merged {} parts of {name} into one file",
            ordered.len()
        );
        for &(i, _) in &ordered[1..] {
            absorbed[i] = true;
        }
        merged.insert(ordered[0].0, ordered.iter().map(|&(i, _)| i).collect());
        parts.extend(ordered);
    }
    if merged.is_empty() {
        return files;
    }
    let part_of: HashMap<usize, i64> = parts.into_iter().collect();
    let mut taken: Vec<Option<ScannedFile>> = files.into_iter().map(Some).collect();
    let mut out = Vec::new();
    for i in 0..taken.len() {
        if absorbed[i] {
            continue;
        }
        let Some(members) = merged.get(&i) else {
            out.extend(taken[i].take());
            continue;
        };
        let head = taken[i].take().expect("unmerged");
        let mut groups: Vec<String> = Vec::new();
        let mut segments: Vec<ScannedSegment> = Vec::new();
        for &m in members {
            let file = if m == i {
                &head
            } else {
                taken[m].as_ref().expect("absorbed files are never taken")
            };
            for g in &file.groups {
                if !groups.contains(g) {
                    groups.push(g.clone());
                }
            }
            let mut segment = file.segments[0];
            segment.number = part_of[&m];
            segments.push(segment);
        }
        out.push(ScannedFile {
            subject: head.subject,
            poster: head.poster,
            date: head.date,
            groups,
            segments,
        });
    }
    out
}

/// The group's files with their part numbers, in part order, when the segment numbers,
/// else the subject counters, are exactly 1..N.
fn complete_run(files: &[ScannedFile], group: &[usize]) -> Option<Vec<(usize, i64)>> {
    for from_subject in [false, true] {
        let mut seen = vec![false; group.len() + 1];
        let mut keyed = Vec::with_capacity(group.len());
        for &i in group {
            let part = if from_subject {
                subject::part_number(&files[i].subject)
            } else {
                Some(files[i].segments[0].number)
            };
            let Some(part) = part.filter(|&p| p >= 1 && p as usize <= group.len()) else {
                break;
            };
            if std::mem::replace(&mut seen[part as usize], true) {
                break;
            }
            keyed.push((i, part));
        }
        if keyed.len() == group.len() {
            keyed.sort_by_key(|&(_, part)| part);
            return Some(keyed);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash_of(segments: &str) -> String {
        let doc = format!(
            "<nzb><file subject=\"s\"><groups><group>g</group></groups><segments>{segments}</segments></file></nzb>"
        );
        Nzb::parse(doc.as_bytes()).unwrap().hash.to_string()
    }

    /// Stored rows are keyed by content hashes, so these must never change.
    #[test]
    fn content_hashes_never_change() {
        let ascii = ["part2of3.abcdefgh@x", "part1of3.abcdefgh@x", "part10of3.zz@x", "part1of3.abcdefgh@x", "a@b", "part1of3.abcdefgi@x"];
        let segments: String = ascii.iter().map(|id| format!("<segment>{id}</segment>")).collect();
        assert_eq!(hash_of(&segments), "e4bdeb45ce66a56497e0cf53518ef4dfead32ce3");

        // Ordered by UTF-16 units, bracketed through entities, trimmed of JavaScript's spaces.
        let other = "<segment>&lt;\u{ff5e}@x&gt;</segment><segment>\u{1f600}@x</segment><segment>\u{e000}@x</segment><segment>z@x</segment><segment> \u{a0}pad@x\u{3000} </segment>";
        assert_eq!(hash_of(other), "103541897a9f6434b152fbbca335abc357f97a2a");
    }
}
