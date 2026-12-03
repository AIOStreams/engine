//! PAR2: each posted file's real name, exact length and the MD5 of its first 16 KiB, from
//! the file description packets; the recovery set its slices and recovery blocks make; and
//! rebuilding lost slices from them.

pub mod repair;

use md5::{Digest, Md5};
use std::collections::HashMap;

const MAGIC: &[u8] = b"PAR2\0PKT";
const MAIN: &[u8] = b"PAR 2.0\0Main\0\0\0\0";
const FILE_DESC: &[u8] = b"PAR 2.0\0FileDesc";
const IFSC: &[u8] = b"PAR 2.0\0IFSC\0\0\0\0";
const RECOVERY: &[u8] = b"PAR 2.0\0RecvSlic";
/// PAR2 hashes this much of each file's start.
pub const HASH_BLOCK: usize = 16 << 10;
/// Slice sizes larger than this are taken for misreads.
const MAX_SLICE: u64 = 1 << 32;

/// Packets in a PAR2 file's bytes: kind, where the packet starts, and its body; tolerant of
/// cut-short files and of bytes between packets. Bodies are checked when `checked`.
fn packets(b: &[u8], checked: bool) -> impl Iterator<Item = (&[u8], usize, &[u8])> {
    let mut at = 0;
    std::iter::from_fn(move || {
        while at + 64 <= b.len() {
            if &b[at..at + 8] != MAGIC {
                at += 1 + memchr::memmem::find(&b[at + 1..], MAGIC)?;
                continue;
            }
            let len = u64::from_le_bytes(b[at + 8..at + 16].try_into().expect("8 bytes"));
            // A length lost with an article, or a file cut short: on to the next packet.
            if len < 64 || len > (b.len() - at) as u64 {
                at += MAGIC.len();
                continue;
            }
            let (start, end) = (at, at + len as usize);
            at = end;
            if !checked || Md5::digest(&b[start + 32..end])[..] == b[start + 16..start + 32] {
                return Some((&b[start + 48..start + 64], start, &b[start + 64..end]));
            }
        }
        None
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Description {
    pub id: [u8; 16],
    pub md5: [u8; 16],
    pub md5_16k: [u8; 16],
    pub length: u64,
    pub name: String,
}

#[derive(Debug, Clone, Default)]
pub struct Index {
    pub files: Vec<Description>,
    by_hash: HashMap<[u8; 16], usize>,
    by_name: HashMap<String, usize>,
}

impl Index {
    /// Every file description in a PAR2 file's bytes, once each.
    pub fn parse(b: &[u8]) -> Index {
        let mut index = Index::default();
        for (kind, _, body) in packets(b, false) {
            if kind == FILE_DESC
                && let Some(d) = description(body)
                && !index.files.iter().any(|f| f.id == d.id)
            {
                index.files.push(d);
            }
        }
        for (i, f) in index.files.iter().enumerate() {
            index.by_hash.insert(f.md5_16k, i);
            index.by_name.insert(name_key(&f.name), i);
        }
        index
    }

    /// The file whose first 16 KiB (or whole self, when shorter) are `head`.
    pub fn by_head(&self, head: &[u8]) -> Option<&Description> {
        let hash: [u8; 16] = Md5::digest(&head[..head.len().min(HASH_BLOCK)]).into();
        self.by_hash.get(&hash).map(|&i| &self.files[i])
    }

    pub fn by_name(&self, name: &str) -> Option<&Description> {
        self.by_name.get(&name_key(name)).map(|&i| &self.files[i])
    }
}

/// The lowercased last path component: PAR2 names may carry directories.
fn name_key(name: &str) -> String {
    let name = name.rsplit(['/', '\\']).next().unwrap_or(name);
    name.to_lowercase()
}

fn description(body: &[u8]) -> Option<Description> {
    if body.len() < 56 {
        return None;
    }
    let name = &body[56..];
    let name = &name[..memchr::memchr(0, name).unwrap_or(name.len())];
    let name = String::from_utf8_lossy(name).trim().to_string();
    if name.is_empty() {
        return None;
    }
    Some(Description {
        id: body[..16].try_into().ok()?,
        md5: body[16..32].try_into().ok()?,
        md5_16k: body[32..48].try_into().ok()?,
        length: u64::from_le_bytes(body[48..56].try_into().ok()?),
        name,
    })
}

/// A file of a recovery set: its slices' MD5 and CRC32, each over the slice padded with
/// zeros to the slice size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetFile {
    pub description: Description,
    pub slices: Vec<([u8; 16], u32)>,
    /// Its first slice's place among the set's.
    pub first: usize,
}

/// What a repair needs to know of a recovery set, from its PAR2 index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Set {
    pub slice: u64,
    /// In the set's order, which numbers the slices.
    pub files: Vec<SetFile>,
}

impl Set {
    /// From the bytes of a PAR2 file; `None` when its main, description or checksum
    /// packets for a file are missing.
    pub fn parse(b: &[u8]) -> Option<Set> {
        let mut main: Option<(u64, Vec<[u8; 16]>)> = None;
        let (mut descriptions, mut sums) = (Vec::new(), Vec::new());
        for (kind, _, body) in packets(b, true) {
            if kind == MAIN && main.is_none() && body.len() >= 12 {
                let n = u32::from_le_bytes(body[8..12].try_into().expect("4 bytes")) as usize;
                let ids = body.get(12..12 + 16 * n)?.as_chunks::<16>().0.to_vec();
                main = Some((u64::from_le_bytes(body[..8].try_into().expect("8 bytes")), ids));
            } else if kind == FILE_DESC {
                descriptions.extend(description(body));
            } else if kind == IFSC && body.len() >= 16 {
                let pairs: Vec<([u8; 16], u32)> = body[16..]
                    .as_chunks::<20>()
                    .0
                    .iter()
                    .map(|p| (p[..16].try_into().expect("16 bytes"), u32::from_le_bytes(p[16..].try_into().expect("4 bytes"))))
                    .collect();
                sums.push((<[u8; 16]>::try_from(&body[..16]).expect("16 bytes"), pairs));
            }
        }
        let (slice, ids) = main?;
        if slice == 0 || slice > MAX_SLICE || !slice.is_multiple_of(4) {
            return None;
        }
        let mut first = 0;
        let mut files = Vec::with_capacity(ids.len());
        for id in ids {
            let description = descriptions.iter().find(|d| d.id == id)?.clone();
            let slices = sums.iter().find(|s| s.0 == id)?.1.clone();
            if slices.len() as u64 != description.length.div_ceil(slice) {
                return None;
            }
            let n = slices.len();
            files.push(SetFile { description, slices, first });
            first += n;
        }
        Some(Set { slice, files })
    }

    pub fn inputs(&self) -> usize {
        self.files.iter().map(|f| f.slices.len()).sum()
    }

    /// Whether `bytes` are slice `n` of the set as PAR2 checksummed it: the file's bytes,
    /// zeros past its end.
    pub fn checks(&self, n: usize, bytes: &[u8]) -> bool {
        let Some(file) = self.files.iter().rfind(|f| f.first <= n) else { return false };
        let Some(&(md5, _)) = file.slices.get(n - file.first) else { return false };
        let used = (file.description.length - (n - file.first) as u64 * self.slice).min(self.slice) as usize;
        bytes.len() as u64 == self.slice && bytes[used..].iter().all(|&b| b == 0) && Md5::digest(bytes)[..] == md5
    }
}

pub fn is_recovery(kind: &[u8]) -> bool {
    kind == RECOVERY
}

pub fn recovery_len(slice: u64) -> u64 {
    68 + slice
}

pub fn recovery_block(packet: &[u8]) -> (u32, &[u8]) {
    (u32::from_le_bytes(packet[64..68].try_into().expect("4 bytes")), &packet[68..])
}

/// PAR2 packets out of a file's bytes as they arrive, holding no more than the packet being
/// taken: each whose body checks, by kind, offset in the file and bytes. Bytes between
/// packets, and the zeros standing in for lost articles, are passed over.
pub struct Scanner {
    buf: Vec<u8>,
    /// The file offset of `buf[0]`.
    at: u64,
    /// Bytes still to come of a packet passed over.
    skip: u64,
    /// Longer packets are taken for damage, and the next magic sought.
    limit: u64,
}

impl Scanner {
    pub fn new(limit: u64) -> Scanner {
        Scanner {
            buf: Vec::new(),
            at: 0,
            skip: 0,
            limit,
        }
    }

    /// The file's next bytes. `take` says, by kind and length, which packets to hold whole.
    pub fn push(&mut self, bytes: &[u8], take: impl Fn(&[u8], u64) -> bool, mut each: impl FnMut(&[u8], u64, &[u8])) {
        let passed = self.skip.min(bytes.len() as u64);
        self.skip -= passed;
        self.at += passed;
        self.buf.extend_from_slice(&bytes[passed as usize..]);
        let mut start = 0;
        loop {
            let Some(i) = memchr::memmem::find(&self.buf[start..], MAGIC) else {
                // A magic may begin in the last bytes.
                start = start.max(self.buf.len().saturating_sub(MAGIC.len() - 1));
                break;
            };
            start += i;
            let rest = &self.buf[start..];
            if rest.len() < 64 {
                break;
            }
            let len = u64::from_le_bytes(rest[8..16].try_into().expect("8 bytes"));
            if len < 64 || len > self.limit {
                start += MAGIC.len();
                continue;
            }
            let kind = &rest[48..64];
            if !take(kind, len) {
                if rest.len() as u64 >= len {
                    start += len as usize;
                    continue;
                }
                self.skip = len - rest.len() as u64;
                start = self.buf.len();
                break;
            }
            if (rest.len() as u64) < len {
                break;
            }
            let packet = &rest[..len as usize];
            if Md5::digest(&packet[32..])[..] == packet[16..32] {
                each(kind, self.at + start as u64, packet);
            }
            start += len as usize;
        }
        self.buf.drain(..start);
        self.at += start as u64;
    }
}
