//! PAR2 indexes: each posted file's real name, exact length and the MD5 of its first
//! 16 KiB, from the file description packets.

use md5::{Digest, Md5};
use std::collections::HashMap;

const MAGIC: &[u8] = b"PAR2\0PKT";
const FILE_DESC: &[u8] = b"PAR 2.0\0FileDesc";
/// PAR2 hashes this much of each file's start.
pub const HASH_BLOCK: usize = 16 << 10;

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
    /// Every file description in a PAR2 file's bytes, once each; tolerant of cut-short
    /// files and of bytes between packets.
    pub fn parse(b: &[u8]) -> Index {
        let mut index = Index::default();
        let mut at = 0;
        while at + 64 <= b.len() {
            if &b[at..at + 8] != MAGIC {
                match memchr::memmem::find(&b[at + 1..], MAGIC) {
                    Some(i) => {
                        at += 1 + i;
                        continue;
                    }
                    None => break,
                }
            }
            let len = u64::from_le_bytes(b[at + 8..at + 16].try_into().expect("8 bytes"));
            if len < 64 || len > (b.len() - at) as u64 {
                break;
            }
            let packet = &b[at..at + len as usize];
            if &packet[48..64] == FILE_DESC
                && let Some(d) = description(&packet[64..])
                && !index.files.iter().any(|f| f.id == d.id)
            {
                index.files.push(d);
            }
            at += len as usize;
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
