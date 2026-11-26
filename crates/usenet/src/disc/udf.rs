//! UDF, the file system of Blu-ray and DVD images: 1.02 for DVDs, 2.50 with its metadata
//! partition for Blu-ray. Read from whatever bytes are in hand.

use crate::archive::{Source, Stop};
use std::borrow::Cow;

pub(crate) const SECTOR: u64 = 2048;
/// Bounds on what a damaged or hostile image can make a walk read.
const MAX_DIRECTORY: u64 = 1 << 20;
const MAX_EXTENTS: usize = 100_000;
const MAX_CONTINUED: usize = 1024;

const ANCHOR: u16 = 2;
const PARTITION: u16 = 5;
const LOGICAL_VOLUME: u16 = 6;
const TERMINATING: u16 = 8;
const FILE_SET: u16 = 256;
const FILE_ID: u16 = 257;
const ALLOCATION_EXTENT: u16 = 258;
const FILE_ENTRY: u16 = 261;
const EXTENDED_FILE_ENTRY: u16 = 266;

/// A file or directory: its bytes as ranges of the image, or held in its entry.
#[derive(Debug, Clone)]
pub(crate) struct Node {
    pub size: u64,
    pub extents: Vec<(u64, u64)>,
    embedded: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub(crate) struct Entry {
    pub name: String,
    pub dir: bool,
    icb: Ad,
}

/// An allocation descriptor: `len` bytes from `block` of partition reference `part`.
#[derive(Debug, Clone, Copy)]
struct Ad {
    len: u64,
    kind: u32,
    block: u32,
    part: u16,
}

enum Partition {
    /// Logical blocks from a sector of the image.
    Physical(u64),
    /// Logical blocks of the metadata file's bytes.
    Metadata(Vec<(u64, u64)>),
}

/// Where short allocation descriptors point: a partition map, or the physical partition
/// the metadata file itself is in.
#[derive(Clone, Copy)]
enum Within {
    Map(u16),
    Physical(u64),
}

pub(crate) struct Volume<'a> {
    src: &'a dyn Source,
    parts: Vec<Partition>,
    root: Ad,
}

fn u16_at(b: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([b[at], b[at + 1]])
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().expect("4 bytes"))
}

/// A descriptor's tag identifier, when its checksum holds.
fn tag(b: &[u8]) -> Option<u16> {
    if b.len() < 16 {
        return None;
    }
    let sum = b[..16].iter().enumerate().filter(|&(i, _)| i != 4).fold(0u8, |s, (_, &x)| s.wrapping_add(x));
    (sum == b[4]).then(|| u16_at(b, 0))
}

fn long_ad(b: &[u8]) -> Ad {
    let raw = u32_at(b, 0);
    Ad {
        len: (raw & 0x3fff_ffff) as u64,
        kind: raw >> 30,
        block: u32_at(b, 4),
        part: u16_at(b, 8),
    }
}

/// An OSTA compressed Unicode name: one byte per character or UTF-16BE.
fn name(b: &[u8]) -> String {
    match b.split_first() {
        Some((8 | 254, rest)) => rest.iter().map(|&c| c as char).collect(),
        Some((16 | 255, rest)) => char::decode_utf16(rest.as_chunks::<2>().0.iter().map(|&c| u16::from_be_bytes(c)))
            .map(|c| c.unwrap_or(char::REPLACEMENT_CHARACTER))
            .collect(),
        _ => String::new(),
    }
}

fn exact<'s>(src: &'s dyn Source, start: u64, len: u64) -> Result<Cow<'s, [u8]>, Stop> {
    let b = src.read(start, len)?;
    match b.len() as u64 == len {
        true => Ok(b),
        false => Err(Stop::Bad("UDF read past the image")),
    }
}

impl<'a> Volume<'a> {
    /// The volume's partitions and root, or `None` when the image holds no UDF.
    pub fn open(src: &'a dyn Source) -> Result<Option<Volume<'a>>, Stop> {
        if src.size().is_some_and(|s| s < 257 * SECTOR) {
            return Ok(None);
        }
        // The volume recognition sequence names NSR02 or NSR03 for UDF.
        let mut nsr = false;
        for s in 16..32 {
            let b = exact(src, s * SECTOR, 6)?;
            match &b[1..6] {
                b"NSR02" | b"NSR03" => {
                    nsr = true;
                    break;
                }
                b"BEA01" | b"CD001" | b"CDW02" | b"BOOT2" => {}
                _ => break,
            }
        }
        if !nsr {
            return Ok(None);
        }
        let anchor = exact(src, 256 * SECTOR, SECTOR)?;
        if tag(&anchor) != Some(ANCHOR) {
            return Ok(None);
        }
        let (vds_len, vds_at) = (u32_at(&anchor, 16) as u64, u32_at(&anchor, 20) as u64);
        let mut starts: Vec<(u16, u64)> = Vec::new();
        let mut lvd: Option<Vec<u8>> = None;
        let vds = exact(src, vds_at * SECTOR, (vds_len / SECTOR).min(64) * SECTOR)?;
        for d in vds.as_chunks::<{ SECTOR as usize }>().0 {
            let d = &d[..];
            match tag(d) {
                Some(PARTITION) => starts.push((u16_at(d, 22), u32_at(d, 188) as u64)),
                Some(LOGICAL_VOLUME) if lvd.is_none() => lvd = Some(d.to_vec()),
                Some(TERMINATING) | None => break,
                Some(_) => {}
            }
        }
        let bad = Stop::Bad("unsupported UDF volume");
        let Some(lvd) = lvd else { return Err(bad) };
        if u32_at(&lvd, 212) as u64 != SECTOR {
            return Err(bad);
        }
        let start_of = |number: u16| starts.iter().find(|(n, _)| *n == number).map(|&(_, s)| s);
        let file_set = long_ad(&lvd[248..]);
        let table_len = u32_at(&lvd, 264) as usize;
        let table = lvd.get(440..440 + table_len).ok_or(Stop::Bad("UDF partition maps"))?;
        let mut volume = Volume {
            src,
            parts: Vec::new(),
            root: file_set,
        };
        let mut metadata = Vec::new();
        let mut p = 0;
        for _ in 0..u32_at(&lvd, 268) {
            let m = table.get(p..).filter(|m| m.len() >= 2 && m[1] >= 2 && m.len() >= m[1] as usize).ok_or(bad.clone())?;
            let m = &m[..m[1] as usize];
            match m[0] {
                1 if m.len() >= 6 => volume.parts.push(Partition::Physical(start_of(u16_at(m, 4)).ok_or(bad.clone())?)),
                2 if m.len() >= 48 && m[5..].starts_with(b"*UDF Metadata Partition") => {
                    let start = start_of(u16_at(m, 38)).ok_or(bad.clone())?;
                    metadata.push((volume.parts.len(), start, u32_at(m, 40), u32_at(m, 44)));
                    volume.parts.push(Partition::Metadata(Vec::new()));
                }
                // Sparable and virtual partitions are for rewritable and recordable discs.
                _ => return Err(bad),
            }
            p += m.len();
        }
        for (i, start, file, mirror) in metadata {
            let mut found = Err(Stop::Bad("UDF metadata file"));
            for at in [file, mirror] {
                let b = exact(src, (start + at as u64) * SECTOR, SECTOR)?;
                found = volume.entry(&b, Within::Physical(start));
                if found.is_ok() {
                    break;
                }
            }
            volume.parts[i] = Partition::Metadata(found?.extents);
        }
        let fsd = volume.block(file_set.part, file_set.block)?;
        if tag(&fsd) != Some(FILE_SET) {
            return Err(Stop::Bad("UDF file set"));
        }
        volume.root = long_ad(&fsd[400..]);
        Ok(Some(volume))
    }

    pub fn root(&self) -> Result<Node, Stop> {
        self.node_at(self.root)
    }

    /// The image ranges of `len` bytes from a partition's block.
    fn span(&self, part: Within, block: u32, len: u64) -> Result<Vec<(u64, u64)>, Stop> {
        let at = block as u64 * SECTOR;
        let size = self.src.size().unwrap_or(u64::MAX);
        let physical = |start: u64| {
            let from = start * SECTOR + at;
            match from + len <= size {
                true => Ok(vec![(from, len)]),
                false => Err(Stop::Bad("UDF extent past the image")),
            }
        };
        let map = match part {
            Within::Physical(start) => return physical(start),
            Within::Map(map) => self.parts.get(map as usize).ok_or(Stop::Bad("UDF partition reference"))?,
        };
        let extents = match map {
            Partition::Physical(start) => return physical(*start),
            Partition::Metadata(extents) => extents,
        };
        let (mut skip, mut left, mut out) = (at, len, Vec::new());
        for &(offset, n) in extents {
            if left == 0 {
                break;
            }
            if skip >= n {
                skip -= n;
                continue;
            }
            let take = left.min(n - skip);
            out.push((offset + skip, take));
            left -= take;
            skip = 0;
        }
        match left {
            0 => Ok(out),
            _ => Err(Stop::Bad("UDF block past its partition")),
        }
    }

    fn read_spans(&self, spans: &[(u64, u64)]) -> Result<Vec<u8>, Stop> {
        let mut out = Vec::new();
        for &(at, len) in spans {
            out.extend_from_slice(&exact(self.src, at, len)?);
        }
        Ok(out)
    }

    fn block(&self, part: u16, block: u32) -> Result<Vec<u8>, Stop> {
        self.read_spans(&self.span(Within::Map(part), block, SECTOR)?)
    }

    fn node_at(&self, icb: Ad) -> Result<Node, Stop> {
        self.entry(&self.block(icb.part, icb.block)?, Within::Map(icb.part))
    }

    /// A (extended) file entry, whose short allocation descriptors point `within`.
    fn entry(&self, b: &[u8], within: Within) -> Result<Node, Stop> {
        let bad = Stop::Bad("UDF file entry");
        let ad_at = match tag(b) {
            Some(FILE_ENTRY) => 176,
            Some(EXTENDED_FILE_ENTRY) => 216,
            _ => return Err(bad),
        };
        let size = u64::from_le_bytes(b[56..64].try_into().expect("8 bytes"));
        let (ea, ad) = (u32_at(b, ad_at - 8) as usize, u32_at(b, ad_at - 4) as usize);
        let mut ads = b.get(ad_at + ea..ad_at + ea + ad).ok_or(bad.clone())?.to_vec();
        let flavour = u16_at(b, 34) & 7;
        if flavour == 3 {
            ads.truncate(size as usize);
            return match ads.len() as u64 == size {
                true => Ok(Node {
                    size,
                    extents: Vec::new(),
                    embedded: Some(ads),
                }),
                false => Err(bad),
            };
        }
        let width = match flavour {
            0 => 8,
            1 => 16,
            _ => return Err(bad),
        };
        let (mut extents, mut total, mut continued) = (Vec::new(), 0u64, 0);
        loop {
            let mut next = None;
            for d in ads.chunks_exact(width) {
                let raw = u32_at(d, 0);
                let a = match width {
                    16 => long_ad(d),
                    _ => Ad {
                        len: (raw & 0x3fff_ffff) as u64,
                        kind: raw >> 30,
                        block: u32_at(d, 4),
                        part: 0,
                    },
                };
                if a.len == 0 {
                    break;
                }
                let at = match width {
                    16 => Within::Map(a.part),
                    _ => within,
                };
                if a.kind == 3 {
                    // The descriptors go on in an allocation extent descriptor.
                    continued += 1;
                    let more = self.read_spans(&self.span(at, a.block, SECTOR)?)?;
                    let n = u32_at(&more, 20) as usize;
                    if continued > MAX_CONTINUED || tag(&more) != Some(ALLOCATION_EXTENT) || 24 + n > more.len() {
                        return Err(bad);
                    }
                    next = Some(more[24..24 + n].to_vec());
                    break;
                }
                // Unrecorded ranges read as zeros; a disc's files have none.
                if a.kind != 0 || extents.len() >= MAX_EXTENTS {
                    return Err(bad);
                }
                extents.extend(self.span(at, a.block, a.len)?);
                total += a.len;
            }
            match next {
                Some(more) => ads = more,
                None => break,
            }
        }
        if total < size {
            return Err(bad);
        }
        // The last extent runs to the end of its block.
        let mut excess = total - size;
        while excess > 0 {
            let Some(last) = extents.last_mut() else { break };
            let cut = excess.min(last.1);
            last.1 -= cut;
            excess -= cut;
            if last.1 == 0 {
                extents.pop();
            }
        }
        Ok(Node {
            size,
            extents,
            embedded: None,
        })
    }

    pub fn node(&self, entry: &Entry) -> Result<Node, Stop> {
        self.node_at(entry.icb)
    }

    /// A small file's bytes.
    pub fn data(&self, node: &Node, max: u64) -> Result<Vec<u8>, Stop> {
        if let Some(data) = &node.embedded {
            return Ok(data.clone());
        }
        if node.size > max {
            return Err(Stop::Bad("UDF file too large to read"));
        }
        self.read_spans(&node.extents)
    }

    /// A directory's entries, without its parent and deleted ones.
    pub fn list(&self, dir: &Node) -> Result<Vec<Entry>, Stop> {
        let data = self.data(dir, MAX_DIRECTORY)?;
        let mut b = &data[..];
        let mut out = Vec::new();
        while b.len() >= 38 {
            if tag(b) != Some(FILE_ID) {
                return Err(Stop::Bad("UDF directory"));
            }
            let (chars, name_len, use_len) = (b[18], b[19] as usize, u16_at(b, 36) as usize);
            let at = 38 + use_len;
            let n = b.get(at..at + name_len).ok_or(Stop::Bad("UDF directory"))?;
            if chars & (4 | 8) == 0 && name_len > 0 {
                out.push(Entry {
                    name: name(n),
                    dir: chars & 2 != 0,
                    icb: long_ad(&b[20..]),
                });
            }
            b = b.get((at + name_len + 3) & !3..).unwrap_or(&[]);
        }
        Ok(out)
    }

    /// The entry called `name` in `dir`, in any case.
    pub fn find(&self, dir: &Node, name: &str) -> Result<Option<Node>, Stop> {
        match self.list(dir)?.into_iter().find(|e| e.name.eq_ignore_ascii_case(name)) {
            Some(e) => self.node(&e).map(Some),
            None => Ok(None),
        }
    }
}
