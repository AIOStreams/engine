//! RAR 4 and RAR 5 headers: what a volume's start says, and what a RAR 5 volume's end
//! says through the quick-open copies of every file header in the volume.

use super::crypto::{Keys, decrypt_cbc};
use super::{Crypt, Source, Stop};
use crate::yenc::crc32;
use std::borrow::Cow;

const MARK: &[u8] = b"Rar!\x1a\x07";
/// How far into a volume a self-extractor may push the archive.
const SFX_SCAN: u64 = 64 << 10;
/// Bytes read for a block header before its size is known.
const WINDOW: u64 = 8192;
const MAX_HEADER: u64 = 2 << 20;
/// A remainder this short holds at most an end-of-archive block.
const END_ONLY: u64 = 24;
const MAX_BLOCKS: usize = 100_000;
/// A joined split is worth rescanning for the next volume's marker past this much.
const JOIN_MIN: u64 = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    Four,
    Five,
}

/// A file block: a whole file, or the part of one in this volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Block {
    pub name: String,
    /// The whole file's unpacked size.
    pub size: u64,
    /// Where this block's header starts in the volume.
    pub at: u64,
    /// Where this block's data starts in the volume, and its length.
    pub data: u64,
    pub len: u64,
    /// The file began in an earlier volume.
    pub continued: bool,
    /// The file runs on into the next volume.
    pub continues: bool,
    pub dir: bool,
    pub stored: bool,
    pub solid: bool,
    pub encrypted: bool,
    pub crypt: Option<Crypt>,
}

/// What a volume's start says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Head {
    pub version: Version,
    /// The ordinal RAR 5 states on every volume but the first.
    pub number: Option<u32>,
    pub first: bool,
    pub volume: bool,
    /// RAR 5: where this volume's quick-open copies start.
    pub quick_open: Option<u64>,
    pub encrypted_headers: bool,
    pub blocks: Vec<Block>,
    /// Where the walk stopped.
    pub next: u64,
    /// `Walk::Start` stopped at bytes not in hand, before the volume's end or a file
    /// running on.
    pub partial: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Walk {
    /// To its first file.
    First,
    /// To a file that runs on into the next volume, or the volume's end.
    Volume,
    /// As `Volume`, but where RAR 5's quick-open copies show the rest, only as far as the
    /// bytes in hand.
    Start,
    /// Through every volume of a split joined into one file.
    Joined,
}

/// What a volume's end says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tail {
    pub version: Version,
    /// From the end-of-archive block: more volumes follow.
    pub more: bool,
    /// RAR 4 states the volume's ordinal in its end block.
    pub number: Option<u32>,
    /// RAR 5: the volume's file blocks from the quick-open copies, which leave small ones
    /// out, and where the copies start.
    pub blocks: Option<Vec<Block>>,
    pub quick_open: Option<u64>,
}

/// Where the marker is and which version follows it.
fn signature(src: &dyn Source) -> Result<(Version, u64), Stop> {
    let size = src.size();
    let scan = size.map_or(SFX_SCAN, |s| s.min(SFX_SCAN));
    let window = src.read(0, scan)?;
    let mut from = 0;
    while let Some(at) = memchr::memmem::find(&window[from..], MARK).map(|i| from + i) {
        let after = at + MARK.len();
        match (window.get(after), window.get(after + 1)) {
            (Some(0), _) => return Ok((Version::Four, after as u64 + 1)),
            (Some(_), Some(0)) => return Ok((Version::Five, after as u64 + 2)),
            _ => from = at + 1,
        }
    }
    Err(Stop::Bad("rar signature not found"))
}

pub fn head(src: &dyn Source, walk: Walk, keys: &Keys) -> Result<Head, Stop> {
    let (mut version, mut at) = signature(src)?;
    let size = src.size();
    let mut out = Head {
        version,
        number: None,
        first: false,
        volume: false,
        quick_open: None,
        encrypted_headers: false,
        blocks: Vec::new(),
        next: at,
        partial: false,
    };
    let mut crypt = HeaderKey::None;
    for _ in 0..MAX_BLOCKS {
        if size.is_some_and(|s| at >= s || s - at <= END_ONLY) {
            break;
        }
        let block = match version {
            Version::Five => rar5_block(src, at, &mut crypt, keys),
            Version::Four => rar4_block(src, at, &mut crypt, keys),
        };
        let block = match block {
            Err(Stop::Need(_)) if walk == Walk::Start && out.quick_open.is_some() && !out.encrypted_headers => {
                out.partial = true;
                break;
            }
            other => other?,
        };
        if block.next <= at {
            break;
        }
        match block.kind {
            Kind::Main { number, first, volume, quick_open, encrypted } => {
                out.number = number;
                out.first = first;
                out.volume = volume;
                out.quick_open = quick_open.map(|q| at + q);
                if encrypted {
                    // RAR 4 announces encrypted headers on its main header; RAR 5 with a
                    // crypt block, handled in `rar5_block`.
                    keys.password().ok_or(Stop::Encrypted)?;
                    crypt = HeaderKey::Rar4 { verified: false };
                    out.encrypted_headers = true;
                }
            }
            Kind::Crypt => out.encrypted_headers = true,
            Kind::File(file) => {
                let stop = match walk {
                    Walk::First => !file.dir,
                    Walk::Volume | Walk::Start => file.continues,
                    Walk::Joined => false,
                };
                out.blocks.push(file);
                if stop {
                    at = block.next;
                    break;
                }
            }
            Kind::End => {
                at = block.next;
                if walk != Walk::Joined || size.is_none_or(|s| s.saturating_sub(at) < JOIN_MIN) {
                    break;
                }
                // The next volume's marker follows in a joined split.
                let rest = Offset { src, by: at };
                let (v, start) = signature(&rest)?;
                version = v;
                at += start;
                crypt = HeaderKey::None;
                continue;
            }
            Kind::Service(_) | Kind::Other => {}
        }
        at = block.next;
    }
    out.next = at;
    if let (Some(size), Some(last)) = (size, out.blocks.last())
        && matches!(walk, Walk::Volume | Walk::Start)
        && last.data + last.len > size
    {
        return Err(Stop::Bad("volume data runs past its size"));
    }
    Ok(out)
}

/// A volume's end: its end-of-archive block and, for RAR 5, the quick-open copies of its
/// file headers. `span` is how many trailing bytes are in hand; `quick_open` is where the
/// volume's head says the copies are, when it was read.
pub fn tail(src: &dyn Source, span: u64, quick_open: Option<u64>) -> Result<Tail, Stop> {
    let size = src.size().ok_or(Stop::Bad("volume size unknown"))?;
    let span = span.min(size);
    let bytes = src.read(size - span, span)?;
    let base = size - span;
    if let Some(end) = rar5_end(&bytes) {
        let found = match quick_open {
            Some(at) => Some((at, quick_open_at(src, at)?)),
            None => find_quick_open(&bytes, base, base + end as u64)?,
        };
        let more = bytes[end + 7] & 1 != 0;
        return Ok(Tail {
            version: Version::Five,
            more,
            number: None,
            quick_open: found.as_ref().map(|(at, _)| *at),
            blocks: found.map(|(_, blocks)| blocks),
        });
    }
    if let Some((more, number)) = rar4_end(&bytes) {
        return Ok(Tail {
            version: Version::Four,
            more,
            number,
            blocks: None,
            quick_open: None,
        });
    }
    Err(Stop::Bad("no end-of-archive block"))
}

/// The RAR 5 file blocks whose headers start in `[from, to)`, walked header to header.
pub fn blocks_between(src: &dyn Source, from: u64, to: u64, keys: &Keys) -> Result<Vec<Block>, Stop> {
    let mut blocks = Vec::new();
    let mut at = from;
    let mut key = HeaderKey::None;
    while at < to && blocks.len() < MAX_BLOCKS {
        let block = rar5_block(src, at, &mut key, keys)?;
        if block.next <= at {
            break;
        }
        if let Kind::File(file) = block.kind {
            blocks.push(file);
        }
        at = block.next;
    }
    Ok(blocks)
}

/// Volumes cut to an exact size may pad past their end block.
const END_PADDING: usize = 256;

/// The last RAR 5 end block near the bytes' end: CRC, size 3, type 5, flags, end flags.
fn rar5_end(b: &[u8]) -> Option<usize> {
    let last = b.len().checked_sub(8)?;
    (last.saturating_sub(END_PADDING)..=last).rev().find(|&at| {
        let h = &b[at..at + 8];
        h[4] == 3 && h[5] == 5 && crc32(&h[4..], 0) == u32::from_le_bytes(h[..4].try_into().expect("4 bytes"))
    })
}

/// The last RAR 4 end block near the bytes' end: whether more volumes follow, and the
/// ordinal.
fn rar4_end(b: &[u8]) -> Option<(bool, Option<u32>)> {
    let last = b.len().checked_sub(7)?;
    for at in (last.saturating_sub(END_PADDING)..=last).rev() {
        let h = &b[at..];
        // 7 bytes, then a data CRC, an ordinal and 7 reserved bytes as its flags say.
        let len = u16::from_le_bytes([h[5], h[6]]) as usize;
        if h[2] != 0x7b || !(7..=20).contains(&len) || len > h.len() {
            continue;
        }
        let h = &h[..len];
        if crc32(&h[2..], 0) & 0xffff != u16::from_le_bytes([h[0], h[1]]) as u32 {
            continue;
        }
        let flags = u16::from_le_bytes([h[3], h[4]]);
        let mut p = 7;
        if flags & 0x0002 != 0 {
            p += 4;
        }
        let number = (flags & 0x0008 != 0 && p + 2 <= len).then(|| u16::from_le_bytes([h[p], h[p + 1]]) as u32);
        return Some((flags & 0x0001 != 0, number));
    }
    None
}

/// Finds the quick-open block that ends where the end block starts, scanning back
/// through the bytes in hand: where it starts, and its blocks. `None` when it isn't there
/// (a recovery record sits there instead, or it starts before the bytes in hand).
fn find_quick_open(b: &[u8], base: u64, end: u64) -> Result<Option<(u64, Vec<Block>)>, Stop> {
    let stop = (end - base) as usize;
    for p in (0..stop.saturating_sub(10)).rev() {
        let Some((size, fields)) = vint(b, p + 4) else { continue };
        if !(3..=4096).contains(&size) || b.get(fields) != Some(&3) {
            continue;
        }
        let Some(header) = rar5_header(b, p) else { continue };
        if p as u64 + header.len + header.data == stop as u64
            && matches!(&header.kind, Kind::Service(name) if name == "QO")
        {
            return quick_open_records(b, p, header, base).map(|blocks| Some((base + p as u64, blocks)));
        }
    }
    Ok(None)
}

/// The quick-open block whose head says where it is.
fn quick_open_at(src: &dyn Source, at: u64) -> Result<Vec<Block>, Stop> {
    let window = src.read(at, WINDOW)?;
    let (size, fields) = vint(&window, 4).ok_or(Stop::Bad("short quick-open header"))?;
    if size == 0 || size > MAX_HEADER {
        return Err(Stop::Bad("quick-open header size"));
    }
    let len = fields as u64 + size;
    let window = if len > window.len() as u64 { src.read(at, len)? } else { window };
    let header = rar5_header(&window, 0).ok_or(Stop::Bad("quick-open header"))?;
    if !matches!(&header.kind, Kind::Service(name) if name == "QO") {
        return Err(Stop::Bad("no quick-open block where the head says"));
    }
    // Copies of file headers, a few hundred bytes a file.
    if header.data > MAX_HEADER {
        return Err(Stop::Bad("quick-open data size"));
    }
    let whole = src.read(at, header.len + header.data)?;
    quick_open_records(&whole, 0, header, at)
}

/// The file headers copied in the quick-open block at `p` of `b`, placed where the
/// originals are.
fn quick_open_records(b: &[u8], p: usize, header: Header, base: u64) -> Result<Vec<Block>, Stop> {
    let header_end = p + header.len as usize;
    let records_end = header_end + header.data as usize;
    if records_end > b.len() {
        return Err(Stop::Bad("quick-open data cut short"));
    }
    let block_at = base + p as u64;
    let mut blocks = Vec::new();
    let mut r = header_end;
    while r + 4 < records_end {
        let (size, fields) = vint(b, r + 4).ok_or(Stop::Bad("quick-open record"))?;
        let end = fields + size as usize;
        if end > records_end || crc32(&b[r + 4..end], 0) != le32(b, r) {
            return Err(Stop::Bad("quick-open record crc"));
        }
        let (_, c) = vint(b, fields).ok_or(Stop::Bad("quick-open record"))?;
        let (offset, c) = vint(b, c).ok_or(Stop::Bad("quick-open record"))?;
        let (len, c) = vint(b, c).ok_or(Stop::Bad("quick-open record"))?;
        let copy = b.get(c..c + len as usize).ok_or(Stop::Bad("quick-open record"))?;
        let original = block_at.checked_sub(offset).ok_or(Stop::Bad("quick-open offset"))?;
        let header = rar5_header(copy, 0).ok_or(Stop::Bad("quick-open copy"))?;
        if let Kind::File(mut file) = header.kind {
            file.at = original;
            file.data = original + header.len;
            blocks.push(file);
        }
        r = end;
    }
    Ok(blocks)
}

enum HeaderKey {
    None,
    Rar5([u8; 32]),
    Rar4 { verified: bool },
}

enum Kind {
    Main { number: Option<u32>, first: bool, volume: bool, quick_open: Option<u64>, encrypted: bool },
    Crypt,
    File(Block),
    /// A service block (quick-open copies, recovery record, comment), by name.
    Service(String),
    End,
    Other,
}

struct Parsed {
    kind: Kind,
    next: u64,
}

/// A parsed header: what it is, and its length from its CRC to its last byte.
struct Header {
    kind: Kind,
    len: u64,
    data: u64,
}

fn rar5_block(src: &dyn Source, at: u64, key: &mut HeaderKey, keys: &Keys) -> Result<Parsed, Stop> {
    if let HeaderKey::Rar5(k) = key {
        let k = *k;
        let window = src.read(at, 16 + WINDOW)?;
        if window.len() < 32 {
            return Err(Stop::Bad("short encrypted header"));
        }
        let iv: [u8; 16] = window[..16].try_into().expect("16 bytes");
        let mut first = [0u8; 16];
        first.copy_from_slice(&window[16..32]);
        decrypt_cbc(&k, &iv, &mut first);
        let (size, fields) = vint(&first, 4).ok_or(Stop::BadPassword)?;
        if size == 0 || size > MAX_HEADER {
            return Err(Stop::BadPassword);
        }
        let plain_len = fields as u64 + size;
        let enc_len = plain_len.div_ceil(16) * 16;
        let whole = if 16 + enc_len <= window.len() as u64 { window } else { src.read(at, 16 + enc_len)? };
        let mut plain = whole.get(16..16 + enc_len as usize).ok_or(Stop::Bad("short encrypted header"))?.to_vec();
        decrypt_cbc(&k, &iv, &mut plain);
        let header = rar5_header(&plain, 0).ok_or(Stop::Bad("encrypted header"))?;
        return Ok(finish(header, at, at + 16 + enc_len));
    }
    let mut window = src.read(at, WINDOW)?;
    let (size, fields) = vint(&window, 4).ok_or(Stop::Bad("short header"))?;
    if size == 0 || size > MAX_HEADER {
        return Err(Stop::Bad("header size"));
    }
    let len = fields as u64 + size;
    if len > window.len() as u64 {
        window = src.read(at, len)?;
        if (window.len() as u64) < len {
            return Err(Stop::Bad("header runs past the volume"));
        }
    }
    let header = rar5_header(&window, 0).ok_or(Stop::Bad("header"))?;
    let crypt_record = match &header.kind {
        Kind::Crypt => Some(crypt_header(&window[..len as usize])),
        _ => None,
    };
    let parsed = finish(header, at, at + len);
    if let Some(record) = crypt_record {
        let (kdf, salt, check) = record.ok_or(Stop::Bad("crypt header"))?;
        let k = keys.rar5(&salt, kdf)?;
        if check.is_some_and(|c| c != k.check) {
            return Err(Stop::BadPassword);
        }
        *key = HeaderKey::Rar5(k.key);
    }
    Ok(parsed)
}

fn finish(header: Header, at: u64, data_at: u64) -> Parsed {
    let next = data_at + header.data;
    let kind = match header.kind {
        Kind::File(mut file) => {
            file.at = at;
            file.data = data_at;
            Kind::File(file)
        }
        other => other,
    };
    Parsed { kind, next }
}

/// A RAR 5 header from its CRC on, checked; `None` when it doesn't parse.
fn rar5_header(b: &[u8], p: usize) -> Option<Header> {
    let (size, start) = vint(b, p + 4)?;
    let end = start.checked_add(size as usize)?;
    if end > b.len() || crc32(&b[p + 4..end], 0) != le32(b, p) {
        return None;
    }
    let (kind, q) = vint(b, start)?;
    let (flags, mut q) = vint(b, q)?;
    let mut extra = 0;
    if flags & 0x01 != 0 {
        (extra, q) = vint(b, q)?;
    }
    let mut data = 0;
    if flags & 0x02 != 0 {
        (data, q) = vint(b, q)?;
    }
    let body_end = end.checked_sub(extra as usize)?;
    let kind = match kind {
        1 => {
            let (archive, r) = vint(b, q)?;
            let number = if archive & 0x02 != 0 { Some(vint(b, r)?.0 as u32) } else { None };
            let mut quick_open = None;
            let mut e = body_end;
            while e < end {
                let (len, r) = vint(b, e)?;
                let record_end = r.checked_add(len as usize)?;
                let (kind, r) = vint(b, r)?;
                if kind == 1 {
                    let (located, r) = vint(b, r)?;
                    if located & 1 != 0 {
                        let (offset, _) = vint(b, r)?;
                        quick_open = (offset != 0).then_some(offset);
                    }
                }
                e = record_end;
            }
            Kind::Main {
                number,
                first: number.is_none(),
                volume: archive & 0x01 != 0,
                quick_open,
                encrypted: false,
            }
        }
        2 => rar5_file(b, q, body_end, end, flags, data).map_or(Kind::Other, Kind::File),
        3 => rar5_file(b, q, body_end, end, flags, data).map_or(Kind::Other, |s| Kind::Service(s.name)),
        4 => Kind::Crypt,
        5 => Kind::End,
        _ => Kind::Other,
    };
    Some(Header {
        kind,
        len: (end - p) as u64,
        data,
    })
}

/// The crypt header's KDF exponent, salt and password check.
fn crypt_header(b: &[u8]) -> Option<(u8, [u8; 16], Option<[u8; 12]>)> {
    let (size, fields) = vint(b, 4)?;
    let (_, q) = vint(b, fields)?;
    let (flags, q) = vint(b, q)?;
    let q = if flags & 1 != 0 { vint(b, q)?.1 } else { q };
    let (version, q) = vint(b, q)?;
    let (record_flags, q) = vint(b, q)?;
    if version != 0 || q + 17 > fields + size as usize {
        return None;
    }
    let kdf = b[q];
    let salt = b[q + 1..q + 17].try_into().ok()?;
    let check = if record_flags & 1 != 0 { b.get(q + 17..q + 29)?.try_into().ok() } else { None };
    Some((kdf, salt, check))
}

fn rar5_file(b: &[u8], q: usize, body_end: usize, end: usize, flags: u64, data: u64) -> Option<Block> {
    let (file_flags, q) = vint(b, q)?;
    let (size, q) = vint(b, q)?;
    let (_, mut q) = vint(b, q)?;
    if file_flags & 0x02 != 0 {
        q += 4;
    }
    if file_flags & 0x04 != 0 {
        q += 4;
    }
    let (compression, q) = vint(b, q)?;
    let (_, q) = vint(b, q)?;
    let (name_len, q) = vint(b, q)?;
    let name_end = q.checked_add(name_len as usize)?;
    if name_end > body_end {
        return None;
    }
    let name = String::from_utf8_lossy(&b[q..name_end]).into_owned();
    let mut encrypted = false;
    let mut crypt = None;
    let mut e = body_end;
    while e < end {
        let (len, r) = vint(b, e)?;
        if len == 0 {
            break;
        }
        let record_end = r.checked_add(len as usize)?;
        let (kind, r) = vint(b, r)?;
        if kind == 1 {
            encrypted = true;
            crypt = file_crypt(b, r, record_end.min(end));
        }
        e = record_end;
    }
    Some(Block {
        name,
        size,
        at: 0,
        data: 0,
        len: data,
        continued: flags & 0x08 != 0,
        continues: flags & 0x10 != 0,
        dir: file_flags & 0x01 != 0,
        stored: (compression >> 7) & 7 == 0,
        solid: compression & 0x40 != 0,
        encrypted,
        crypt,
    })
}

fn file_crypt(b: &[u8], p: usize, end: usize) -> Option<Crypt> {
    let (version, p) = vint(b, p)?;
    let (flags, p) = vint(b, p)?;
    if version != 0 || p + 33 > end {
        return None;
    }
    let check = if flags & 1 != 0 { b.get(p + 33..p + 45)?.try_into().ok() } else { None };
    Some(Crypt::Rar5 {
        kdf_log2: b[p],
        salt: b[p + 1..p + 17].try_into().ok()?,
        iv: b[p + 17..p + 33].try_into().ok()?,
        check,
    })
}

fn rar4_block(src: &dyn Source, at: u64, key: &mut HeaderKey, keys: &Keys) -> Result<Parsed, Stop> {
    if let HeaderKey::Rar4 { verified } = key {
        let window = src.read(at, 8 + WINDOW)?;
        if window.len() < 24 {
            return Err(Stop::Bad("short encrypted header"));
        }
        let salt: [u8; 8] = window[..8].try_into().expect("8 bytes");
        let (k, iv) = keys.rar4(&salt)?;
        let bad = |verified: bool| if verified { Stop::Bad("encrypted header crc") } else { Stop::BadPassword };
        let mut first = [0u8; 16];
        first.copy_from_slice(&window[8..24]);
        decrypt_cbc(&k, &iv, &mut first);
        let size = u16::from_le_bytes([first[5], first[6]]) as u64;
        if size < 7 {
            return Err(bad(*verified));
        }
        let enc_len = size.div_ceil(16) * 16;
        let whole = if 8 + enc_len <= window.len() as u64 { window } else { src.read(at, 8 + enc_len)? };
        let Some(cipher) = whole.get(8..8 + enc_len as usize) else {
            return Err(bad(*verified));
        };
        let mut plain = cipher.to_vec();
        decrypt_cbc(&k, &iv, &mut plain);
        if crc32(&plain[2..size as usize], 0) & 0xffff != u16::from_le_bytes([plain[0], plain[1]]) as u32 {
            return Err(bad(*verified));
        }
        *verified = true;
        let header = rar4_header(&plain[..size as usize]).ok_or(Stop::Bad("header"))?;
        return Ok(finish(header, at, at + 8 + enc_len));
    }
    let mut window = src.read(at, WINDOW)?;
    if window.len() < 7 {
        return Err(Stop::Bad("short header"));
    }
    let size = u16::from_le_bytes([window[5], window[6]]) as u64;
    if size < 7 {
        return Err(Stop::Bad("header size"));
    }
    if size > window.len() as u64 {
        window = src.read(at, size)?;
        if (window.len() as u64) < size {
            return Err(Stop::Bad("header runs past the volume"));
        }
    }
    let header = rar4_header(&window[..size as usize]).ok_or(Stop::Bad("header"))?;
    Ok(finish(header, at, at + size))
}

/// A RAR 4 header, its CRC checked.
fn rar4_header(b: &[u8]) -> Option<Header> {
    let kind = b[2];
    let flags = u16::from_le_bytes([b[3], b[4]]);
    if crc32(&b[2..], 0) & 0xffff != u16::from_le_bytes([b[0], b[1]]) as u32 {
        return None;
    }
    let mut data = 0u64;
    if flags & 0x8000 != 0 {
        data = le32(b, 7) as u64;
    }
    if matches!(kind, 0x74 | 0x7a) && flags & 0x0100 != 0 && b.len() >= 36 {
        data += (le32(b, 32) as u64) << 32;
    }
    let kind = match kind {
        0x73 => Kind::Main {
            number: None,
            first: flags & 0x0100 != 0,
            volume: flags & 0x0001 != 0,
            quick_open: None,
            encrypted: flags & 0x0080 != 0,
        },
        0x74 => rar4_file(b, flags, data).map_or(Kind::Other, Kind::File),
        0x7b => Kind::End,
        _ => Kind::Other,
    };
    Some(Header {
        kind,
        len: b.len() as u64,
        data,
    })
}

fn rar4_file(b: &[u8], flags: u16, data: u64) -> Option<Block> {
    if b.len() < 32 {
        return None;
    }
    let mut size = le32(b, 11) as u64;
    let method = b[25].wrapping_sub(0x30);
    let name_len = u16::from_le_bytes([b[26], b[27]]) as usize;
    let mut p = 32;
    if flags & 0x0100 != 0 {
        size += (le32(b, 36) as u64) << 32;
        p += 8;
    }
    let name = b.get(p..p + name_len)?;
    let name = &name[..memchr::memchr(0, name).unwrap_or(name.len())];
    let name = String::from_utf8_lossy(name).replace('\\', "/");
    p += name_len;
    let encrypted = flags & 0x0004 != 0;
    let crypt = if encrypted && flags & 0x0400 != 0 {
        Some(Crypt::Rar4 {
            salt: b.get(p..p + 8)?.try_into().ok()?,
        })
    } else {
        None
    };
    let dir = flags & 0x00e0 == 0x00e0;
    Some(Block {
        name,
        size,
        at: 0,
        data: 0,
        len: data,
        continued: flags & 0x0001 != 0,
        continues: flags & 0x0002 != 0,
        dir,
        stored: method == 0 && !dir,
        solid: flags & 0x0010 != 0,
        encrypted,
        crypt,
    })
}

/// A view of a source from `by` on.
struct Offset<'a> {
    src: &'a dyn Source,
    by: u64,
}

impl Source for Offset<'_> {
    fn size(&self) -> Option<u64> {
        self.src.size().map(|s| s.saturating_sub(self.by))
    }

    fn read(&self, start: u64, len: u64) -> Result<Cow<'_, [u8]>, Stop> {
        self.src.read(self.by + start, len)
    }
}

/// A RAR 5 variable-length number and where it ends.
fn vint(b: &[u8], mut p: usize) -> Option<(u64, usize)> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let byte = *b.get(p)?;
        p += 1;
        value |= ((byte & 0x7f) as u64) << shift.min(63);
        if byte & 0x80 == 0 {
            return Some((value, p));
        }
    }
    None
}

fn le32(b: &[u8], p: usize) -> u32 {
    u32::from_le_bytes(b[p..p + 4].try_into().expect("4 bytes"))
}
