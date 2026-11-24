//! 7z headers: where each file's bytes are in the archive when they are stored (copied,
//! or AES-encrypted without compression). The header is often LZMA-compressed, sometimes
//! encrypted too.

use super::crypto::{Keys, decrypt_cbc};
use super::{Crypt, Source, Stop};
use crate::yenc::crc32;

const SIGNATURE: &[u8] = &[0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c];
const SIGNATURE_HEADER: u64 = 32;
const SFX_SCAN: u64 = 1 << 20;
/// A header past this is not one this reader will hold in memory.
const MAX_HEADER: u64 = 64 << 20;

const END: u8 = 0x00;
const HEADER: u8 = 0x01;
const MAIN_STREAMS: u8 = 0x04;
const FILES: u8 = 0x05;
const PACK_INFO: u8 = 0x06;
const UNPACK_INFO: u8 = 0x07;
const SUBSTREAMS: u8 = 0x08;
const SIZE: u8 = 0x09;
const CRC: u8 = 0x0a;
const FOLDER: u8 = 0x0b;
const CODERS_UNPACK_SIZE: u8 = 0x0c;
const NUM_UNPACK_STREAM: u8 = 0x0d;
const EMPTY_STREAM: u8 = 0x0e;
const EMPTY_FILE: u8 = 0x0f;
const NAME: u8 = 0x11;
const ENCODED_HEADER: u8 = 0x17;

const COPY: &[u8] = &[0x00];
const LZMA: &[u8] = &[0x03, 0x01, 0x01];
const AES: &[u8] = &[0x06, 0xf1, 0x07, 0x01];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct File {
    pub name: String,
    pub size: u64,
    pub dir: bool,
    /// Where its bytes are in the archive: the file's own bytes when copied, the folder's
    /// packed bytes when encrypted.
    pub offset: u64,
    pub len: u64,
    pub stored: bool,
    pub encrypted: bool,
    pub crypt: Option<Crypt>,
}

/// Where the header is, from the signature header at the archive's start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Start {
    /// Where packed streams are counted from.
    pub base: u64,
    pub header: u64,
    pub header_len: u64,
    pub header_crc: u32,
}

pub fn start(src: &dyn Source) -> Result<Start, Stop> {
    let scan = src.size().map_or(SFX_SCAN, |s| s.min(SFX_SCAN)).min(64 << 10);
    let head = src.read(0, scan)?;
    let at = memchr::memmem::find(&head, SIGNATURE).ok_or(Stop::Bad("7z signature not found"))? as u64;
    let sig = src.read(at, SIGNATURE_HEADER)?;
    if (sig.len() as u64) < SIGNATURE_HEADER {
        return Err(Stop::Bad("short 7z signature header"));
    }
    if crc32(&sig[12..32], 0) != u32::from_le_bytes(sig[8..12].try_into().expect("4 bytes")) {
        return Err(Stop::Bad("7z start header crc"));
    }
    let u64_at = |p: usize| u64::from_le_bytes(sig[p..p + 8].try_into().expect("8 bytes"));
    let base = at + SIGNATURE_HEADER;
    Ok(Start {
        base,
        header: base + u64_at(12),
        header_len: u64_at(20),
        header_crc: u32::from_le_bytes(sig[28..32].try_into().expect("4 bytes")),
    })
}

/// Every file, given the archive's start (all volumes joined).
pub fn files(src: &dyn Source, start: &Start, keys: &Keys) -> Result<Vec<File>, Stop> {
    if start.header_len > MAX_HEADER {
        return Err(Stop::Bad("7z header too large"));
    }
    let bytes = src.read(start.header, start.header_len)?;
    if (bytes.len() as u64) < start.header_len {
        return Err(Stop::Bad("7z header runs past the archive"));
    }
    if crc32(&bytes, 0) != start.header_crc {
        return Err(Stop::Bad("7z header crc"));
    }
    let mut header = bytes.into_owned();
    let mut r = Reader::new(&header);
    let mut id = r.byte()?;
    if id == ENCODED_HEADER {
        let streams = streams_info(&mut r)?;
        let [folder] = streams.folders.as_slice() else {
            return Err(Stop::Bad("7z encoded header has more than one folder"));
        };
        let encrypted = folder.coders.iter().any(|c| c.id == AES);
        let decoded = match decode(src, &streams, start.base, keys) {
            Err(Stop::Bad(_)) if encrypted && keys.password().is_some() => return Err(Stop::BadPassword),
            other => other?,
        };
        header = decoded;
        r = Reader::new(&header);
        id = r.byte()?;
        if id != HEADER && encrypted {
            return Err(Stop::BadPassword);
        }
    }
    if id != HEADER {
        return Err(Stop::Bad("7z header id"));
    }
    let mut streams = Streams::default();
    let mut names = Vec::new();
    id = r.byte()?;
    if id == MAIN_STREAMS {
        streams = streams_info(&mut r)?;
        id = r.byte()?;
    }
    if id == FILES {
        names = files_info(&mut r)?;
    }
    build(&streams, &names, start.base)
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn new(b: &'a [u8]) -> Reader<'a> {
        Reader { b, at: 0 }
    }

    fn byte(&mut self) -> Result<u8, Stop> {
        let v = *self.b.get(self.at).ok_or(Stop::Bad("7z header cut short"))?;
        self.at += 1;
        Ok(v)
    }

    fn bytes(&mut self, n: usize) -> Result<&'a [u8], Stop> {
        let v = self.b.get(self.at..self.at + n).ok_or(Stop::Bad("7z header cut short"))?;
        self.at += n;
        Ok(v)
    }

    fn u32(&mut self) -> Result<u32, Stop> {
        Ok(u32::from_le_bytes(self.bytes(4)?.try_into().expect("4 bytes")))
    }

    /// 7z's variable-length number: the first byte's leading ones count the bytes after.
    fn number(&mut self) -> Result<u64, Stop> {
        let first = self.byte()?;
        let mut mask = 0x80u8;
        let mut value = 0u64;
        for i in 0..8 {
            if first & mask == 0 {
                return Ok(value | (((first & mask.wrapping_sub(1)) as u64) << (8 * i)));
            }
            value |= (self.byte()? as u64) << (8 * i);
            mask >>= 1;
        }
        Ok(value)
    }

    fn count(&mut self) -> Result<usize, Stop> {
        let n = self.number()?;
        // Each counted thing takes at least a bit of header.
        if n > (self.b.len() as u64 + 1) * 8 {
            return Err(Stop::Bad("7z count past the header"));
        }
        Ok(n as usize)
    }

    fn bits(&mut self, count: usize) -> Result<Vec<bool>, Stop> {
        let mut out = Vec::with_capacity(count);
        let mut byte = 0;
        for i in 0..count {
            if i % 8 == 0 {
                byte = self.byte()?;
            }
            out.push(byte & (0x80 >> (i % 8)) != 0);
        }
        Ok(out)
    }

    fn optional_bits(&mut self, count: usize) -> Result<Vec<bool>, Stop> {
        if self.byte()? != 0 { Ok(vec![true; count]) } else { self.bits(count) }
    }

    fn skip_digests(&mut self, count: usize) -> Result<(), Stop> {
        for defined in self.optional_bits(count)? {
            if defined {
                self.u32()?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct Coder {
    id: Vec<u8>,
    ins: usize,
    outs: usize,
    props: Vec<u8>,
}

#[derive(Debug, Clone, Default)]
struct Folder {
    coders: Vec<Coder>,
    ins: usize,
    outs: usize,
    binds: Vec<(usize, usize)>,
    packed: Vec<usize>,
    sizes: Vec<u64>,
}

impl Folder {
    fn packed_streams(&self) -> usize {
        self.ins - self.binds.len()
    }

    fn out_bound(&self, i: usize) -> bool {
        self.binds.iter().any(|&(_, out)| out == i)
    }

    /// The size of the output no other coder consumes.
    fn unpack_size(&self) -> u64 {
        (0..self.sizes.len())
            .rev()
            .find(|&i| !self.out_bound(i))
            .map_or(0, |i| self.sizes[i])
    }
}

#[derive(Debug, Default)]
struct Streams {
    pack_position: u64,
    pack_sizes: Vec<u64>,
    folders: Vec<Folder>,
    per_folder: Vec<usize>,
    sizes: Vec<u64>,
}

fn streams_info(r: &mut Reader) -> Result<Streams, Stop> {
    let mut s = Streams::default();
    let mut id = r.byte()?;
    if id == PACK_INFO {
        s.pack_position = r.number()?;
        let count = r.count()?;
        id = r.byte()?;
        if id == SIZE {
            for _ in 0..count {
                s.pack_sizes.push(r.number()?);
            }
            id = r.byte()?;
        }
        if id == CRC {
            r.skip_digests(count)?;
            id = r.byte()?;
        }
        if id != END {
            return Err(Stop::Bad("7z pack info"));
        }
        id = r.byte()?;
    }
    if id == UNPACK_INFO {
        if r.byte()? != FOLDER {
            return Err(Stop::Bad("7z folders"));
        }
        let count = r.count()?;
        if r.byte()? != 0 {
            return Err(Stop::Bad("7z external folders"));
        }
        for _ in 0..count {
            s.folders.push(folder(r)?);
        }
        if r.byte()? != CODERS_UNPACK_SIZE {
            return Err(Stop::Bad("7z unpack sizes"));
        }
        for f in &mut s.folders {
            for _ in 0..f.outs {
                f.sizes.push(r.number()?);
            }
        }
        id = r.byte()?;
        if id == CRC {
            r.skip_digests(count)?;
            id = r.byte()?;
        }
        if id != END {
            return Err(Stop::Bad("7z unpack info"));
        }
        id = r.byte()?;
    }
    s.per_folder = vec![1; s.folders.len()];
    if id == SUBSTREAMS {
        id = r.byte()?;
        if id == NUM_UNPACK_STREAM {
            for n in &mut s.per_folder {
                *n = r.count()?;
            }
            id = r.byte()?;
        }
        for (f, &n) in s.folders.iter().zip(&s.per_folder) {
            if n == 0 {
                continue;
            }
            let mut sum = 0;
            for _ in 1..n {
                let size = if id == SIZE { r.number()? } else { 0 };
                s.sizes.push(size);
                sum += size;
            }
            s.sizes.push(f.unpack_size().saturating_sub(sum));
        }
        if id == SIZE {
            id = r.byte()?;
        }
        if id == CRC {
            let total = s.per_folder.iter().sum();
            r.skip_digests(total)?;
            id = r.byte()?;
        }
        if id != END {
            return Err(Stop::Bad("7z substreams"));
        }
        id = r.byte()?;
    } else {
        s.sizes = s.folders.iter().map(Folder::unpack_size).collect();
    }
    if id != END {
        return Err(Stop::Bad("7z streams info"));
    }
    Ok(s)
}

fn folder(r: &mut Reader) -> Result<Folder, Stop> {
    let mut f = Folder::default();
    for _ in 0..r.count()? {
        let flags = r.byte()?;
        let id = r.bytes((flags & 0x0f) as usize)?.to_vec();
        let (ins, outs) = if flags & 0x10 != 0 { (r.count()?, r.count()?) } else { (1, 1) };
        let props = if flags & 0x20 != 0 {
            let n = r.count()?;
            r.bytes(n)?.to_vec()
        } else {
            Vec::new()
        };
        f.ins += ins;
        f.outs += outs;
        f.coders.push(Coder { id, ins, outs, props });
    }
    for _ in 0..f.outs.saturating_sub(1) {
        let input = r.count()?;
        let output = r.count()?;
        f.binds.push((input, output));
    }
    let packed = f.packed_streams();
    if packed == 1 {
        if let Some(i) = (0..f.ins).find(|i| !f.binds.iter().any(|&(input, _)| input == *i)) {
            f.packed.push(i);
        }
    } else {
        for _ in 0..packed {
            f.packed.push(r.count()?);
        }
    }
    Ok(f)
}

struct Name {
    name: String,
    empty_stream: bool,
    empty_file: bool,
}

fn files_info(r: &mut Reader) -> Result<Vec<Name>, Stop> {
    let count = r.count()?;
    let mut files: Vec<Name> = (0..count)
        .map(|_| Name {
            name: String::new(),
            empty_stream: false,
            empty_file: false,
        })
        .collect();
    loop {
        let property = r.byte()?;
        if property == END {
            break;
        }
        let size = r.number()? as usize;
        let end = r.at.checked_add(size).filter(|&e| e <= r.b.len()).ok_or(Stop::Bad("7z file property"))?;
        match property {
            EMPTY_STREAM => {
                for (f, empty) in files.iter_mut().zip(r.bits(count)?) {
                    f.empty_stream = empty;
                }
            }
            EMPTY_FILE => {
                let empties = files.iter().filter(|f| f.empty_stream).count();
                let mut bits = r.bits(empties)?.into_iter();
                for f in files.iter_mut().filter(|f| f.empty_stream) {
                    f.empty_file = bits.next().unwrap_or(false);
                }
            }
            NAME => {
                if r.byte()? != 0 {
                    return Err(Stop::Bad("7z external names"));
                }
                let units: Vec<u16> = r.b[r.at..end].as_chunks::<2>().0.iter().map(|&c| u16::from_le_bytes(c)).collect();
                for (f, name) in files.iter_mut().zip(units.split(|&u| u == 0)) {
                    f.name = String::from_utf16_lossy(name).replace('\\', "/");
                }
            }
            _ => {}
        }
        r.at = end;
    }
    Ok(files)
}

/// Where folder `index`'s packed bytes start, and which packed stream is its first.
fn pack_start(s: &Streams, index: usize) -> (u64, usize) {
    let first: usize = s.folders[..index].iter().map(Folder::packed_streams).sum();
    let offset = s.pack_position + s.pack_sizes.iter().take(first).sum::<u64>();
    (offset, first)
}

/// Runs a folder's coders over its packed bytes: copy, LZMA and AES, as headers use.
fn decode(src: &dyn Source, s: &Streams, base: u64, keys: &Keys) -> Result<Vec<u8>, Stop> {
    let f = &s.folders[0];
    let mut ins: Vec<Option<Vec<u8>>> = vec![None; f.ins];
    let mut outs: Vec<Option<Vec<u8>>> = vec![None; f.outs];
    let (mut at, first) = pack_start(s, 0);
    for (i, &input) in f.packed.iter().enumerate() {
        let len = *s.pack_sizes.get(first + i).ok_or(Stop::Bad("7z pack sizes"))?;
        if len > MAX_HEADER {
            return Err(Stop::Bad("7z header too large"));
        }
        let bytes = src.read(base + at, len)?;
        *ins.get_mut(input).ok_or(Stop::Bad("7z packed stream"))? = Some(bytes.into_owned());
        at += len;
    }
    let (mut in_base, mut out_base) = (0, 0);
    for c in &f.coders {
        if c.outs != 1 || c.ins != 1 {
            return Err(Stop::Bad("7z coder streams"));
        }
        let input = match ins[in_base].take() {
            Some(b) => b,
            None => {
                let (_, out) = *f.binds.iter().find(|&&(i, _)| i == in_base).ok_or(Stop::Bad("7z unbound input"))?;
                outs.get_mut(out).and_then(Option::take).ok_or(Stop::Bad("7z coder order"))?
            }
        };
        let size = *f.sizes.get(out_base).ok_or(Stop::Bad("7z unpack sizes"))?;
        outs[out_base] = Some(run(c, input, size, keys)?);
        in_base += c.ins;
        out_base += c.outs;
    }
    (0..f.outs)
        .find(|&i| !f.out_bound(i))
        .and_then(|i| outs[i].take())
        .ok_or(Stop::Bad("7z folder output"))
}

fn run(c: &Coder, mut input: Vec<u8>, size: u64, keys: &Keys) -> Result<Vec<u8>, Stop> {
    if c.id == COPY {
        input.truncate(size as usize);
        return Ok(input);
    }
    if c.id == LZMA {
        if c.props.len() < 5 {
            return Err(Stop::Bad("7z LZMA properties"));
        }
        let mut stream = c.props[..5].to_vec();
        stream.extend_from_slice(&input);
        let mut out = Vec::with_capacity(size as usize);
        let options = lzma_rs::decompress::Options {
            unpacked_size: lzma_rs::decompress::UnpackedSize::UseProvided(Some(size)),
            memlimit: None,
            allow_incomplete: false,
        };
        lzma_rs::lzma_decompress_with_options(&mut stream.as_slice(), &mut out, &options)
            .map_err(|_| Stop::Bad("7z LZMA"))?;
        return Ok(out);
    }
    if c.id == AES {
        let (cycles, salt, iv) = aes_props(&c.props)?;
        let key = keys.sevenzip(&salt, cycles)?;
        let whole = input.len() / 16 * 16;
        input.truncate(whole);
        decrypt_cbc(&key, &iv, &mut input);
        input.truncate(size as usize);
        return Ok(input);
    }
    Err(Stop::Bad("7z coder unsupported"))
}

/// An AES coder's KDF cycles, salt and IV.
fn aes_props(p: &[u8]) -> Result<(u8, Vec<u8>, [u8; 16]), Stop> {
    if p.len() < 2 || p[0] & 0xc0 == 0 {
        return Err(Stop::Bad("7z AES properties"));
    }
    let salt_len = ((p[0] >> 7) & 1) as usize + (p[1] >> 4) as usize;
    let iv_len = ((p[0] >> 6) & 1) as usize + (p[1] & 0x0f) as usize;
    if p.len() != 2 + salt_len + iv_len {
        return Err(Stop::Bad("7z AES properties"));
    }
    let mut iv = [0u8; 16];
    iv[..iv_len].copy_from_slice(&p[2 + salt_len..]);
    Ok((p[0] & 0x3f, p[2..2 + salt_len].to_vec(), iv))
}

fn build(s: &Streams, names: &[Name], base: u64) -> Result<Vec<File>, Stop> {
    let mut out = Vec::with_capacity(names.len());
    let (mut folder, mut in_folder, mut offset, mut sub) = (0, 0, 0u64, 0);
    for n in names {
        if n.empty_stream {
            out.push(File {
                name: n.name.clone(),
                size: 0,
                dir: !n.empty_file,
                offset: 0,
                len: 0,
                stored: true,
                encrypted: false,
                crypt: None,
            });
            continue;
        }
        while folder < s.folders.len() && in_folder >= s.per_folder[folder] {
            folder += 1;
            in_folder = 0;
            offset = 0;
        }
        let Some(f) = s.folders.get(folder) else { break };
        let size = s.sizes.get(sub).copied().unwrap_or(0);
        let copy = f.coders.len() == 1 && f.coders[0].id == COPY;
        let aes = f.coders.iter().find(|c| c.id == AES);
        let compressed = f.coders.iter().any(|c| c.id != AES && c.id != COPY);
        let (pack, first) = pack_start(s, folder);
        let mut file = File {
            name: n.name.clone(),
            size,
            dir: false,
            offset: 0,
            len: 0,
            stored: false,
            encrypted: aes.is_some(),
            crypt: None,
        };
        if copy {
            file.offset = base + pack + offset;
            file.len = size;
            file.stored = true;
        } else if let (Some(aes), false) = (aes, compressed) {
            let (cycles, salt, iv) = aes_props(&aes.props)?;
            file.offset = base + pack;
            file.len = s.pack_sizes.iter().skip(first).take(f.packed_streams()).sum();
            file.stored = true;
            file.crypt = Some(Crypt::SevenZip {
                cycles,
                salt,
                iv,
                plain_offset: offset,
            });
        }
        out.push(file);
        offset += size;
        in_folder += 1;
        sub += 1;
    }
    Ok(out)
}
