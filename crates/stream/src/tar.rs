//! An uncompressed tar of other sources. Its layout is fixed by the entries' paths and
//! lengths alone, so every request gets the same bytes and any range of it can be served.

use crate::source::{FileInfo, Reader, Source};
use std::io;
use std::sync::Arc;
use std::time::Duration;

const BLOCK: u64 = 512;
/// The largest size a header's octal field holds; larger ones need a PAX record.
const OCTAL_SIZE: u64 = (1 << 33) - 1;
static ZEROS: [u8; 2 * BLOCK as usize] = [0; 2 * BLOCK as usize];

pub type Open = Box<dyn Fn() -> io::Result<Arc<dyn Source>> + Send + Sync>;

pub struct Entry {
    pub path: String,
    pub length: u64,
    /// Called when a reader reaches the entry, so only the files being read are open.
    pub open: Open,
}

pub struct Tar {
    name: String,
    parts: Arc<[Part]>,
    length: u64,
}

struct Part {
    start: u64,
    header: Vec<u8>,
    length: u64,
    open: Open,
}

impl Part {
    fn data(&self) -> u64 {
        self.start + self.header.len() as u64
    }
}

impl Tar {
    /// `mtime` is in seconds since the epoch.
    pub fn new(name: String, mtime: u64, entries: Vec<Entry>) -> Tar {
        let mut start = 0;
        let parts: Arc<[Part]> = entries
            .into_iter()
            .map(|e| {
                let header = header(&clean(&e.path), e.length, mtime);
                let part = Part {
                    start,
                    header,
                    length: e.length,
                    open: e.open,
                };
                start = part.data() + e.length.next_multiple_of(BLOCK);
                part
            })
            .collect();
        Tar {
            name,
            parts,
            length: start + 2 * BLOCK,
        }
    }

    fn reader(&self, background: bool) -> TarReader {
        TarReader {
            parts: self.parts.clone(),
            length: self.length,
            end: self.length,
            background,
            current: None,
        }
    }
}

impl Source for Tar {
    fn info(&self, _: Duration) -> io::Result<FileInfo> {
        Ok(FileInfo {
            name: self.name.clone(),
            length: self.length,
        })
    }

    fn open(&self) -> io::Result<Box<dyn Reader>> {
        Ok(Box::new(self.reader(false)))
    }

    fn open_background(&self) -> io::Result<Box<dyn Reader>> {
        Ok(Box::new(self.reader(true)))
    }
}

struct TarReader {
    parts: Arc<[Part]>,
    length: u64,
    end: u64,
    background: bool,
    current: Option<(usize, Box<dyn Reader>)>,
}

impl TarReader {
    fn entry(&mut self, index: usize) -> io::Result<&mut Box<dyn Reader>> {
        if self.current.as_ref().is_none_or(|(i, _)| *i != index) {
            self.current = None;
            let part = &self.parts[index];
            let source = (part.open)()?;
            let mut reader = match self.background {
                true => source.open_background()?,
                false => source.open()?,
            };
            reader.bound(self.end.saturating_sub(part.data()).min(part.length));
            self.current = Some((index, reader));
        }
        Ok(&mut self.current.as_mut().unwrap().1)
    }
}

impl Reader for TarReader {
    fn bound(&mut self, end: u64) {
        self.end = end;
    }

    fn read(
        &mut self,
        offset: u64,
        max: usize,
        sink: &mut dyn FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<usize> {
        if offset >= self.length {
            return Ok(0);
        }
        let Some(index) = self.parts.partition_point(|p| p.start <= offset).checked_sub(1) else {
            let n = max.min((self.length - offset) as usize).min(ZEROS.len());
            sink(&ZEROS[..n])?;
            return Ok(n);
        };
        let part = &self.parts[index];
        let (data, length) = (part.data(), part.length);
        if offset < data {
            let from = (offset - part.start) as usize;
            let n = max.min(part.header.len() - from);
            sink(&part.header[from..from + n])?;
            return Ok(n);
        }
        if offset < data + length {
            let max = max.min((data + length - offset) as usize);
            let n = self.entry(index)?.read(offset - data, max, sink)?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "an archived file ended early",
                ));
            }
            return Ok(n);
        }
        let next = self.parts.get(index + 1).map_or(self.length, |p| p.start);
        let n = max.min((next - offset) as usize).min(ZEROS.len());
        sink(&ZEROS[..n])?;
        Ok(n)
    }
}

/// Relative, with no component that climbs out of the folder it's extracted to.
fn clean(path: &str) -> String {
    path.split('/')
        .filter(|c| !matches!(*c, "" | "." | ".."))
        .collect::<Vec<_>>()
        .join("/")
}

/// The entry's header blocks: a PAX record first when the path or size doesn't fit.
fn header(path: &str, length: u64, mtime: u64) -> Vec<u8> {
    let mut records = String::new();
    if path.len() > 100 || !path.is_ascii() {
        records.push_str(&record("path", path));
    }
    if length > OCTAL_SIZE {
        records.push_str(&record("size", &length.to_string()));
    }
    let name = match records.is_empty() {
        true => path.to_string(),
        false => fallback(path),
    };
    let mut out = Vec::new();
    if !records.is_empty() {
        let pax_name = format!("PaxHeaders/{}", fallback(&name));
        out.extend(block(&pax_name, records.len() as u64, mtime, b'x'));
        out.extend(records.as_bytes());
        out.resize(out.len().next_multiple_of(BLOCK as usize), 0);
    }
    out.extend(block(&name, length, mtime, b'0'));
    out
}

/// `len key=value\n`, where `len` counts the whole record, itself included.
fn record(key: &str, value: &str) -> String {
    let rest = key.len() + value.len() + 3;
    let mut len = rest + 1;
    while len != rest + len.to_string().len() {
        len = rest + len.to_string().len();
    }
    format!("{len} {key}={value}\n")
}

/// The path's last part in ASCII, cut to fit a header, for readers without PAX.
fn fallback(path: &str) -> String {
    let last = path.rsplit('/').next().unwrap_or(path);
    let ascii: String = last.chars().map(|c| if c.is_ascii() { c } else { '_' }).collect();
    ascii[ascii.len().saturating_sub(90)..].to_string()
}

fn block(name: &str, size: u64, mtime: u64, kind: u8) -> [u8; BLOCK as usize] {
    let mut b = [0u8; BLOCK as usize];
    let name = name.as_bytes();
    b[..name.len().min(100)].copy_from_slice(&name[..name.len().min(100)]);
    octal(&mut b[100..108], 0o644);
    octal(&mut b[108..116], 0);
    octal(&mut b[116..124], 0);
    match size <= OCTAL_SIZE {
        true => octal(&mut b[124..136], size),
        false => {
            b[124] = 0x80;
            b[128..136].copy_from_slice(&size.to_be_bytes());
        }
    }
    octal(&mut b[136..148], mtime);
    b[148..156].fill(b' ');
    b[156] = kind;
    b[257..263].copy_from_slice(b"ustar\0");
    b[263..265].copy_from_slice(b"00");
    let sum: u32 = b.iter().map(|&x| u32::from(x)).sum();
    octal(&mut b[148..155], u64::from(sum));
    b
}

fn octal(field: &mut [u8], value: u64) {
    let digits = format!("{value:0width$o}", width = field.len() - 1);
    field[..digits.len()].copy_from_slice(digits.as_bytes());
    field[digits.len()] = 0;
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Bytes(Vec<u8>);

    impl Source for Bytes {
        fn info(&self, _: Duration) -> io::Result<FileInfo> {
            Ok(FileInfo {
                name: String::new(),
                length: self.0.len() as u64,
            })
        }

        fn open(&self) -> io::Result<Box<dyn Reader>> {
            Ok(Box::new(BytesReader(self.0.clone())))
        }
    }

    struct BytesReader(Vec<u8>);

    impl Reader for BytesReader {
        fn read(
            &mut self,
            offset: u64,
            max: usize,
            sink: &mut dyn FnMut(&[u8]) -> io::Result<()>,
        ) -> io::Result<usize> {
            let start = offset as usize;
            let end = (start + max.min(300)).min(self.0.len());
            sink(&self.0[start..end])?;
            Ok(end - start)
        }
    }

    fn entry(path: &str, data: Vec<u8>) -> Entry {
        let length = data.len() as u64;
        let source: Arc<dyn Source> = Arc::new(Bytes(data));
        Entry {
            path: path.into(),
            length,
            open: Box::new(move || Ok(source.clone())),
        }
    }

    fn read(tar: &Tar, start: u64) -> Vec<u8> {
        let mut reader = tar.open().unwrap();
        let mut out = Vec::new();
        let mut offset = start;
        loop {
            let n = reader
                .read(offset, 4096, &mut |b| {
                    out.extend_from_slice(b);
                    Ok(())
                })
                .unwrap();
            if n == 0 {
                return out;
            }
            offset += n as u64;
        }
    }

    #[test]
    fn lays_out_headers_data_and_padding_so_any_range_reads_the_same() {
        let long = format!("Show/{}/épisode 1.mkv", "x".repeat(120));
        let first: Vec<u8> = (0..1300u32).map(|i| i as u8).collect();
        let tar = Tar::new(
            "Show.tar".into(),
            1_700_000_000,
            vec![entry("Show/../a.nfo", first.clone()), entry(&long, vec![7; 10])],
        );
        let whole = read(&tar, 0);
        assert_eq!(whole.len() as u64, tar.info(Duration::ZERO).unwrap().length);
        assert_eq!(whole.len() % 512, 0);

        // Header, the data, padding to a block; then a PAX record, its header, the data.
        let head = &whole[..512];
        assert_eq!(&head[..10], b"Show/a.nfo");
        assert_eq!(&head[124..136], b"00000002424\0");
        assert_eq!(&head[257..263], b"ustar\0");
        let sum: u32 = head.iter().enumerate().map(|(i, &b)| if (148..156).contains(&i) { 32 } else { u32::from(b) }).sum();
        assert_eq!(&head[148..156], format!("{sum:06o}\0 ").as_bytes());
        assert_eq!(&whole[512..1812], &first[..]);
        assert!(whole[1812..2048].iter().all(|&b| b == 0));
        let pax = &whole[2048..2560];
        assert_eq!(pax[156], b'x');
        let record = String::from_utf8_lossy(&whole[2560..3072]);
        let line = record.lines().next().unwrap();
        assert_eq!(line.split_once(' ').unwrap().0.parse::<usize>().unwrap(), line.len() + 1);
        assert!(line.ends_with(&format!("path={long}")));
        assert_eq!(&whole[3584..3594], &[7; 10]);
        assert!(whole[3594..].iter().all(|&b| b == 0));

        for start in [0, 700, 2100, 3590, whole.len() as u64 - 3] {
            assert_eq!(read(&tar, start), whole[start as usize..]);
        }
    }
}
