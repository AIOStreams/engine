//! Files another client downloads, served as they arrive: a piece goes out once its
//! bytes on disk match the torrent's hash for it.

use super::api::{Failure, json, parse};
use super::streams::Streams;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use stream::{FileInfo, Reader, Reply, Request, Source};

const RECHECK: Duration = Duration::from_secs(1);
/// How long a read waits for the client to write a piece.
const GIVE_UP: Duration = Duration::from_secs(120);
/// The unit clients write a piece in, so a block of zeros is one not yet written.
const BLOCK: u64 = 16 * 1024;
/// After this, a block of zeros may be the file's own, which only the hash can tell.
const ZEROS_FOR: Duration = Duration::from_secs(5);
const CHUNK: u64 = 256 * 1024;

#[derive(Default)]
pub struct Files {
    next: AtomicU64,
    streams: Streams<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Open {
    /// The torrent's files in order.
    files: Vec<TorrentFile>,
    /// The one served.
    file: usize,
    piece_length: u64,
    /// Every piece's SHA-1 in hex; none for a torrent without v1 hashes.
    #[serde(default)]
    hashes: Vec<String>,
    /// The client has all of it, so nothing is checked.
    #[serde(default)]
    complete: bool,
}

#[derive(Deserialize)]
struct TorrentFile {
    /// Where it may be, the first found winning; none when it can't be read.
    #[serde(default)]
    paths: Vec<PathBuf>,
    length: u64,
    /// Padding, which is zeros and never on disk.
    #[serde(default)]
    pad: bool,
}

#[derive(Serialize)]
struct Opened {
    id: String,
    length: u64,
}

impl Files {
    pub fn route(&self, request: &Request, parts: &[&str]) -> Result<Reply, Failure> {
        match (request.method.as_str(), parts) {
            ("POST", []) => {
                let open: Open = parse(&request.body)?;
                let file = Arc::new(OnDisk::new(open)?);
                let length = file.length;
                let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
                self.streams.get(id, || Ok::<_, Failure>(Box::new(Disk(file)) as Box<dyn Source>))?;
                Ok(json(200, &Opened { id: id.to_string(), length }))
            }
            ("GET" | "HEAD", [id]) => {
                let id = id.parse().map_err(|_| Failure(404, "no such file".into()))?;
                let shared = self.streams.find(&id).ok_or(Failure(404, "no such file".into()))?;
                Ok(Reply::Source(shared))
            }
            ("DELETE", [id]) => {
                let id: u64 = id.parse().map_err(|_| Failure(404, "no such file".into()))?;
                self.streams.close(|k| *k == id);
                Ok(json(200, &()))
            }
            _ => Err(Failure(404, "no such endpoint".into())),
        }
    }

    pub fn sweep(&self) {
        self.streams.sweep();
    }

    pub fn stop(&self) {
        self.streams.clear();
    }
}

struct Disk(Arc<OnDisk>);

struct OnDisk {
    name: String,
    files: Vec<TorrentFile>,
    file: usize,
    /// Where the file starts in the torrent.
    start: u64,
    length: u64,
    piece_length: u64,
    hashes: Vec<[u8; 20]>,
    complete: bool,
    /// The file's pieces found whole, from its first.
    ready: Mutex<Vec<bool>>,
}

impl OnDisk {
    fn new(open: Open) -> Result<OnDisk, Failure> {
        let file = open.files.get(open.file).ok_or(Failure::bad("no such file in the torrent"))?;
        if open.piece_length == 0 {
            return Err(Failure::bad("pieceLength must not be 0"));
        }
        let name = file
            .paths
            .first()
            .and_then(|p| p.file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .ok_or(Failure::bad("the file has no path"))?;
        let hashes = open
            .hashes
            .iter()
            .map(|h| sha1_hex(h).ok_or(Failure::bad("hashes must be 40 hex digits each")))
            .collect::<Result<Vec<_>, _>>()?;
        let start: u64 = open.files[..open.file].iter().map(|f| f.length).sum();
        let length = file.length;
        let pieces = if length == 0 {
            0
        } else {
            ((start + length - 1) / open.piece_length - start / open.piece_length + 1) as usize
        };
        Ok(OnDisk {
            name,
            files: open.files,
            file: open.file,
            start,
            length,
            piece_length: open.piece_length,
            hashes,
            complete: open.complete,
            ready: Mutex::new(vec![false; pieces]),
        })
    }

    /// The torrent's bytes of `piece`, as an offset and a length.
    fn span(&self, piece: u64) -> (u64, u64) {
        let total: u64 = self.files.iter().map(|f| f.length).sum();
        let at = piece * self.piece_length;
        (at, self.piece_length.min(total - at))
    }

    /// Waits until the piece holding `offset` of the file is whole on disk.
    fn wait(&self, offset: u64) -> io::Result<()> {
        if self.complete {
            return Ok(());
        }
        let piece = (self.start + offset) / self.piece_length;
        let slot = (piece - self.start / self.piece_length) as usize;
        let since = Instant::now();
        loop {
            if self.ready.lock().unwrap()[slot] || self.whole(piece, since.elapsed()) {
                self.ready.lock().unwrap()[slot] = true;
                return Ok(());
            }
            if since.elapsed() >= GIVE_UP {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "the client hasn't written that part yet"));
            }
            thread::sleep(RECHECK);
        }
    }

    /// Whether the piece matches its hash where it can be read whole, else whether it is
    /// written.
    fn whole(&self, piece: u64, waited: Duration) -> bool {
        let (at, len) = self.span(piece);
        let ours = (at.max(self.start), (at + len).min(self.start + self.length));
        let Ok(bytes) = self.read_file(self.file, ours.0 - self.start, ours.1 - ours.0) else {
            return false;
        };
        let written = written(&bytes, ours.0 - at);
        if !written && waited < ZEROS_FOR {
            return false;
        }
        let Some(expected) = self.hashes.get(piece as usize) else {
            return written;
        };
        match self.read_torrent(at, len) {
            Some(all) => Sha1::digest(&all).as_slice() == expected,
            // A neighbour the client skips keeps its share of the piece elsewhere.
            None => written,
        }
    }

    /// The torrent's bytes from `at`, across files; none when one of them can't be read.
    fn read_torrent(&self, at: u64, len: u64) -> Option<Vec<u8>> {
        let mut out = Vec::with_capacity(len as usize);
        let mut file_start = 0;
        for (index, f) in self.files.iter().enumerate() {
            let (lo, hi) = (at.max(file_start), (at + len).min(file_start + f.length));
            if lo < hi {
                out.extend(self.read_file(index, lo - file_start, hi - lo).ok()?);
            }
            file_start += f.length;
        }
        Some(out)
    }

    fn read_file(&self, index: usize, offset: u64, len: u64) -> io::Result<Vec<u8>> {
        let mut buf = vec![0; len as usize];
        if !self.files[index].pad {
            read_exact_at(&open_first(&self.files[index].paths)?, &mut buf, offset)?;
        }
        Ok(buf)
    }
}

impl Source for Disk {
    fn info(&self, _timeout: Duration) -> io::Result<FileInfo> {
        Ok(FileInfo {
            name: self.0.name.clone(),
            length: self.0.length,
        })
    }

    fn open(&self) -> io::Result<Box<dyn Reader>> {
        Ok(Box::new(DiskReader {
            disk: self.0.clone(),
            handle: None,
        }))
    }
}

struct DiskReader {
    disk: Arc<OnDisk>,
    handle: Option<File>,
}

impl Reader for DiskReader {
    fn read(&mut self, offset: u64, max: usize, sink: &mut dyn FnMut(&[u8]) -> io::Result<()>) -> io::Result<usize> {
        let disk = &self.disk;
        if offset >= disk.length {
            return Ok(0);
        }
        disk.wait(offset)?;
        let piece_end = ((disk.start + offset) / disk.piece_length + 1) * disk.piece_length - disk.start;
        let n = (max as u64).min(piece_end.min(disk.length) - offset).min(CHUNK);
        if self.handle.is_none() {
            self.handle = Some(open_first(&disk.files[disk.file].paths)?);
        }
        let mut buf = vec![0; n as usize];
        if let Err(e) = read_exact_at(self.handle.as_ref().unwrap(), &mut buf, offset) {
            // Moved or renamed since: the next read opens it where it is now.
            self.handle = None;
            return Err(e);
        }
        sink(&buf)?;
        Ok(n as usize)
    }
}

/// Every block of the piece that falls in the file holds something; `from` is where the
/// file's part starts within the piece.
fn written(bytes: &[u8], from: u64) -> bool {
    let mut at = 0;
    while at < bytes.len() {
        let block_end = ((from + at as u64) / BLOCK + 1) * BLOCK - from;
        let end = (block_end as usize).min(bytes.len());
        if bytes[at..end].iter().all(|&b| b == 0) {
            return false;
        }
        at = end;
    }
    true
}

fn open_first(paths: &[PathBuf]) -> io::Result<File> {
    let mut last = io::Error::new(io::ErrorKind::NotFound, "the file has no path");
    for path in paths {
        match File::open(path) {
            Ok(file) => return Ok(file),
            Err(e) => last = e,
        }
    }
    Err(last)
}

fn read_exact_at(file: &File, buf: &mut [u8], at: u64) -> io::Result<()> {
    #[cfg(unix)]
    use std::os::unix::fs::FileExt;
    #[cfg(windows)]
    use std::os::windows::fs::FileExt;
    let mut done = 0;
    while done < buf.len() {
        #[cfg(unix)]
        let read = file.read_at(&mut buf[done..], at + done as u64)?;
        #[cfg(windows)]
        let read = file.seek_read(&mut buf[done..], at + done as u64)?;
        if read == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        done += read;
    }
    Ok(())
}

fn sha1_hex(text: &str) -> Option<[u8; 20]> {
    let bytes = text.as_bytes();
    if bytes.len() != 40 {
        return None;
    }
    let mut out = [0; 20];
    for (i, pair) in bytes.chunks(2).enumerate() {
        let digit = |c: u8| (c as char).to_digit(16);
        out[i] = (digit(pair[0])? * 16 + digit(pair[1])?) as u8;
    }
    Some(out)
}
