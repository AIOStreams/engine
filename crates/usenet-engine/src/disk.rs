//! The disk stores. An article is a record: a block holding its header, then the
//! article's bytes from the next block, so they can go from its page-aligned buffer to the
//! disk with no copy and no page cache where the filesystem allows it. The cache's records
//! share slab files; the articles the engine keeps are a file each.

use crate::engine::Wake;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{self, JoinHandle};
use usenet::article::Article;
use usenet::fetch::disk::{self, DiskKey, Held, Layout, Spot, Stored, record_len};
use usenet::memory::{Buffer, Memory};
use usenet::yenc::{self, Begin};

const MAGIC: &[u8; 4] = b"UART";
const VERSION: u8 = 3;
/// The header's fields before the id and name.
const FIXED: usize = 64;
/// Version 2's, which had no generation: kept articles written then are still read.
const FIXED_V2: usize = 56;
/// The flag of a record whose write was dropped: its header alone, so a scan reads past it.
const HOLE: u8 = 1;
const BLOCK: usize = disk::BLOCK as usize;
/// Cache writes waiting beyond this are dropped rather than holding their articles' memory.
const QUEUED_WRITES: usize = 64;

enum Job {
    Load { load: u64, id: String, part: u32, at: Stored },
    Store { id: String, article: Arc<Article>, at: Stored },
    /// A cache write dropped as writes fell behind: an article of `len` bytes at `at`.
    Hole { at: Spot, len: u64 },
}

pub(crate) struct Loaded {
    pub load: u64,
    pub article: Option<Article>,
}

/// Dropping it waits for the jobs already queued.
pub(crate) struct Disk {
    jobs: Option<Sender<Job>>,
    writes: Arc<AtomicUsize>,
    thread: Option<JoinHandle<()>>,
}

impl Disk {
    pub fn cache(
        dir: PathBuf,
        layout: Layout,
        memory: Memory,
        done: Sender<Loaded>,
        waker: Arc<Wake>,
    ) -> io::Result<(Disk, Vec<Held>)> {
        fs::create_dir_all(&dir)?;
        clear(&dir, layout);
        let mut worker = Worker::new(dir, memory, done, waker);
        worker.open_slabs(layout)?;
        let held = worker.scan_slabs(layout);
        Ok((Disk::spawn(worker)?, held))
    }

    pub fn kept(dir: PathBuf, memory: Memory, done: Sender<Loaded>, waker: Arc<Wake>) -> io::Result<(Disk, Vec<DiskKey>)> {
        fs::create_dir_all(&dir)?;
        let worker = Worker::new(dir, memory, done, waker);
        let kept = worker.scan_files();
        Ok((Disk::spawn(worker)?, kept))
    }

    fn spawn(worker: Worker) -> io::Result<Disk> {
        let (jobs, rx) = channel();
        let writes = worker.writes.clone();
        let thread = thread::Builder::new()
            .name("usenet-disk".into())
            .spawn(move || worker.run(rx))?;
        Ok(Disk {
            jobs: Some(jobs),
            writes,
            thread: Some(thread),
        })
    }

    pub fn load(&self, load: u64, id: String, part: u32, at: Stored) {
        self.send(Job::Load { load, id, part, at });
    }

    /// Writes an article to the cache, or once writes fall behind, marks its spot alone.
    pub fn store(&self, id: String, article: Arc<Article>, at: Spot) {
        let job = match self.writes.fetch_add(1, Ordering::Relaxed) < QUEUED_WRITES {
            true => Job::Store { id, article, at: Stored::Cache(at) },
            false => {
                self.writes.fetch_sub(1, Ordering::Relaxed);
                Job::Hole { at, len: article.data.len() as u64 }
            }
        };
        self.send(job);
    }

    /// Writes an article that must be kept: never dropped for queued writes.
    pub fn keep(&self, key: DiskKey, id: String, article: Arc<Article>) {
        self.writes.fetch_add(1, Ordering::Relaxed);
        self.send(Job::Store { id, article, at: Stored::Kept(key) });
    }

    fn send(&self, job: Job) {
        if let Some(jobs) = &self.jobs {
            let _ = jobs.send(job);
        }
    }
}

impl Drop for Disk {
    fn drop(&mut self) {
        self.jobs.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

struct Worker {
    dir: PathBuf,
    /// The cache's layout and slab files; none for kept articles.
    layout: Option<Layout>,
    slabs: Vec<File>,
    /// Slabs are read and written past the page cache, until the filesystem refuses.
    direct: bool,
    memory: Memory,
    done: Sender<Loaded>,
    waker: Arc<Wake>,
    writes: Arc<AtomicUsize>,
    /// A page-aligned block headers go through.
    head: Buffer,
    /// Kept articles' folders known to exist, by their first byte.
    made: [bool; 256],
    /// The last write failed, so the next failures aren't warned of each time.
    failing: bool,
}

impl Worker {
    fn new(dir: PathBuf, memory: Memory, done: Sender<Loaded>, waker: Arc<Wake>) -> Worker {
        Worker {
            head: memory.take(BLOCK),
            dir,
            layout: None,
            slabs: Vec::new(),
            direct: cfg!(any(target_os = "linux", target_os = "android", windows)),
            memory,
            done,
            waker,
            writes: Arc::new(AtomicUsize::new(0)),
            made: [false; 256],
            failing: false,
        }
    }

    fn run(mut self, jobs: Receiver<Job>) {
        for job in jobs {
            match job {
                Job::Load { load, id, part, at } => {
                    let article = self.load(&id, part, at).unwrap_or_else(|e| {
                        log::debug!("cached article {id} unreadable: {e}");
                        if let Stored::Kept(key) = at {
                            let _ = fs::remove_file(self.path(key));
                        }
                        None
                    });
                    if self.done.send(Loaded { load, article }).is_ok() {
                        let _ = self.waker.wake();
                    }
                }
                Job::Store { id, article, at } => {
                    let stored = self.store(&id, &article, at);
                    self.report(stored);
                    self.writes.fetch_sub(1, Ordering::Relaxed);
                }
                Job::Hole { at, len } => {
                    let marked = put_header(&mut self.head.spare()[..BLOCK], "", None, len, at.generation)
                        .and_then(|()| self.write_slab(at, None));
                    self.report(marked);
                }
            }
        }
    }

    fn report(&mut self, written: io::Result<()>) {
        match written {
            Err(e) if !self.failing => {
                log::warn!("articles not cached: {e}");
                self.failing = true;
            }
            Err(e) => log::debug!("article not cached: {e}"),
            Ok(()) if self.failing => {
                log::info!("articles cached again");
                self.failing = false;
            }
            Ok(()) => {}
        }
    }

    fn open_slabs(&mut self, layout: Layout) -> io::Result<()> {
        self.layout = Some(layout);
        self.slabs.clear();
        for n in 0..layout.slabs {
            let path = self.dir.join(slab_name(n));
            let file = match open_slab(&path, self.direct) {
                Err(e) if self.direct && e.kind() == io::ErrorKind::InvalidInput => {
                    log::info!("the disk cache's filesystem takes no direct I/O; going through the page cache");
                    self.direct = false;
                    open_slab(&path, false)?
                }
                opened => opened?,
            };
            // The cache was bigger.
            if file.metadata()?.len() > layout.slab {
                file.set_len(layout.slab)?;
            }
            self.slabs.push(file);
        }
        Ok(())
    }

    /// Each slab's records of the generation it starts with, up to the first that isn't.
    fn scan_slabs(&mut self, layout: Layout) -> Vec<Held> {
        let mut held = Vec::with_capacity(self.slabs.len());
        for file in &self.slabs {
            let mut found = Held::default();
            let mut at = 0;
            while at + BLOCK as u64 <= layout.slab {
                let block = &mut self.head.spare()[..BLOCK];
                if !matches!(read_at(file, block, at), Ok(BLOCK)) {
                    break;
                }
                let Ok(header) = Header::parse(block) else { break };
                if at == 0 {
                    found.generation = header.generation;
                } else if header.generation != found.generation {
                    break;
                }
                let end = at + record_len(header.len);
                if end > layout.slab {
                    break;
                }
                let Ok(id) = std::str::from_utf8(header.id) else { break };
                if !header.hole {
                    found.records.push((DiskKey::of(id), at, header.len));
                }
                at = end;
            }
            held.push(found);
        }
        held
    }

    fn path(&self, key: DiskKey) -> PathBuf {
        let name = format!("{:016x}", key.0);
        self.dir.join(&name[..2]).join(&name[2..])
    }

    /// Every kept article's key; files not named as articles are deleted.
    fn scan_files(&self) -> Vec<DiskKey> {
        let mut found = Vec::new();
        for dir in fs::read_dir(&self.dir).into_iter().flatten().flatten() {
            let prefix = dir.file_name().to_string_lossy().into_owned();
            for file in fs::read_dir(dir.path()).into_iter().flatten().flatten() {
                let name = file.file_name().to_string_lossy().into_owned();
                match u64::from_str_radix(&format!("{prefix}{name}"), 16) {
                    Ok(key) if prefix.len() == 2 && name.len() == 14 => found.push(DiskKey(key)),
                    _ => {
                        let _ = fs::remove_file(file.path());
                    }
                }
            }
        }
        found
    }

    fn store(&mut self, id: &str, article: &Article, at: Stored) -> io::Result<()> {
        let len = article.data.len() as u64;
        let generation = match at {
            Stored::Cache(spot) => spot.generation,
            Stored::Kept(_) => 0,
        };
        put_header(&mut self.head.spare()[..BLOCK], id, Some(article), len, generation)?;
        match at {
            Stored::Cache(spot) => {
                // The last block runs past the article, as direct writes are whole blocks.
                let whole = record_len(len) as usize - BLOCK;
                let data = article.data.up_to(whole).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "an article buffer short of whole blocks"))?;
                self.write_slab(spot, Some(data))
            }
            Stored::Kept(key) => self.write_file(key, &article.data),
        }
    }

    fn write_slab(&mut self, spot: Spot, data: Option<&[u8]>) -> io::Result<()> {
        let head = self.head.up_to(BLOCK).expect("a block's room");
        let file = &self.slabs[spot.slab as usize];
        let written = write_at(file, head, spot.at).and_then(|()| match data {
            Some(data) => write_at(file, data, spot.at + BLOCK as u64),
            None => Ok(()),
        });
        match written {
            Err(e) if self.direct && e.kind() == io::ErrorKind::InvalidInput => {
                log::info!("the disk cache's filesystem takes no direct writes; going through the page cache");
                self.direct = false;
                let layout = self.layout.expect("slabs have a layout");
                self.open_slabs(layout)?;
                self.write_slab(spot, data)
            }
            written => written,
        }
    }

    fn write_file(&mut self, key: DiskKey, data: &[u8]) -> io::Result<()> {
        let path = self.path(key);
        let folder = (key.0 >> 56) as usize;
        if !self.made[folder] {
            fs::create_dir_all(path.parent().expect("kept paths have a parent"))?;
            self.made[folder] = true;
        }
        let head = self.head.up_to(BLOCK).expect("a block's room");
        // In place: a write cut short fails `load`'s checks, and loads run on this thread.
        let mut file = File::create(&path)?;
        file.write_all(head).and_then(|()| file.write_all(data)).inspect_err(|_| {
            let _ = fs::remove_file(&path);
        })
    }

    /// The article, when the record is whole and holds `id` as segment `part`.
    fn load(&mut self, id: &str, part: u32, at: Stored) -> io::Result<Option<Article>> {
        let opened;
        let (file, offset, generation) = match at {
            Stored::Cache(spot) => (&self.slabs[spot.slab as usize], spot.at, spot.generation),
            Stored::Kept(key) => {
                opened = match File::open(self.path(key)) {
                    Ok(file) => file,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                    Err(e) => return Err(e),
                };
                (&opened, 0, 0)
            }
        };
        let block = &mut self.head.spare()[..BLOCK];
        if read_at(file, block, offset)? < BLOCK {
            return Err(bad("cut short"));
        }
        let header = Header::parse(block)?;
        // A dropped write or a slab emptied since leaves another record there.
        if header.hole || header.id != id.as_bytes() || header.generation != generation {
            return Ok(None);
        }
        if header.part != 0 && header.part != part {
            return Err(bad("another segment's article"));
        }
        let len = header.len as usize;
        let whole = record_len(header.len) as usize - BLOCK;
        let mut data = self.memory.take(whole);
        if read_at(file, &mut data.spare()[..whole], offset + BLOCK as u64)? < len {
            return Err(bad("cut short"));
        }
        data.commit(len);
        if yenc::crc32(&data, 0) != header.crc {
            return Err(bad("checksum mismatch"));
        }
        let name = String::from_utf8_lossy(header.name).into_owned();
        Ok(Some(Article {
            skip: 0,
            size: len as u64,
            begin: Begin {
                part: (header.part != 0).then_some(header.part),
                total: Some(header.total).filter(|&t| t != 0),
                size: header.size,
                name: (!name.is_empty()).then_some(name),
            },
            range: header.range,
            crc: header.crc,
            data,
        }))
    }
}

struct Header<'a> {
    hole: bool,
    id: &'a [u8],
    name: &'a [u8],
    part: u32,
    total: u32,
    crc: u32,
    range: Option<(u64, u64)>,
    size: Option<u64>,
    len: u64,
    generation: u64,
}

impl<'a> Header<'a> {
    fn parse(block: &'a [u8]) -> io::Result<Header<'a>> {
        let u16_at = |at: usize| u16::from_le_bytes(block[at..at + 2].try_into().expect("2 bytes"));
        let u32_at = |at: usize| u32::from_le_bytes(block[at..at + 4].try_into().expect("4 bytes"));
        let u64_at = |at: usize| u64::from_le_bytes(block[at..at + 8].try_into().expect("8 bytes"));
        let fixed = match (&block[..4] == MAGIC, block[4]) {
            (true, VERSION) => FIXED,
            (true, 2) => FIXED_V2,
            _ => return Err(bad("not an article record")),
        };
        let (id_len, name_len) = (u16_at(6) as usize, u16_at(8) as usize);
        if fixed + id_len + name_len > BLOCK {
            return Err(bad("header past its block"));
        }
        let some = |v: u64| (v != u64::MAX).then_some(v);
        Ok(Header {
            hole: block[5] & HOLE != 0,
            id: &block[fixed..fixed + id_len],
            name: &block[fixed + id_len..fixed + id_len + name_len],
            part: u32_at(12),
            total: u32_at(16),
            crc: u32_at(20),
            range: some(u64_at(24)).zip(some(u64_at(32))),
            size: some(u64_at(40)),
            len: u64_at(48),
            generation: if fixed == FIXED { u64_at(56) } else { 0 },
        })
    }
}

/// The header of `article`'s record, or of a hole when `None`.
fn put_header(block: &mut [u8], id: &str, article: Option<&Article>, len: u64, generation: u64) -> io::Result<()> {
    let name = article.and_then(|a| a.begin.name.as_deref()).unwrap_or("");
    if FIXED + id.len() + name.len() > BLOCK {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "names too long for the header block"));
    }
    let (begin, end) = article.and_then(|a| a.range).unwrap_or((u64::MAX, u64::MAX));
    block.fill(0);
    let mut put = io::Cursor::new(block);
    put.write_all(MAGIC)?;
    put.write_all(&[VERSION, if article.is_some() { 0 } else { HOLE }])?;
    put.write_all(&(id.len() as u16).to_le_bytes())?;
    put.write_all(&(name.len() as u16).to_le_bytes())?;
    put.write_all(&[0, 0])?;
    put.write_all(&article.and_then(|a| a.begin.part).unwrap_or(0).to_le_bytes())?;
    put.write_all(&article.and_then(|a| a.begin.total).unwrap_or(0).to_le_bytes())?;
    put.write_all(&article.map_or(0, |a| a.crc).to_le_bytes())?;
    put.write_all(&begin.to_le_bytes())?;
    put.write_all(&end.to_le_bytes())?;
    put.write_all(&article.and_then(|a| a.begin.size).unwrap_or(u64::MAX).to_le_bytes())?;
    put.write_all(&len.to_le_bytes())?;
    put.write_all(&generation.to_le_bytes())?;
    debug_assert_eq!(put.position(), FIXED as u64);
    put.write_all(id.as_bytes())?;
    put.write_all(name.as_bytes())
}

fn bad(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why.to_string())
}

fn slab_name(n: u32) -> String {
    format!("{n:03}.slab")
}

/// Deletes what isn't one of `layout`'s slabs: those past its count, and the folders of a
/// cache kept a file per article.
fn clear(dir: &Path, layout: Layout) {
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let slab = name.strip_suffix(".slab").and_then(|n| n.parse::<u32>().ok());
        match slab {
            Some(n) if n >= layout.slabs => {
                let _ = fs::remove_file(entry.path());
            }
            None if name.len() == 2 && u8::from_str_radix(&name, 16).is_ok() && entry.path().is_dir() => {
                let _ = fs::remove_dir_all(entry.path());
            }
            _ => {}
        }
    }
}

fn open_slab(path: &Path, direct: bool) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    if direct {
        unbuffered(&mut options);
    }
    options.open(path)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn unbuffered(options: &mut OpenOptions) {
    use std::os::unix::fs::OpenOptionsExt;
    options.custom_flags(libc::O_DIRECT);
}

#[cfg(windows)]
fn unbuffered(options: &mut OpenOptions) {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_FLAG_NO_BUFFERING: u32 = 0x2000_0000;
    options.custom_flags(FILE_FLAG_NO_BUFFERING);
}

#[cfg(not(any(target_os = "linux", target_os = "android", windows)))]
fn unbuffered(_: &mut OpenOptions) {}

#[cfg(unix)]
pub(crate) fn write_at(file: &File, bytes: &[u8], at: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, bytes, at)
}

#[cfg(windows)]
pub(crate) fn write_at(file: &File, mut bytes: &[u8], mut at: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !bytes.is_empty() {
        match file.seek_write(bytes, at)? {
            0 => return Err(io::Error::from(io::ErrorKind::WriteZero)),
            n => {
                bytes = &bytes[n..];
                at += n as u64;
            }
        }
    }
    Ok(())
}

/// Reads from `at` until `buf` is full or the file ends; how much it read.
pub(crate) fn read_at(file: &File, buf: &mut [u8], at: u64) -> io::Result<usize> {
    #[cfg(unix)]
    use std::os::unix::fs::FileExt;
    #[cfg(windows)]
    use std::os::windows::fs::FileExt;
    let mut done = 0;
    while done < buf.len() {
        #[cfg(unix)]
        let read = file.read_at(&mut buf[done..], at + done as u64);
        #[cfg(windows)]
        let read = file.seek_read(&mut buf[done..], at + done as u64);
        match read {
            Ok(0) => break,
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(done)
}
