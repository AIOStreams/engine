//! The disk article cache: one file per article, read back only when it is whole and is
//! the article asked for. A file is a block holding the header, then the article's bytes
//! from the next block, so they can go from its page-aligned buffer to the disk with no
//! copy and no page cache where the filesystem allows it.

use crate::engine::Wake;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{self, JoinHandle};
use usenet::article::Article;
use usenet::fetch::DiskKey;
use usenet::memory::{Buffer, Memory};
use usenet::yenc::{self, Begin};

const MAGIC: &[u8; 4] = b"UART";
const VERSION: u8 = 2;
const HEADER: usize = 56;
/// The header's block, and the alignment direct writes need.
const BLOCK: usize = 4096;
/// Writes waiting beyond this are dropped rather than holding their articles' memory.
const QUEUED_WRITES: usize = 64;

pub(crate) enum Job {
    Load { load: u64, key: DiskKey, id: String, part: u32 },
    Store { key: DiskKey, id: String, article: Arc<Article> },
    Discard(Vec<DiskKey>),
}

pub(crate) struct Loaded {
    pub load: u64,
    pub article: Option<Article>,
}

/// Dropping it waits for the writes already queued.
pub(crate) struct Disk {
    jobs: Option<Sender<Job>>,
    writes: Arc<AtomicUsize>,
    thread: Option<JoinHandle<()>>,
}

impl Disk {
    /// Starts the cache on `dir`, with what it already holds, least recently used first.
    pub fn start(
        dir: PathBuf,
        memory: Memory,
        done: Sender<Loaded>,
        waker: Arc<Wake>,
    ) -> io::Result<(Disk, Vec<(DiskKey, u64)>)> {
        fs::create_dir_all(&dir)?;
        let (jobs, rx) = channel();
        let writes = Arc::new(AtomicUsize::new(0));
        let worker = Worker {
            head: memory.take(BLOCK),
            dir,
            memory,
            done,
            waker,
            writes: writes.clone(),
            made: [false; 256],
            direct: cfg!(any(target_os = "linux", target_os = "android")),
            failing: false,
        };
        let held = worker.scan();
        let thread = thread::Builder::new()
            .name("usenet-disk".into())
            .spawn(move || worker.run(rx))?;
        let disk = Disk {
            jobs: Some(jobs),
            writes,
            thread: Some(thread),
        };
        Ok((disk, held))
    }

    /// Writes an article that must be kept: never dropped for queued writes.
    pub fn keep(&self, key: DiskKey, id: String, article: Arc<Article>) {
        self.writes.fetch_add(1, Ordering::Relaxed);
        if let Some(jobs) = &self.jobs {
            let _ = jobs.send(Job::Store { key, id, article });
        }
    }

    pub fn run(&self, job: Job) {
        if let Job::Store { .. } = job
            && self.writes.fetch_add(1, Ordering::Relaxed) >= QUEUED_WRITES
        {
            self.writes.fetch_sub(1, Ordering::Relaxed);
            return;
        }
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
    memory: Memory,
    done: Sender<Loaded>,
    waker: Arc<Wake>,
    writes: Arc<AtomicUsize>,
    /// A page-aligned block the header is written from.
    head: Buffer,
    /// Folders known to exist, by their first byte.
    made: [bool; 256],
    /// Writes bypass the page cache, until the filesystem refuses.
    direct: bool,
    /// The last write failed, so the next failures aren't warned of each time.
    failing: bool,
}

impl Worker {
    fn run(mut self, jobs: Receiver<Job>) {
        for job in jobs {
            match job {
                Job::Load { load, key, id, part } => {
                    let article = match self.load(key, &id, part) {
                        Ok(article) => article,
                        Err(e) => {
                            log::debug!("cached article {id} unreadable: {e}");
                            let _ = fs::remove_file(self.path(key));
                            None
                        }
                    };
                    if self.done.send(Loaded { load, article }).is_ok() {
                        let _ = self.waker.wake();
                    }
                }
                Job::Store { key, id, article } => {
                    match self.store(key, &id, &article) {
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
                    self.writes.fetch_sub(1, Ordering::Relaxed);
                }
                Job::Discard(keys) => {
                    for key in keys {
                        let _ = fs::remove_file(self.path(key));
                    }
                }
            }
        }
    }

    fn path(&self, key: DiskKey) -> PathBuf {
        let name = format!("{:016x}", key.0);
        self.dir.join(&name[..2]).join(&name[2..])
    }

    /// Every article file, oldest first; files not named as articles are deleted.
    fn scan(&self) -> Vec<(DiskKey, u64)> {
        let mut found = Vec::new();
        for dir in fs::read_dir(&self.dir).into_iter().flatten().flatten() {
            let prefix = dir.file_name().to_string_lossy().into_owned();
            for file in fs::read_dir(dir.path()).into_iter().flatten().flatten() {
                let name = file.file_name().to_string_lossy().into_owned();
                let key = u64::from_str_radix(&format!("{prefix}{name}"), 16).ok();
                let meta = file.metadata().ok();
                match (key, meta) {
                    (Some(key), Some(meta)) if prefix.len() == 2 && name.len() == 14 => {
                        found.push((meta.modified().ok(), DiskKey(key), meta.len()));
                    }
                    _ => {
                        let _ = fs::remove_file(file.path());
                    }
                }
            }
        }
        found.sort_by_key(|(modified, ..)| *modified);
        found.into_iter().map(|(_, key, len)| (key, len)).collect()
    }

    fn store(&mut self, key: DiskKey, id: &str, article: &Article) -> io::Result<()> {
        let path = self.path(key);
        let folder = (key.0 >> 56) as usize;
        if !self.made[folder] {
            fs::create_dir_all(path.parent().expect("cache paths have a parent"))?;
            self.made[folder] = true;
        }
        let name = article.begin.name.as_deref().unwrap_or("");
        if HEADER + id.len() + name.len() > BLOCK {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "names too long for the header block"));
        }
        let (begin, end) = article.range.unwrap_or((u64::MAX, u64::MAX));
        let head = &mut self.head.spare()[..BLOCK];
        head.fill(0);
        let mut put = io::Cursor::new(head);
        put.write_all(MAGIC)?;
        put.write_all(&[VERSION, 0])?;
        put.write_all(&(id.len() as u16).to_le_bytes())?;
        put.write_all(&(name.len() as u16).to_le_bytes())?;
        put.write_all(&[0, 0])?;
        put.write_all(&article.begin.part.unwrap_or(0).to_le_bytes())?;
        put.write_all(&article.begin.total.unwrap_or(0).to_le_bytes())?;
        put.write_all(&article.crc.to_le_bytes())?;
        put.write_all(&begin.to_le_bytes())?;
        put.write_all(&end.to_le_bytes())?;
        put.write_all(&article.begin.size.unwrap_or(u64::MAX).to_le_bytes())?;
        put.write_all(&(article.data.len() as u64).to_le_bytes())?;
        debug_assert_eq!(put.position(), HEADER as u64);
        put.write_all(id.as_bytes())?;
        put.write_all(name.as_bytes())?;
        // In place: a write cut short fails `load`'s checks, and loads run on this thread.
        self.write(&path, &article.data).inspect_err(|_| {
            let _ = fs::remove_file(&path);
        })
    }

    /// The header block then the article's bytes, straight from their buffers when the
    /// filesystem takes direct writes; the last block may run past the article.
    fn write(&mut self, path: &Path, data: &Buffer) -> io::Result<()> {
        let head = self.head.up_to(BLOCK).expect("a block's room");
        let padded = data.len().div_ceil(BLOCK) * BLOCK;
        if self.direct
            && let Some(whole) = data.up_to(padded)
        {
            match write_direct(path, head, whole) {
                Ok(()) => return Ok(()),
                Err(e) if matches!(e.kind(), io::ErrorKind::InvalidInput | io::ErrorKind::Unsupported) => {
                    log::info!("the disk cache's filesystem takes no direct writes; writing through the page cache");
                    self.direct = false;
                }
                Err(e) => return Err(e),
            }
        }
        let mut file = File::create(path)?;
        file.write_all(head)?;
        file.write_all(data)
    }

    /// The article, when the file is whole and holds `id` as segment `part`.
    fn load(&self, key: DiskKey, id: &str, part: u32) -> io::Result<Option<Article>> {
        let mut file = match File::open(self.path(key)) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let bad = |why: &str| io::Error::new(io::ErrorKind::InvalidData, why.to_string());
        let mut head = [0u8; BLOCK];
        file.read_exact(&mut head)?;
        let u16_at = |at: usize| u16::from_le_bytes(head[at..at + 2].try_into().expect("2 bytes"));
        let u32_at = |at: usize| u32::from_le_bytes(head[at..at + 4].try_into().expect("4 bytes"));
        let u64_at = |at: usize| u64::from_le_bytes(head[at..at + 8].try_into().expect("8 bytes"));
        if &head[..4] != MAGIC || head[4] != VERSION {
            return Err(bad("not an article file"));
        }
        let (id_len, name_len) = (u16_at(6) as usize, u16_at(8) as usize);
        if HEADER + id_len + name_len > BLOCK {
            return Err(bad("header past its block"));
        }
        let text = &head[HEADER..HEADER + id_len + name_len];
        if &text[..id_len] != id.as_bytes() {
            return Ok(None);
        }
        let stored_part = u32_at(12);
        if stored_part != 0 && stored_part != part {
            return Err(bad("another segment's article"));
        }
        let len = u64_at(48) as usize;
        let on_disk = file.metadata()?.len() as usize;
        if on_disk < BLOCK + len || on_disk > BLOCK + len.div_ceil(BLOCK) * BLOCK {
            return Err(bad("cut short"));
        }
        let mut data = self.memory.take(len);
        file.read_exact(&mut data.spare()[..len])?;
        data.commit(len);
        if yenc::crc32(&data, 0) != u32_at(20) {
            return Err(bad("checksum mismatch"));
        }
        let some = |v: u64| (v != u64::MAX).then_some(v);
        let name = String::from_utf8_lossy(&text[id_len..]).into_owned();
        Ok(Some(Article {
            skip: 0,
            size: len as u64,
            begin: Begin {
                part: (stored_part != 0).then_some(stored_part),
                total: Some(u32_at(16)).filter(|&t| t != 0),
                size: some(u64_at(40)),
                name: (!name.is_empty()).then_some(name),
            },
            range: some(u64_at(24)).zip(some(u64_at(32))),
            crc: u32_at(20),
            data,
        }))
    }
}

/// Writes past the page cache, in one call: `head` and `data` page-aligned and whole
/// blocks long.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn write_direct(path: &Path, head: &[u8], data: &[u8]) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(libc::O_DIRECT)
        .open(path)?;
    let parts = [
        libc::iovec { iov_base: head.as_ptr() as *mut _, iov_len: head.len() },
        libc::iovec { iov_base: data.as_ptr() as *mut _, iov_len: data.len() },
    ];
    // SAFETY: both buffers outlive the call, which only reads them.
    let n = unsafe { libc::pwritev(file.as_raw_fd(), parts.as_ptr(), 2, 0) };
    match n {
        n if n < 0 => Err(io::Error::last_os_error()),
        n if n as usize != head.len() + data.len() => Err(io::Error::new(io::ErrorKind::WriteZero, "short write")),
        _ => Ok(()),
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn write_direct(_: &Path, _: &[u8], _: &[u8]) -> io::Result<()> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
}
