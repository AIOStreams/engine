//! The disk article cache: one file per article, written aside and renamed into place,
//! and read back only when it is whole and is the article asked for.

use crate::engine::Wake;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{self, JoinHandle};
use usenet::article::Article;
use usenet::fetch::DiskKey;
use usenet::memory::Memory;
use usenet::yenc::{self, Begin};

const MAGIC: &[u8; 4] = b"UART";
const VERSION: u8 = 1;
const HEADER: usize = 56;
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
            dir,
            memory,
            done,
            waker,
            writes: writes.clone(),
            temp: 0,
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
    temp: u64,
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
                    if let Err(e) = self.store(key, &id, &article) {
                        log::warn!("article not cached: {e}");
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

    /// Every article file, oldest first; leftovers of writes cut short are deleted.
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
        fs::create_dir_all(path.parent().expect("cache paths have a parent"))?;
        self.temp += 1;
        let temp = path.with_extension(format!("{}.tmp", self.temp));
        let name = article.begin.name.as_deref().unwrap_or("");
        let (begin, end) = article.range.unwrap_or((u64::MAX, u64::MAX));
        let mut head = Vec::with_capacity(HEADER + id.len() + name.len());
        head.extend_from_slice(MAGIC);
        head.push(VERSION);
        head.push(0);
        head.extend_from_slice(&(id.len() as u16).to_le_bytes());
        head.extend_from_slice(&(name.len() as u16).to_le_bytes());
        head.extend_from_slice(&[0, 0]);
        head.extend_from_slice(&article.begin.part.unwrap_or(0).to_le_bytes());
        head.extend_from_slice(&article.begin.total.unwrap_or(0).to_le_bytes());
        head.extend_from_slice(&article.crc.to_le_bytes());
        head.extend_from_slice(&begin.to_le_bytes());
        head.extend_from_slice(&end.to_le_bytes());
        head.extend_from_slice(&article.begin.size.unwrap_or(u64::MAX).to_le_bytes());
        head.extend_from_slice(&(article.data.len() as u64).to_le_bytes());
        debug_assert_eq!(head.len(), HEADER);
        head.extend_from_slice(id.as_bytes());
        head.extend_from_slice(name.as_bytes());
        let mut file = File::create(&temp)?;
        file.write_all(&head)?;
        file.write_all(&article.data)?;
        drop(file);
        fs::rename(&temp, &path).inspect_err(|_| {
            let _ = fs::remove_file(&temp);
        })
    }

    /// The article, when the file is whole and holds `id` as segment `part`.
    fn load(&self, key: DiskKey, id: &str, part: u32) -> io::Result<Option<Article>> {
        let mut file = match File::open(self.path(key)) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let bad = |why: &str| io::Error::new(io::ErrorKind::InvalidData, why.to_string());
        let mut head = [0u8; HEADER];
        file.read_exact(&mut head)?;
        let u16_at = |at: usize| u16::from_le_bytes(head[at..at + 2].try_into().expect("2 bytes"));
        let u32_at = |at: usize| u32::from_le_bytes(head[at..at + 4].try_into().expect("4 bytes"));
        let u64_at = |at: usize| u64::from_le_bytes(head[at..at + 8].try_into().expect("8 bytes"));
        if &head[..4] != MAGIC || head[4] != VERSION {
            return Err(bad("not an article file"));
        }
        let (id_len, name_len) = (u16_at(6) as usize, u16_at(8) as usize);
        let mut text = vec![0u8; id_len + name_len];
        file.read_exact(&mut text)?;
        if &text[..id_len] != id.as_bytes() {
            return Ok(None);
        }
        let stored_part = u32_at(12);
        if stored_part != 0 && stored_part != part {
            return Err(bad("another segment's article"));
        }
        let len = u64_at(48) as usize;
        if file.metadata()?.len() != (HEADER + id_len + name_len + len) as u64 {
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
