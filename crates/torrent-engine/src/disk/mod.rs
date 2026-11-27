mod cache;
mod kept;
mod layout;

use crate::workers::Done;
use cache::Cache;
use kept::Kept;
use layout::Layout;
use mio::Waker;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{self, JoinHandle};
use torrent::{Chunk, InfoHash, Metainfo};

/// Present in a store while a run uses it; one left behind means that run ended
/// without closing the store, so what it holds is hashed again before use.
const OPEN_MARK: &str = "open";

pub(crate) enum DiskJob {
    Open {
        torrent: InfoHash,
        kept: Option<Layout>,
    },
    Write {
        torrent: InfoHash,
        piece: u32,
        data: Chunk,
    },
    Load {
        id: u64,
        torrent: InfoHash,
        piece: u32,
    },
    Discard {
        torrent: InfoHash,
        pieces: Vec<u32>,
    },
    Close(InfoHash),
    /// Deletes a removed torrent's kept files and cached pieces.
    Delete {
        torrent: InfoHash,
        kept: Option<Layout>,
    },
}

/// The disk cache's size as its thread last left it, for reading without asking it.
#[derive(Default)]
pub(crate) struct CacheSize {
    pub bytes: AtomicU64,
    pub torrents: AtomicU64,
}

/// Torrents' disk caches and kept files. Jobs run in order on one thread, so a piece
/// is never read back before its write.
pub(crate) struct Disk {
    jobs: Option<Sender<DiskJob>>,
    thread: Option<JoinHandle<()>>,
    downloads: Option<PathBuf>,
}

pub(crate) struct Folders {
    /// The cache's folder and its budget in bytes.
    pub cache: Option<(PathBuf, u64)>,
    pub downloads: Option<PathBuf>,
    /// Where the records of which pieces kept files hold go.
    pub records: PathBuf,
}

impl Disk {
    pub fn start(folders: Folders, done: Sender<Done>, waker: Arc<Waker>, size: Arc<CacheSize>) -> io::Result<Disk> {
        if let Some((dir, _)) = &folders.cache {
            fs::create_dir_all(dir)?;
        }
        let (jobs, rx) = channel();
        let (cache, records) = (folders.cache, folders.records);
        let thread = thread::Builder::new()
            .name("torrent-disk".into())
            .spawn(move || {
                let stores = Stores {
                    cache: cache.map(|(dir, budget)| Cache::scan(dir, budget)),
                    kept: HashMap::new(),
                    records,
                    failing: HashSet::new(),
                };
                stores.run(&rx, &done, &waker, &size)
            })?;
        Ok(Disk {
            jobs: Some(jobs),
            thread: Some(thread),
            downloads: folders.downloads,
        })
    }

    pub fn run(&self, job: DiskJob) {
        if let Some(jobs) = &self.jobs {
            let _ = jobs.send(job);
        }
    }

    /// Opens the torrent's kept files when it has metainfo to lay them out by, else its cache.
    pub fn open(&self, torrent: InfoHash, kept: Option<&Metainfo>) {
        let kept = kept
            .zip(self.downloads.as_ref())
            .map(|(meta, dir)| Layout::new(meta, dir));
        self.run(DiskJob::Open { torrent, kept });
    }

    pub fn delete(&self, torrent: InfoHash, meta: Option<&Metainfo>) {
        let kept = meta
            .zip(self.downloads.as_ref())
            .map(|(meta, dir)| Layout::new(meta, dir));
        self.run(DiskJob::Delete { torrent, kept });
    }
}

impl Drop for Disk {
    /// Waits for the queued jobs, after which every open store is closed.
    fn drop(&mut self) {
        self.jobs = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

struct Stores {
    cache: Option<Cache>,
    kept: HashMap<InfoHash, Kept>,
    records: PathBuf,
    /// Kept torrents whose last write failed, so the next failures aren't warned of each time.
    failing: HashSet<InfoHash>,
}

impl Stores {
    fn run(mut self, jobs: &Receiver<DiskJob>, done: &Sender<Done>, waker: &Waker, size: &CacheSize) {
        if let Some(cache) = &self.cache {
            cache.publish(size);
        }
        while let Ok(job) = jobs.recv() {
            let result = self.handle(job);
            if let Some(cache) = &self.cache {
                cache.publish(size);
            }
            if let Some(result) = result
                && done.send(result).is_ok()
            {
                let _ = waker.wake();
            }
        }
        for (_, kept) in self.kept.drain() {
            kept.close();
        }
        if let Some(cache) = &mut self.cache {
            cache.close_all();
        }
    }

    /// What the reactor hears of the job, when anything.
    fn handle(&mut self, job: DiskJob) -> Option<Done> {
        Some(match job {
            DiskJob::Open { torrent, kept } => {
                let (pieces, trusted) = self.open(torrent, kept);
                Done::Restored {
                    torrent,
                    pieces,
                    trusted,
                }
            }
            DiskJob::Write {
                torrent,
                piece,
                data,
            } => Done::Written {
                torrent,
                piece,
                ok: self.write(torrent, piece, &data),
            },
            DiskJob::Load { id, torrent, piece } => Done::Loaded {
                id,
                result: self.read(torrent, piece).map_err(|e| e.to_string()),
            },
            DiskJob::Discard { torrent, pieces } => {
                match self.kept.get_mut(&torrent) {
                    Some(kept) => kept.forget(&pieces),
                    None => {
                        if let Some(cache) = &mut self.cache {
                            cache.discard(torrent, &pieces);
                        }
                    }
                }
                return None;
            }
            DiskJob::Close(torrent) => {
                match self.kept.remove(&torrent) {
                    Some(kept) => kept.close(),
                    None => {
                        if let Some(cache) = &mut self.cache {
                            cache.close(torrent);
                        }
                    }
                }
                return None;
            }
            DiskJob::Delete { torrent, kept } => {
                self.delete(torrent, kept);
                return None;
            }
        })
    }

    /// A torrent's kept files take over its cache's pieces.
    fn open(&mut self, torrent: InfoHash, kept: Option<Layout>) -> (Vec<u32>, bool) {
        let Some(layout) = kept else {
            return self
                .cache
                .as_mut()
                .map_or((Vec::new(), true), |c| c.open(torrent));
        };
        let (mut kept, mut pieces, mut trusted) = Kept::open(torrent, layout, &self.records);
        if let Some((folder, cached, clean)) = self.cache.as_mut().and_then(|c| c.take(torrent)) {
            pieces.extend(kept.adopt(&folder, &cached));
            trusted &= clean;
        }
        pieces.sort_unstable();
        pieces.dedup();
        self.kept.insert(torrent, kept);
        (pieces, trusted)
    }

    /// Runs before the session's close of the same torrent, which then finds nothing open.
    fn delete(&mut self, torrent: InfoHash, kept: Option<Layout>) {
        self.failing.remove(&torrent);
        if let Some(store) = self.kept.remove(&torrent) {
            store.delete();
        } else if let Some(layout) = kept {
            Kept::delete_record(&self.records, torrent);
            layout.delete();
        }
        if let Some(cache) = &mut self.cache {
            cache.forget(torrent);
        }
    }

    fn write(&mut self, torrent: InfoHash, piece: u32, data: &[u8]) -> bool {
        match self.kept.get_mut(&torrent) {
            Some(kept) => match kept.write(piece, data) {
                Ok(()) => {
                    if self.failing.remove(&torrent) {
                        log::info!("{torrent}: writing its files again");
                    }
                    true
                }
                Err(e) => {
                    match self.failing.insert(torrent) {
                        true => log::warn!("{torrent}: could not write piece {piece}: {e}"),
                        false => log::debug!("{torrent}: could not write piece {piece}: {e}"),
                    }
                    false
                }
            },
            None => self
                .cache
                .as_mut()
                .is_some_and(|c| c.write(torrent, piece, data)),
        }
    }

    fn read(&self, torrent: InfoHash, piece: u32) -> io::Result<Vec<u8>> {
        match (self.kept.get(&torrent), &self.cache) {
            (Some(kept), _) => kept.read(piece),
            (None, Some(cache)) => fs::read(cache.piece_path(torrent, piece)),
            (None, None) => Err(io::ErrorKind::NotFound.into()),
        }
    }
}
