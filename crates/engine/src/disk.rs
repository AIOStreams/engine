use crate::state;
use crate::workers::Done;
use aiostreams_torrent::{Chunk, InfoHash};
use mio::Waker;
use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{self, JoinHandle};
use std::time::SystemTime;

/// Present in a torrent's folder while a run uses it; one left behind means that
/// run ended without closing the cache.
const OPEN_MARK: &str = "open";

pub(crate) enum DiskJob {
    Open(InfoHash),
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
}

/// The disk cache: a folder per torrent with a file per verified piece. Jobs run in
/// order on one thread, so a piece is never read back before its write.
pub(crate) struct Disk {
    jobs: Option<Sender<DiskJob>>,
    thread: Option<JoinHandle<()>>,
}

impl Disk {
    pub fn start(
        dir: PathBuf,
        budget: u64,
        done: Sender<Done>,
        waker: Arc<Waker>,
    ) -> io::Result<Disk> {
        fs::create_dir_all(&dir)?;
        let (jobs, rx) = channel();
        let thread = thread::Builder::new()
            .name("torrent-disk".into())
            .spawn(move || Cache::scan(dir, budget).run(&rx, &done, &waker))?;
        Ok(Disk {
            jobs: Some(jobs),
            thread: Some(thread),
        })
    }

    pub fn run(&self, job: DiskJob) {
        if let Some(jobs) = &self.jobs {
            let _ = jobs.send(job);
        }
    }
}

impl Drop for Disk {
    /// Waits for the queued jobs, after which every open cache is closed.
    fn drop(&mut self) {
        self.jobs = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

struct Folder {
    bytes: u64,
    open: bool,
    used: SystemTime,
}

/// Caches of torrents not open are deleted, least recently used first, whenever the
/// whole exceeds the budget.
struct Cache {
    dir: PathBuf,
    budget: u64,
    used: u64,
    folders: HashMap<InfoHash, Folder>,
}

impl Cache {
    fn scan(dir: PathBuf, budget: u64) -> Cache {
        let mut folders = HashMap::new();
        for entry in fs::read_dir(&dir).into_iter().flatten().flatten() {
            let name = entry.file_name();
            let Some(hash) = name.to_str().and_then(|n| n.parse::<InfoHash>().ok()) else {
                continue;
            };
            let used = entry
                .metadata()
                .and_then(|m| m.modified())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            let bytes = folder_bytes(&entry.path());
            folders.insert(
                hash,
                Folder {
                    bytes,
                    open: false,
                    used,
                },
            );
        }
        let used = folders.values().map(|f| f.bytes).sum();
        let mut cache = Cache {
            dir,
            budget,
            used,
            folders,
        };
        cache.trim();
        cache
    }

    fn run(mut self, jobs: &Receiver<DiskJob>, done: &Sender<Done>, waker: &Waker) {
        while let Ok(job) = jobs.recv() {
            let result = match job {
                DiskJob::Open(torrent) => {
                    let (pieces, trusted) = self.open(torrent);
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
                    result: fs::read(self.piece_path(torrent, piece)).map_err(|e| e.to_string()),
                },
                DiskJob::Discard { torrent, pieces } => {
                    self.discard(torrent, &pieces);
                    continue;
                }
                DiskJob::Close(torrent) => {
                    self.close(torrent);
                    continue;
                }
            };
            if done.send(result).is_ok() {
                let _ = waker.wake();
            }
        }
        let open: Vec<InfoHash> = self
            .folders
            .iter()
            .filter(|(_, f)| f.open)
            .map(|(h, _)| *h)
            .collect();
        for torrent in open {
            self.close(torrent);
        }
    }

    fn folder_path(&self, torrent: InfoHash) -> PathBuf {
        self.dir.join(torrent.to_string())
    }

    fn piece_path(&self, torrent: InfoHash, piece: u32) -> PathBuf {
        self.folder_path(torrent).join(piece.to_string())
    }

    /// The pieces held, and whether the last run closed the folder.
    fn open(&mut self, torrent: InfoHash) -> (Vec<u32>, bool) {
        let path = self.folder_path(torrent);
        let mark = path.join(OPEN_MARK);
        let trusted = !mark.exists();
        if let Err(e) = fs::create_dir_all(&path).and_then(|()| fs::write(&mark, [])) {
            log::warn!("no disk cache for {torrent}: {e}");
            return (Vec::new(), true);
        }
        let mut pieces = Vec::new();
        let mut bytes = 0;
        for entry in fs::read_dir(&path).into_iter().flatten().flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if let Ok(piece) = name.parse::<u32>() {
                pieces.push(piece);
                bytes += entry.metadata().map_or(0, |m| m.len());
            } else if name.ends_with(".tmp") {
                let _ = fs::remove_file(entry.path());
            }
        }
        let folder = self.folders.entry(torrent).or_insert(Folder {
            bytes: 0,
            open: true,
            used: SystemTime::now(),
        });
        self.used = self.used.saturating_sub(folder.bytes) + bytes;
        folder.bytes = bytes;
        folder.open = true;
        (pieces, trusted)
    }

    fn write(&mut self, torrent: InfoHash, piece: u32, data: &[u8]) -> bool {
        let path = self.piece_path(torrent, piece);
        let Some(folder) = self.folders.get_mut(&torrent).filter(|f| f.open) else {
            return false;
        };
        let old = fs::metadata(&path).map_or(0, |m| m.len());
        if let Err(e) = state::write_file(&path, data) {
            log::debug!("could not cache piece {piece} of {torrent}: {e}");
            return false;
        }
        folder.bytes = folder.bytes.saturating_sub(old) + data.len() as u64;
        self.used = self.used.saturating_sub(old) + data.len() as u64;
        self.trim();
        true
    }

    fn discard(&mut self, torrent: InfoHash, pieces: &[u32]) {
        for &piece in pieces {
            let path = self.piece_path(torrent, piece);
            let Ok(len) = fs::metadata(&path).map(|m| m.len()) else {
                continue;
            };
            if fs::remove_file(&path).is_ok() {
                self.used = self.used.saturating_sub(len);
                if let Some(folder) = self.folders.get_mut(&torrent) {
                    folder.bytes = folder.bytes.saturating_sub(len);
                }
            }
        }
    }

    fn close(&mut self, torrent: InfoHash) {
        let path = self.folder_path(torrent);
        let Some(folder) = self.folders.get_mut(&torrent).filter(|f| f.open) else {
            return;
        };
        folder.open = false;
        folder.used = SystemTime::now();
        if folder.bytes == 0 {
            self.folders.remove(&torrent);
            let _ = fs::remove_dir_all(&path);
        } else {
            let _ = fs::remove_file(path.join(OPEN_MARK));
        }
        self.trim();
    }

    fn trim(&mut self) {
        while self.used > self.budget {
            let Some(torrent) = self
                .folders
                .iter()
                .filter(|(_, f)| !f.open)
                .min_by_key(|(_, f)| f.used)
                .map(|(h, _)| *h)
            else {
                return;
            };
            let folder = self.folders.remove(&torrent).unwrap();
            let _ = fs::remove_dir_all(self.folder_path(torrent));
            self.used = self.used.saturating_sub(folder.bytes);
            log::debug!("dropped the disk cache of {torrent} to make room");
        }
    }
}

fn folder_bytes(path: &Path) -> u64 {
    fs::read_dir(path)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.metadata().ok())
        .map(|m| m.len())
        .sum()
}
