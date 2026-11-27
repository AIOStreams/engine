use super::OPEN_MARK;
use crate::state;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::SystemTime;
use torrent::InfoHash;

struct Folder {
    bytes: u64,
    open: bool,
    used: SystemTime,
}

/// A folder per torrent with a file per verified piece. Caches of torrents not open
/// are deleted, least recently used first, whenever the whole exceeds the budget.
pub(super) struct Cache {
    dir: PathBuf,
    budget: u64,
    used: u64,
    folders: HashMap<InfoHash, Folder>,
}

impl Cache {
    pub fn scan(dir: PathBuf, budget: u64) -> Cache {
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

    pub fn publish(&self, size: &super::CacheSize) {
        size.bytes.store(self.used, Ordering::Relaxed);
        size.torrents.store(self.folders.len() as u64, Ordering::Relaxed);
    }

    fn folder_path(&self, torrent: InfoHash) -> PathBuf {
        self.dir.join(torrent.to_string())
    }

    pub fn piece_path(&self, torrent: InfoHash, piece: u32) -> PathBuf {
        self.folder_path(torrent).join(piece.to_string())
    }

    /// The pieces held, and whether the last run closed the folder.
    pub fn open(&mut self, torrent: InfoHash) -> (Vec<u32>, bool) {
        let path = self.folder_path(torrent);
        let mark = path.join(OPEN_MARK);
        let trusted = !mark.exists();
        if let Err(e) = fs::create_dir_all(&path).and_then(|()| fs::write(&mark, [])) {
            log::warn!("no disk cache for {torrent}: {e}");
            return (Vec::new(), true);
        }
        let (pieces, bytes) = list(&path);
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

    /// Hands over a closed folder, to be moved elsewhere: its path, its pieces and
    /// whether the last run closed it.
    pub fn take(&mut self, torrent: InfoHash) -> Option<(PathBuf, Vec<u32>, bool)> {
        let folder = self.folders.get(&torrent).filter(|f| !f.open)?;
        self.used = self.used.saturating_sub(folder.bytes);
        self.folders.remove(&torrent);
        let path = self.folder_path(torrent);
        let (pieces, _) = list(&path);
        let trusted = !path.join(OPEN_MARK).exists();
        Some((path, pieces, trusted))
    }

    pub fn write(&mut self, torrent: InfoHash, piece: u32, data: &[u8]) -> bool {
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

    pub fn discard(&mut self, torrent: InfoHash, pieces: &[u32]) {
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

    pub fn close(&mut self, torrent: InfoHash) {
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

    /// Drops a torrent's pieces, open or not.
    pub fn forget(&mut self, torrent: InfoHash) {
        if let Some(folder) = self.folders.remove(&torrent) {
            self.used = self.used.saturating_sub(folder.bytes);
        }
        let _ = fs::remove_dir_all(self.folder_path(torrent));
    }

    pub fn close_all(&mut self) {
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

/// The pieces in a folder and their bytes, clearing writes a run left unfinished.
fn list(path: &Path) -> (Vec<u32>, u64) {
    let mut pieces = Vec::new();
    let mut bytes = 0;
    for entry in fs::read_dir(path).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Ok(piece) = name.parse::<u32>() {
            pieces.push(piece);
            bytes += entry.metadata().map_or(0, |m| m.len());
        } else if name.ends_with(".tmp") {
            let _ = fs::remove_file(entry.path());
        }
    }
    (pieces, bytes)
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
