//! Rebuilt slices on disk while a repair's passes solve windows of them, so a pass holds
//! only its rows.

use crate::disk::{read_at, write_at};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use usenet::nzb::ContentHash;

/// The folder under the engine's state, cleared as the engine starts.
pub(crate) const STAGING: &str = "rebuilding";

/// One file of slots, a slice each; removed when dropped.
pub(super) struct Staging {
    file: File,
    path: PathBuf,
    slice: u64,
}

impl Staging {
    pub(super) fn create(dir: &Path, release: ContentHash, slice: u64) -> io::Result<Staging> {
        fs::create_dir_all(dir)?;
        let path = dir.join(release.to_string());
        let file = File::options().read(true).write(true).create(true).truncate(true).open(&path)?;
        Ok(Staging { file, path, slice })
    }

    pub(super) fn write(&self, slot: usize, at: u64, bytes: &[u8]) -> io::Result<()> {
        write_at(&self.file, bytes, slot as u64 * self.slice + at)
    }

    pub(super) fn read(&self, slot: usize, at: u64, buf: &mut [u8]) -> io::Result<()> {
        match read_at(&self.file, buf, slot as u64 * self.slice + at)? {
            n if n == buf.len() => Ok(()),
            _ => Err(io::ErrorKind::UnexpectedEof.into()),
        }
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}
