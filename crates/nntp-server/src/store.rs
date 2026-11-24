use sha1::{Digest, Sha1};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Article bodies on disk as sent on the wire (dot-stuffed, without the closing `.` line),
/// one file per message-id. A recorded 430 leaves an empty `.missing` marker.
pub struct Store {
    dir: PathBuf,
}

pub enum Lookup {
    Body(Vec<u8>),
    Missing,
    Unknown,
}

impl Store {
    pub fn open(dir: &Path) -> io::Result<Store> {
        fs::create_dir_all(dir)?;
        Ok(Store { dir: dir.into() })
    }

    pub fn get(&self, id: &str) -> io::Result<Lookup> {
        let path = self.path(id);
        match fs::read(&path) {
            Ok(body) => Ok(Lookup::Body(body)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if path.with_extension("missing").exists() {
                    Ok(Lookup::Missing)
                } else {
                    Ok(Lookup::Unknown)
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Connections recording the same article at once each write a file of their own.
    pub fn put(&self, id: &str, body: &[u8]) -> io::Result<()> {
        static WRITES: AtomicU64 = AtomicU64::new(0);
        let path = self.path(id);
        fs::create_dir_all(path.parent().expect("store paths have a parent"))?;
        let n = WRITES.fetch_add(1, Ordering::Relaxed);
        let tmp = path.with_extension(format!("{}-{n}.tmp", std::process::id()));
        fs::write(&tmp, body)?;
        fs::rename(tmp, path)
    }

    pub fn put_missing(&self, id: &str) -> io::Result<()> {
        let path = self.path(id).with_extension("missing");
        fs::create_dir_all(path.parent().expect("store paths have a parent"))?;
        fs::write(path, [])
    }

    fn path(&self, id: &str) -> PathBuf {
        let hash = hex(&Sha1::digest(id.as_bytes()));
        self.dir.join(&hash[..2]).join(&hash[2..])
    }
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
