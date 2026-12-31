//! Imported releases kept on disk, each as the NZB it was imported from and what reading
//! its files needs, so another open or a restart never imports it again. Anything
//! missing or unreadable is imported again from the NZB.

use crate::{Engine, Error};
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use usenet::holes::Run;
use usenet::import::{Discs, Listing};
use usenet::layout::Moves;
use usenet::nzb::{ContentHash, Nzb};
use usenet::read::{Release, Saved};

/// Records of another version are imported again from their NZB.
const VERSION: u32 = 2;

pub(crate) struct Releases {
    dir: PathBuf,
}

#[derive(Serialize, Deserialize)]
struct Record {
    version: u32,
    took_ms: u64,
    saved: Saved,
    listing: Listing,
    #[serde(default)]
    discs: Discs,
}

/// As much of a record as any version keeps.
#[derive(Deserialize)]
struct Head {
    version: u32,
    saved: HeadSaved,
}

#[derive(Deserialize)]
struct HeadSaved {
    password: Option<String>,
}

/// A release ready to read.
pub struct Added {
    pub hash: ContentHash,
    pub listing: Listing,
    /// How long its import took, now or when it was kept.
    pub took: Duration,
    /// Kept from before rather than imported now.
    pub kept: bool,
    pub release: Release,
    /// The import's census, still checking the release.
    pub census: Option<u64>,
    pub discs: Discs,
}

enum Kept {
    Ready(Box<Added>),
    /// The NZB with nothing usable beside it, and the password it was last imported with.
    Nzb(Nzb, Option<String>),
}

impl Releases {
    pub fn new(dir: PathBuf) -> Releases {
        Releases { dir }
    }

    fn save_nzb(&self, hash: ContentHash, nzb: &[u8]) -> io::Result<PathBuf> {
        let dir = self.dir.join(hash.to_string());
        fs::create_dir_all(&dir)?;
        let kept = dir.join("nzb.gz");
        if !kept.exists() {
            let mut gz = GzEncoder::new(Vec::new(), Compression::fast());
            gz.write_all(nzb)?;
            write_whole(&kept, &gz.finish()?)?;
        }
        Ok(dir)
    }

    fn save(&self, nzb: &[u8], added: &Added) -> io::Result<()> {
        let dir = self.save_nzb(added.hash, nzb)?;
        let record = Record {
            version: VERSION,
            took_ms: added.took.as_millis() as u64,
            saved: added.release.save(),
            listing: added.listing.clone(),
            discs: added.discs,
        };
        write_whole(&dir.join("release.json"), &serde_json::to_vec(&record)?)
    }

    fn nzb(&self, hash: ContentHash) -> io::Result<Option<Vec<u8>>> {
        let gz = match fs::read(self.dir.join(hash.to_string()).join("nzb.gz")) {
            Ok(gz) => gz,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut text = Vec::new();
        GzDecoder::new(&gz[..]).read_to_end(&mut text)?;
        Ok(Some(text))
    }

    fn load(&self, hash: ContentHash) -> io::Result<Option<Kept>> {
        let dir = self.dir.join(hash.to_string());
        let Some(text) = self.nzb(hash)? else { return Ok(None) };
        let nzb = Nzb::parse(&text).map_err(io::Error::other)?;
        if nzb.hash != hash {
            return Ok(None);
        }
        let record = match fs::read(dir.join("release.json")) {
            Ok(record) => record,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Some(Kept::Nzb(nzb, None))),
            Err(e) => return Err(e),
        };
        let head: Head = serde_json::from_slice(&record)?;
        if head.version != VERSION {
            return Ok(Some(Kept::Nzb(nzb, head.saved.password)));
        }
        let record: Record = serde_json::from_slice(&record)?;
        Ok(Some(match Release::restore(nzb, record.saved) {
            Ok(release) if record.listing.locked(release.keys()) => Kept::Nzb(release.nzb, head.saved.password),
            Ok(release) => Kept::Ready(Box::new(Added {
                hash,
                listing: record.listing,
                took: Duration::from_millis(record.took_ms),
                kept: true,
                release,
                census: None,
                discs: record.discs,
            })),
            Err(nzb) => Kept::Nzb(nzb, head.saved.password),
        }))
    }

    fn update(&self, hash: ContentHash, change: impl FnOnce(&mut Saved)) -> io::Result<()> {
        let path = self.dir.join(hash.to_string()).join("release.json");
        let mut record: Record = serde_json::from_slice(&fs::read(&path)?)?;
        if record.version == VERSION {
            change(&mut record.saved);
            write_whole(&path, &serde_json::to_vec(&record)?)?;
        }
        Ok(())
    }

    fn remove(&self, hash: ContentHash) -> io::Result<()> {
        match fs::remove_dir_all(self.dir.join(hash.to_string())) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }
}

impl Engine {
    /// The release `nzb`, parsed from `text`, holds: the kept one when it was imported
    /// with this password and `discs`, else imported now, from the kept NZB when there is one,
    /// and kept.
    pub fn add(&self, nzb: Nzb, text: &[u8], password: Option<&str>, discs: Discs) -> Result<Added, Error> {
        let password = password.filter(|p| !p.is_empty());
        let from = match self.kept(nzb.hash) {
            Some(Kept::Ready(added)) if added.release.keys().password() == password && added.discs == discs => return Ok(*added),
            Some(Kept::Ready(added)) => added.release.nzb,
            Some(Kept::Nzb(kept, _)) => kept,
            None => nzb,
        };
        self.import_and_keep(text, from, password, discs)
    }

    /// A kept release, imported again when it was kept by another version or with other
    /// `discs`.
    pub fn stored(&self, hash: ContentHash, discs: Discs) -> Result<Option<Added>, Error> {
        // Its NZB is kept already, so saving it again writes nothing.
        match self.kept(hash) {
            Some(Kept::Ready(added)) if added.discs == discs => Ok(Some(*added)),
            Some(Kept::Ready(added)) => {
                let password = added.release.keys().password().map(str::to_string);
                self.import_and_keep(&[], added.release.nzb, password.as_deref(), discs).map(Some)
            }
            Some(Kept::Nzb(nzb, password)) => self.import_and_keep(&[], nzb, password.as_deref(), discs).map(Some),
            None => Ok(None),
        }
    }

    /// A kept release as it was imported, for work that reads only its posted files.
    pub fn kept_release(&self, hash: ContentHash) -> Option<Added> {
        match self.kept(hash)? {
            Kept::Ready(added) => Some(*added),
            Kept::Nzb(..) => None,
        }
    }

    /// Keeps an NZB before any import, which a later open imports from.
    pub fn keep_nzb(&self, nzb: &Nzb, text: &[u8]) -> io::Result<()> {
        match self.releases.as_ref() {
            Some(releases) => releases.save_nzb(nzb.hash, text).map(drop),
            None => Err(io::Error::other("the engine has no state folder")),
        }
    }

    /// Bytes of the kept releases' NZBs and records, and of rebuilt articles.
    pub fn kept_bytes(&self) -> (u64, u64) {
        match &self.state {
            Some(state) => (folder_bytes(&state.join("releases")), folder_bytes(&state.join("repairs"))),
            None => (0, 0),
        }
    }

    pub fn kept_nzb(&self, hash: ContentHash) -> io::Result<Option<Vec<u8>>> {
        match self.releases.as_ref() {
            Some(releases) => releases.nzb(hash),
            None => Ok(None),
        }
    }

    /// Keeps a release's missing articles with it, so a replay pads them at once.
    pub fn keep_holes(&self, hash: ContentHash, holes: &[Run]) {
        if let Some(Err(e)) = self.releases.as_ref().map(|r| r.update(hash, |saved| saved.holes = holes.to_vec())) {
            log::warn!("holes of release {hash} not kept: {e}");
        }
    }

    pub fn keep_moves(&self, hash: ContentHash, moves: &Moves) {
        if let Some(Err(e)) = self.releases.as_ref().map(|r| r.update(hash, |saved| saved.moves = moves.clone())) {
            log::warn!("moved volumes of release {hash} not kept: {e}");
        }
    }

    pub fn forget(&self, hash: ContentHash) {
        if let Some(Err(e)) = self.releases.as_ref().map(|r| r.remove(hash)) {
            log::warn!("release {hash} not removed: {e}");
        }
    }

    fn kept(&self, hash: ContentHash) -> Option<Kept> {
        match self.releases.as_ref()?.load(hash) {
            Ok(kept) => kept,
            Err(e) => {
                log::warn!("release {hash} kept unreadably, importing again: {e}");
                None
            }
        }
    }

    fn import_and_keep(&self, text: &[u8], nzb: Nzb, password: Option<&str>, discs: Discs) -> Result<Added, Error> {
        let hash = nzb.hash;
        let (imported, release) = self.import_release(nzb, password, discs)?;
        let added = Added {
            hash,
            listing: imported.listing,
            took: imported.took,
            kept: false,
            release,
            census: imported.census,
            discs,
        };
        // A post the providers couldn't be asked about is known nothing of yet.
        if let Some(releases) = self.releases.as_ref().filter(|_| added.listing.unavailable.is_none())
            && let Err(e) = releases.save(text, &added)
        {
            log::warn!("release {hash} not kept: {e}");
        }
        Ok(added)
    }
}

fn folder_bytes(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => folder_bytes(&e.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}

/// Writes beside `path` and renames over it, so a crash never leaves half a file.
fn write_whole(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let partial = path.with_extension("partial");
    fs::write(&partial, bytes)?;
    fs::rename(&partial, path)
}
