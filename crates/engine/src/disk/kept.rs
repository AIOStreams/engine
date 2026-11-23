use super::layout::Layout;
use crate::state;
use aiostreams_torrent::{Bitfield, InfoHash};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Writes between saves of the record of which pieces the files hold.
const SAVE_EVERY: u32 = 64;

/// A torrent's files written in place, with a record of which pieces they hold.
pub(super) struct Kept {
    layout: Layout,
    have: Bitfield,
    record: PathBuf,
    unsaved: u32,
}

impl Kept {
    /// The files, the pieces their record says they hold, and whether the last run
    /// closed them.
    pub fn open(torrent: InfoHash, layout: Layout, records: &Path) -> (Kept, Vec<u32>, bool) {
        let record = records.join(torrent.to_string());
        let mark = mark(&record);
        let trusted = !mark.exists();
        if let Err(e) = fs::create_dir_all(records).and_then(|()| fs::write(&mark, [])) {
            log::warn!("no record of the files kept for {torrent}: {e}");
        }
        let count = layout.piece_count();
        let mut have = fs::read(&record)
            .ok()
            .and_then(|b| Bitfield::from_wire(&b, count))
            .unwrap_or_else(|| Bitfield::new(count));
        for file in layout.files() {
            if !file.padding && file.length > 0 && !file.path.exists() {
                for piece in layout.pieces_of(file) {
                    have.clear(piece);
                }
            }
        }
        let pieces = have.ones().collect();
        let kept = Kept {
            layout,
            have,
            record,
            unsaved: 0,
        };
        (kept, pieces, trusted)
    }

    /// Moves a cache folder's pieces into the files; returns those moved.
    pub fn adopt(&mut self, folder: &Path, pieces: &[u32]) -> Vec<u32> {
        let mut moved = Vec::new();
        for &piece in pieces {
            if piece >= self.layout.piece_count() {
                continue;
            }
            let data = fs::read(folder.join(piece.to_string()));
            if let Ok(data) = data
                && data.len() == self.layout.piece_size(piece)
                && self.write(piece, &data).is_ok()
            {
                moved.push(piece);
            }
        }
        let _ = fs::remove_dir_all(folder);
        self.save();
        moved
    }

    pub fn write(&mut self, piece: u32, data: &[u8]) -> io::Result<()> {
        for part in self.layout.parts(piece) {
            if part.file.padding {
                continue;
            }
            let new = !part.file.path.exists();
            if let Some(dir) = part.file.path.parent().filter(|_| new) {
                fs::create_dir_all(dir)?;
            }
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&part.file.path)?;
            if new {
                sparse(&file);
            }
            file.seek(SeekFrom::Start(part.at))?;
            file.write_all(&data[part.within..part.within + part.len])?;
        }
        self.have.set(piece);
        self.unsaved += 1;
        if self.unsaved >= SAVE_EVERY {
            self.save();
        }
        Ok(())
    }

    pub fn read(&self, piece: u32) -> io::Result<Vec<u8>> {
        let mut data = vec![0; self.layout.piece_size(piece)];
        for part in self.layout.parts(piece) {
            if part.file.padding {
                continue;
            }
            let mut file = File::open(&part.file.path)?;
            file.seek(SeekFrom::Start(part.at))?;
            file.read_exact(&mut data[part.within..part.within + part.len])?;
        }
        Ok(data)
    }

    pub fn forget(&mut self, pieces: &[u32]) {
        for &piece in pieces {
            self.have.clear(piece);
        }
        self.unsaved += 1;
    }

    pub fn close(mut self) {
        self.save();
        let _ = fs::remove_file(mark(&self.record));
    }

    pub fn delete(self) {
        self.layout.delete();
        remove_record(&self.record);
    }

    pub fn delete_record(records: &Path, torrent: InfoHash) {
        remove_record(&records.join(torrent.to_string()));
    }

    fn save(&mut self) {
        self.unsaved = 0;
        if let Err(e) = state::write_file(&self.record, self.have.as_bytes()) {
            log::warn!("could not save {}: {e}", self.record.display());
        }
    }
}

fn mark(record: &Path) -> PathBuf {
    record.with_extension(super::OPEN_MARK)
}

fn remove_record(record: &Path) {
    let _ = fs::remove_file(record);
    let _ = fs::remove_file(mark(record));
}

/// Without it, a write far past a file's end on NTFS waits for the gap to be zeroed.
#[cfg(windows)]
fn sparse(file: &File) {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::System::IO::DeviceIoControl;
    use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;
    let mut returned = 0;
    // SAFETY: the handle is the open file's; no buffers are passed.
    unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_SET_SPARSE,
            std::ptr::null(),
            0,
            std::ptr::null_mut(),
            0,
            &mut returned,
            std::ptr::null_mut(),
        );
    }
}

#[cfg(not(windows))]
fn sparse(_: &File) {}
