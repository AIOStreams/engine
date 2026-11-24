//! Files of imported NZBs served to players: each request gets a reader in the reactor,
//! which fetches ahead of it and answers its reads as the articles land.

use crate::engine::{Engine, Shared};
use crate::reactor::Command;
use std::io;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{RecvTimeoutError, sync_channel};
use std::time::Duration;
use stream::FileInfo;
use usenet::layout::Layout;
use usenet::read::{Check, Read, Release};

/// How long a read may wait for its bytes.
const DEADLINE: Duration = Duration::from_secs(60);
/// Articles a request's read-ahead may keep in flight.
pub const WINDOW: u32 = 32;

/// A release the reactor reads files of. Dropping the last handle forgets it.
pub struct Opened {
    shared: Arc<Shared>,
    id: u64,
}

/// One file of a release. Its readers share what the file has lost.
pub struct Stream {
    release: Arc<Opened>,
    id: u64,
    name: String,
    layout: Layout,
    checks: Vec<Check>,
    window: u32,
}

impl Engine {
    /// Hands `release` to the reactor, for streams of its files.
    pub fn open(&self, release: Release) -> Arc<Opened> {
        let id = self.shared.tickets.fetch_add(1, Ordering::Relaxed);
        self.shared.send(Command::Release {
            id,
            release: Box::new(release),
        });
        Arc::new(Opened {
            shared: self.shared.clone(),
            id,
        })
    }
}

impl Opened {
    /// Serves `layout`, one of the release's files, as `name`; `checks` vouch for its
    /// placed bytes.
    pub fn stream(self: &Arc<Self>, name: String, layout: Layout, checks: Vec<Check>) -> Stream {
        Stream {
            release: self.clone(),
            id: self.shared.tickets.fetch_add(1, Ordering::Relaxed),
            name,
            layout,
            checks,
            window: WINDOW,
        }
    }

    /// Fetches the article holding a file's first byte, so a player's first read finds it.
    pub fn warm(&self, layout: Layout) {
        self.shared.send(Command::Warm { release: self.id, layout });
    }

    /// A posted file's exact size, from its first or last article when the import didn't
    /// learn it; `None` when neither shows it.
    pub fn posted_size(&self, file: u32) -> Result<Option<u64>, crate::Error> {
        let (reply, answer) = sync_channel(1);
        if !self.shared.send(Command::Size { release: self.id, file, reply }) {
            return Err(crate::Error::Stopped);
        }
        match answer.recv_timeout(DEADLINE) {
            Ok(sized) => sized.map_err(crate::Error::Fetch),
            Err(RecvTimeoutError::Timeout) => Err(crate::Error::TimedOut),
            Err(RecvTimeoutError::Disconnected) => Err(crate::Error::Stopped),
        }
    }
}

impl Drop for Opened {
    fn drop(&mut self) {
        self.shared.send(Command::DropRelease(self.id));
    }
}

impl Stream {
    pub fn set_window(&mut self, window: u32) {
        self.window = window.clamp(1, 256);
    }

    pub fn size(&self) -> u64 {
        self.layout.size()
    }
}

impl stream::Source for Stream {
    fn info(&self, _: Duration) -> io::Result<FileInfo> {
        Ok(FileInfo {
            name: self.name.clone(),
            length: self.layout.size(),
        })
    }

    fn open(&self) -> io::Result<Box<dyn stream::Reader>> {
        let shared = &self.release.shared;
        let id = shared.tickets.fetch_add(1, Ordering::Relaxed);
        let opened = shared.send(Command::OpenReader {
            id,
            release: self.release.id,
            target: self.id,
            layout: self.layout.clone(),
            checks: self.checks.clone(),
            window: self.window,
        });
        if !opened {
            return Err(io::Error::other(crate::Error::Stopped));
        }
        Ok(Box::new(Reader {
            release: self.release.clone(),
            id,
        }))
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.release.shared.send(Command::DropTarget(self.id));
    }
}

/// One request's reader. Dropping it cancels what it still has on the way.
pub struct Reader {
    // Keeps the release in the reactor for as long as the reader reads it.
    release: Arc<Opened>,
    id: u64,
}

impl stream::Reader for Reader {
    fn bound(&mut self, end: u64) {
        self.release.shared.send(Command::Bound { reader: self.id, end });
    }

    fn read(&mut self, offset: u64, max: usize, sink: &mut dyn FnMut(&[u8]) -> io::Result<()>) -> io::Result<usize> {
        let (reply, answer) = sync_channel(1);
        let sent = self.release.shared.send(Command::Read {
            reader: self.id,
            offset,
            max: max as u64,
            reply,
        });
        if !sent {
            return Err(io::Error::other(crate::Error::Stopped));
        }
        match answer.recv_timeout(DEADLINE) {
            Ok(Read::Data(chunks)) => {
                let mut n = 0;
                for chunk in &chunks {
                    sink(chunk.bytes())?;
                    n += chunk.bytes().len();
                }
                Ok(n)
            }
            Ok(Read::End) => Ok(0),
            Ok(Read::Failed(stop)) => Err(io::Error::other(format!("{stop:?}"))),
            Ok(Read::Pending) => Err(io::Error::other("read left pending")),
            Err(RecvTimeoutError::Timeout) => Err(io::Error::new(io::ErrorKind::TimedOut, "no articles in time")),
            Err(RecvTimeoutError::Disconnected) => Err(io::Error::other(crate::Error::Stopped)),
        }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.release.shared.send(Command::DropReader(self.id));
    }
}
