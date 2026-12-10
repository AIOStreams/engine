//! Files of imported NZBs served to players: each request gets a reader in the reactor,
//! which fetches ahead of it and answers its reads as the articles land.

use crate::engine::{Engine, Shared};
use crate::reactor::{Answer, Command};
use crate::stats::{Meter, StreamStatus};
use std::io;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{RecvTimeoutError, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use stream::{FileInfo, Stats};
use usenet::ebml::{Fill, Plan};
use usenet::layout::Layout;
use usenet::read::{Check, Read, Release};

/// How long a read may wait for its bytes.
const DEADLINE: Duration = Duration::from_secs(60);
/// How often a waiting read checks that its player hasn't left.
const PROBE: Duration = Duration::from_millis(100);
const STATUS_WAIT: Duration = Duration::from_secs(1);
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
    /// Matroska Voids placed over lost bytes, when they are rewritten.
    voids: Option<Arc<Plan>>,
    bitrate: Option<u64>,
    meter: Mutex<Meter>,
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
            voids: None,
            bitrate: None,
            meter: Mutex::default(),
        }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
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

    /// Serves lost bytes of this Matroska file as Void elements a demuxer skips.
    pub fn fill_matroska(&mut self) {
        self.voids = Some(Arc::default());
    }

    pub fn size(&self) -> u64 {
        self.layout.size()
    }

    /// Bytes a second the file plays at, for the seconds its read-ahead holds.
    pub fn set_bitrate(&mut self, bitrate: Option<u64>) {
        self.bitrate = bitrate;
    }

    pub fn status(&self) -> Result<StreamStatus, crate::Error> {
        let (reply, answer) = sync_channel(1);
        if !self.release.shared.send(Command::Stats { target: self.id, reply }) {
            return Err(crate::Error::Stopped);
        }
        match answer.recv_timeout(STATUS_WAIT) {
            Ok(status) => Ok(status),
            Err(RecvTimeoutError::Timeout) => Err(crate::Error::TimedOut),
            Err(RecvTimeoutError::Disconnected) => Err(crate::Error::Stopped),
        }
    }

    fn reader(&self, background: bool) -> io::Result<Box<dyn stream::Reader>> {
        let shared = &self.release.shared;
        let id = shared.tickets.fetch_add(1, Ordering::Relaxed);
        let opened = shared.send(Command::OpenReader {
            id,
            release: self.release.id,
            target: self.id,
            layout: self.layout.clone(),
            checks: self.checks.clone(),
            window: self.window,
            background,
        });
        if !opened {
            return Err(io::Error::other(crate::Error::Stopped));
        }
        Ok(Box::new(Reader {
            release: self.release.clone(),
            id,
            size: self.layout.size(),
            filling: self.voids.clone().map(|voids| Filling {
                voids,
                fill: None,
                input: 0,
                output: 0,
            }),
        }))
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
        self.reader(false)
    }

    fn open_background(&self) -> io::Result<Box<dyn stream::Reader>> {
        self.reader(true)
    }

    fn stats(&self) -> Option<Stats> {
        let status = self.status().ok()?;
        Some(self.meter.lock().unwrap_or_else(|e| e.into_inner()).stats(&status, self.bitrate))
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
    size: u64,
    filling: Option<Filling>,
}

/// A Matroska file's bytes going through the Void rewriter, which may hold some back
/// until it sees how far damage reaches.
struct Filling {
    voids: Arc<Plan>,
    fill: Option<Fill>,
    /// The next byte to ask the reactor for, and the next to hand the player.
    input: u64,
    output: u64,
}

impl Reader {
    fn ask(&self, offset: u64, max: usize, sink: &mut dyn FnMut(&[u8]) -> io::Result<()>) -> io::Result<Answer> {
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
        let deadline = Instant::now() + DEADLINE;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match answer.recv_timeout(left.min(PROBE)) {
                Err(RecvTimeoutError::Timeout) if left > PROBE => sink(&[])?,
                Err(RecvTimeoutError::Timeout) => return Err(io::Error::new(io::ErrorKind::TimedOut, "no articles in time")),
                Err(RecvTimeoutError::Disconnected) => return Err(io::Error::other(crate::Error::Stopped)),
                Ok(Answer { read: Read::Failed(stop), .. }) => return Err(io::Error::other(format!("{stop:?}"))),
                Ok(Answer { read: Read::Pending, .. }) => return Err(io::Error::other("read left pending")),
                Ok(answer) => return Ok(answer),
            }
        }
    }

    fn read_filled(&mut self, f: &mut Filling, offset: u64, max: usize, sink: &mut dyn FnMut(&[u8]) -> io::Result<()>) -> io::Result<usize> {
        if f.fill.is_none() || offset != f.output {
            f.fill = Some(Fill::new(offset, self.size));
            (f.input, f.output) = (offset, offset);
        }
        let fill = f.fill.as_mut().expect("made above");
        let mut failed = None;
        let mut sent = 0;
        // Until something goes out: a Void being decided holds its bytes back.
        loop {
            let answer = self.ask(f.input, max, sink)?;
            let mut out = |bytes: &[u8]| {
                if failed.is_none()
                    && let Err(e) = sink(bytes)
                {
                    failed = Some(e);
                }
                sent += bytes.len();
            };
            let ended = match answer.read {
                Read::Data(chunks) => {
                    for chunk in &chunks {
                        fill.feed(chunk.bytes(), &answer.padded, &f.voids, &mut out);
                        f.input += chunk.bytes().len() as u64;
                    }
                    false
                }
                _ => {
                    fill.finish(&mut out);
                    true
                }
            };
            if sent > 0 || ended {
                break;
            }
        }
        if let Some(e) = failed {
            return Err(e);
        }
        f.output += sent as u64;
        Ok(sent)
    }
}

impl stream::Reader for Reader {
    fn bound(&mut self, end: u64) {
        self.release.shared.send(Command::Bound { reader: self.id, end });
    }

    fn read(&mut self, offset: u64, max: usize, sink: &mut dyn FnMut(&[u8]) -> io::Result<()>) -> io::Result<usize> {
        if let Some(mut filling) = self.filling.take() {
            let read = self.read_filled(&mut filling, offset, max, sink);
            self.filling = Some(filling);
            return read;
        }
        match self.ask(offset, max, sink)?.read {
            Read::Data(chunks) => {
                let mut n = 0;
                for chunk in &chunks {
                    sink(chunk.bytes())?;
                    n += chunk.bytes().len();
                }
                Ok(n)
            }
            _ => Ok(0),
        }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.release.shared.send(Command::DropReader(self.id));
    }
}
