use aiostreams_stream::{FileInfo, Reader, Source, Stats};
use aiostreams_torrent_engine::torrent::{FileChoice, InfoHash, StreamOptions};
use aiostreams_torrent_engine::{Engine, Error, Stream};
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long a stream stays open with nothing reading it, for the player's next request.
const IDLE: Duration = Duration::from_secs(60);

/// One stream for each file asked for, shared by every request for it.
#[derive(Default)]
pub struct Streams {
    open: Mutex<HashMap<(InfoHash, usize), Arc<Shared>>>,
}

pub struct Shared {
    stream: Stream,
    activity: Arc<Activity>,
}

struct Activity {
    readers: AtomicUsize,
    last: Mutex<Instant>,
}

impl Streams {
    pub fn get(&self, engine: &Engine, hash: InfoHash, file: usize) -> Result<Arc<Shared>, Error> {
        let mut open = self.open.lock().unwrap();
        if let Some(shared) = open.get(&(hash, file)) {
            shared.activity.touch();
            return Ok(shared.clone());
        }
        let options = StreamOptions {
            verified_only: false,
            ..StreamOptions::default()
        };
        let stream = engine.open(hash, FileChoice::Index(file), options)?;
        let shared = Arc::new(Shared {
            stream,
            activity: Arc::new(Activity {
                readers: AtomicUsize::new(0),
                last: Mutex::new(Instant::now()),
            }),
        });
        open.insert((hash, file), shared.clone());
        Ok(shared)
    }

    pub fn find(&self, hash: InfoHash, file: usize) -> Option<Arc<Shared>> {
        self.open.lock().unwrap().get(&(hash, file)).cloned()
    }

    pub fn count(&self) -> usize {
        self.open.lock().unwrap().len()
    }

    /// Closes the streams nothing has read for a while.
    pub fn sweep(&self) {
        self.open.lock().unwrap().retain(|_, s| s.activity.busy());
    }

    pub fn close_torrent(&self, hash: InfoHash) {
        self.open.lock().unwrap().retain(|(h, _), _| *h != hash);
    }

    pub fn clear(&self) {
        self.open.lock().unwrap().clear();
    }
}

impl Activity {
    fn touch(&self) {
        *self.last.lock().unwrap() = Instant::now();
    }

    fn busy(&self) -> bool {
        self.readers.load(Ordering::SeqCst) > 0 || self.last.lock().unwrap().elapsed() < IDLE
    }
}

impl Source for Shared {
    fn info(&self, timeout: Duration) -> io::Result<FileInfo> {
        Source::info(&self.stream, timeout)
    }

    fn open(&self) -> io::Result<Box<dyn Reader>> {
        let reader = Source::open(&self.stream)?;
        self.activity.readers.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(Counted {
            reader,
            activity: self.activity.clone(),
        }))
    }

    fn stats(&self) -> Option<Stats> {
        Source::stats(&self.stream)
    }
}

/// A reader that keeps its stream open while it lives.
struct Counted {
    reader: Box<dyn Reader>,
    activity: Arc<Activity>,
}

impl Reader for Counted {
    fn read(
        &mut self,
        offset: u64,
        max: usize,
        sink: &mut dyn FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<usize> {
        self.reader.read(offset, max, sink)
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.activity.touch();
        self.activity.readers.fetch_sub(1, Ordering::SeqCst);
    }
}
