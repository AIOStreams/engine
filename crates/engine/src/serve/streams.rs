use std::collections::HashMap;
use std::hash::Hash;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use stream::{FileInfo, Reader, Source, Stats};

/// How long a stream stays open with nothing reading it, for the player's next request.
const IDLE: Duration = Duration::from_secs(60);

/// One stream for each file asked for, shared by every request for it.
pub struct Streams<K> {
    open: Mutex<HashMap<K, Arc<Shared>>>,
}

pub struct Shared {
    stream: Box<dyn Source>,
    activity: Arc<Activity>,
}

struct Activity {
    readers: AtomicUsize,
    last: Mutex<Instant>,
}

impl<K> Default for Streams<K> {
    fn default() -> Streams<K> {
        Streams {
            open: Mutex::default(),
        }
    }
}

impl<K: Eq + Hash> Streams<K> {
    /// The stream for `key`, opened with `open` when there is none.
    pub fn get<E>(&self, key: K, open: impl FnOnce() -> Result<Box<dyn Source>, E>) -> Result<Arc<Shared>, E> {
        let mut streams = self.open.lock().unwrap();
        if let Some(shared) = streams.get(&key) {
            shared.activity.touch();
            return Ok(shared.clone());
        }
        let shared = Arc::new(Shared {
            stream: open()?,
            activity: Arc::new(Activity {
                readers: AtomicUsize::new(0),
                last: Mutex::new(Instant::now()),
            }),
        });
        streams.insert(key, shared.clone());
        Ok(shared)
    }

    pub fn find(&self, key: &K) -> Option<Arc<Shared>> {
        self.open.lock().unwrap().get(key).cloned()
    }

    pub fn count(&self) -> usize {
        self.open.lock().unwrap().len()
    }

    /// Closes the streams nothing has read for a while.
    pub fn sweep(&self) {
        self.open.lock().unwrap().retain(|_, s| s.activity.busy());
    }

    pub fn close(&self, mut matching: impl FnMut(&K) -> bool) {
        self.open.lock().unwrap().retain(|k, _| !matching(k));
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
        self.stream.info(timeout)
    }

    fn open(&self) -> io::Result<Box<dyn Reader>> {
        Ok(self.counted(self.stream.open()?))
    }

    fn open_background(&self) -> io::Result<Box<dyn Reader>> {
        Ok(self.counted(self.stream.open_background()?))
    }

    fn stats(&self) -> Option<Stats> {
        self.stream.stats()
    }
}

impl Shared {
    fn counted(&self, reader: Box<dyn Reader>) -> Box<dyn Reader> {
        self.activity.readers.fetch_add(1, Ordering::SeqCst);
        Box::new(Counted {
            reader,
            activity: self.activity.clone(),
        })
    }
}

/// A reader that keeps its stream open while it lives.
struct Counted {
    reader: Box<dyn Reader>,
    activity: Arc<Activity>,
}

impl Reader for Counted {
    fn bound(&mut self, end: u64) {
        self.reader.bound(end);
    }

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
