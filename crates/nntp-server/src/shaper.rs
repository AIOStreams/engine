use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

/// Paces bytes to a rate: each chunk waits until the chunks before it would have left.
/// Shared between connections for a total cap, or owned by one for its own.
pub struct Pace {
    bytes_per_sec: f64,
    next: Mutex<Option<Instant>>,
}

impl Pace {
    pub fn new(bytes_per_sec: u64) -> Pace {
        Pace {
            bytes_per_sec: bytes_per_sec as f64,
            next: Mutex::new(None),
        }
    }

    pub fn take(&self, bytes: usize) {
        let start = {
            let mut next = self.next.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            // Idle time isn't banked: a quiet second doesn't buy a burst after it.
            let start = next.filter(|t| *t > now).unwrap_or(now);
            *next = Some(start + Duration::from_secs_f64(bytes as f64 / self.bytes_per_sec));
            start
        };
        let now = Instant::now();
        if start > now {
            thread::sleep(start - now);
        }
    }
}
