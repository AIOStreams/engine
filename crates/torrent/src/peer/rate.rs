use std::time::Duration;

/// Bytes per second, smoothed over sampling windows.
#[derive(Debug, Clone, Default)]
pub(crate) struct Rate {
    window: u64,
    rate: f64,
    samples: u32,
}

impl Rate {
    pub fn add(&mut self, bytes: u64) {
        self.window += bytes;
    }

    /// Folds what arrived since the last sample into the rate.
    pub fn sample(&mut self, elapsed: Duration) {
        let secs = elapsed.as_secs_f64();
        if secs <= 0.0 {
            return;
        }
        let now = self.window as f64 / secs;
        self.rate = if self.samples == 0 {
            now
        } else {
            self.rate * 0.5 + now * 0.5
        };
        self.window = 0;
        self.samples += 1;
    }

    pub fn get(&self) -> f64 {
        self.rate
    }
}
