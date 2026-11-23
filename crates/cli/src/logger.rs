use log::{LevelFilter, Log, Metadata, Record};
use std::time::Instant;

/// The level comes from `TORRENT_LOG`: error, warn, info, debug or trace.
struct Stderr {
    start: Instant,
}

impl Log for Stderr {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &Record<'_>) {
        let t = self.start.elapsed();
        eprintln!(
            "[{:>6} ms] {:<5} {}",
            t.as_millis(),
            record.level(),
            record.args()
        );
    }

    fn flush(&self) {}
}

pub fn init() {
    let level = match std::env::var("TORRENT_LOG").as_deref() {
        Ok("error") => LevelFilter::Error,
        Ok("info") => LevelFilter::Info,
        Ok("debug") => LevelFilter::Debug,
        Ok("trace") => LevelFilter::Trace,
        _ => LevelFilter::Warn,
    };
    if log::set_logger(Box::leak(Box::new(Stderr {
        start: Instant::now(),
    })))
    .is_ok()
    {
        log::set_max_level(level);
    }
}
