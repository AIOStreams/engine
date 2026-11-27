use log::{LevelFilter, Log, Metadata, Record};
use std::time::Instant;

/// The level comes from `ENGINE_LOG`: error, warn, info, debug or trace.
struct Stderr {
    start: Instant,
}

impl Log for Stderr {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    /// A parent parses these lines: `[  12 ms] LEVEL crate: message`.
    fn log(&self, record: &Record<'_>) {
        let t = self.start.elapsed();
        let source = record.target().split("::").next().unwrap_or_default();
        eprintln!(
            "[{:>6} ms] {:<5} {}: {}",
            t.as_millis(),
            record.level(),
            source.replace('_', "-"),
            record.args()
        );
    }

    fn flush(&self) {}
}

pub fn level(name: &str) -> Option<LevelFilter> {
    Some(match name {
        "error" => LevelFilter::Error,
        "warn" => LevelFilter::Warn,
        "info" => LevelFilter::Info,
        "debug" => LevelFilter::Debug,
        "trace" => LevelFilter::Trace,
        _ => return None,
    })
}

pub fn init() {
    let level = std::env::var("ENGINE_LOG").ok().as_deref().and_then(level).unwrap_or(LevelFilter::Warn);
    if log::set_logger(Box::leak(Box::new(Stderr {
        start: Instant::now(),
    })))
    .is_ok()
    {
        log::set_max_level(level);
    }
}
