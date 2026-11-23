use aiostreams_torrent::Time;
use log::{Level, LevelFilter, Log, Metadata, Record};
use std::cell::Cell;

thread_local! {
    static NOW: Cell<Time> = const { Cell::new(Time::ZERO) };
}

/// The virtual time log lines from this thread's run are stamped with.
pub fn set_now(now: Time) {
    NOW.with(|n| n.set(now));
}

/// Prints the core's log lines at `SIM_LOG`'s level, by virtual time.
pub fn init() {
    let level = match std::env::var("SIM_LOG").as_deref() {
        Ok("trace") => LevelFilter::Trace,
        Ok("debug") => LevelFilter::Debug,
        Ok("info") => LevelFilter::Info,
        _ => return,
    };
    if log::set_logger(&Logger).is_ok() {
        log::set_max_level(level);
    }
}

struct Logger;

impl Log for Logger {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() <= Level::Trace
    }

    fn log(&self, record: &Record<'_>) {
        let ms = NOW.with(|n| n.get()).as_micros() / 1000;
        eprintln!("[{ms:>7} ms] {:<5} {}", record.level(), record.args());
    }

    fn flush(&self) {}
}
