mod census;
mod disk;
mod engine;
pub mod files;
mod import;
mod reactor;
mod releases;
pub mod repair;
mod stats;
mod streams;

pub use ::usenet;
pub use engine::{CensusOptions, Engine, Fetching, Options};
pub use import::Imported;
pub use reactor::Event;
pub use releases::Added;
pub use stats::{ReaderStatus, StreamStatus};
pub use streams::{Opened, Reader, Stream, WINDOW};

use std::fmt;

#[derive(Debug)]
pub enum Error {
    Fetch(usenet::fetch::FetchError),
    Nzb(usenet::nzb::NzbError),
    /// No article shows a posted file's size.
    NoSize,
    Stopped,
    TimedOut,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Fetch(e) => e.fmt(f),
            Error::Nzb(e) => e.fmt(f),
            Error::NoSize => f.write_str("no article shows the file's size"),
            Error::Stopped => f.write_str("the usenet engine has stopped"),
            Error::TimedOut => f.write_str("timed out"),
        }
    }
}

impl std::error::Error for Error {}
