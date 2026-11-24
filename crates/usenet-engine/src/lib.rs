mod disk;
mod engine;
mod reactor;

pub use ::usenet;
pub use engine::{Engine, Fetching, Options};

use std::fmt;

#[derive(Debug)]
pub enum Error {
    Fetch(usenet::fetch::FetchError),
    Stopped,
    TimedOut,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Fetch(e) => e.fmt(f),
            Error::Stopped => f.write_str("the usenet engine has stopped"),
            Error::TimedOut => f.write_str("timed out"),
        }
    }
}

impl std::error::Error for Error {}
