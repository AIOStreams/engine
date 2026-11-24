mod blocklist;
mod disk;
mod dns;
mod engine;
mod net;
mod portmap;
mod reactor;
mod socks;
mod source;
mod state;
mod stats;
mod stream;
mod workers;

pub use aiostreams_stream::Stats;
pub use aiostreams_torrent as torrent;
pub use blocklist::load_blocklist;
pub use engine::{Engine, Options, Scrape};
pub use net::Bind;
pub use socks::Proxy;
pub use state::{LastOutcome, Outcome};
pub use stream::{Reader, Stream};

use std::fmt;

#[derive(Debug)]
pub enum Error {
    Torrent(aiostreams_torrent::Error),
    Stopped,
    /// Keeping files needs a download folder in `Options`.
    NoDownloadFolder,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Torrent(e) => e.fmt(f),
            Error::Stopped => f.write_str("the torrent engine has stopped"),
            Error::NoDownloadFolder => f.write_str("no download folder to keep files in"),
        }
    }
}

impl std::error::Error for Error {}

impl From<aiostreams_torrent::Error> for Error {
    fn from(e: aiostreams_torrent::Error) -> Error {
        Error::Torrent(e)
    }
}
