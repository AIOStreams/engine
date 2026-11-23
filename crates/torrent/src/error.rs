use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Bencode(&'static str),
    /// A `.torrent` or info dictionary that can't be used.
    Metainfo(&'static str),
    Magnet(&'static str),
    /// Not an info hash, magnet link or `.torrent`.
    Source(&'static str),
    /// A peer, tracker or DHT node broke its protocol.
    Protocol(&'static str),
    /// The torrent has no file matching the choice.
    NoFile,
    UnknownTorrent,
    UnknownStream,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Bencode(why) => write!(f, "bad bencode: {why}"),
            Error::Metainfo(why) => write!(f, "bad metainfo: {why}"),
            Error::Magnet(why) => write!(f, "bad magnet link: {why}"),
            Error::Source(why) => write!(f, "bad torrent source: {why}"),
            Error::Protocol(why) => write!(f, "protocol error: {why}"),
            Error::NoFile => f.write_str("no such file in the torrent"),
            Error::UnknownTorrent => f.write_str("unknown torrent"),
            Error::UnknownStream => f.write_str("unknown stream"),
        }
    }
}

impl std::error::Error for Error {}
