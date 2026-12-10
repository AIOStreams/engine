use crate::Stats;
use std::io;
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileInfo {
    pub name: String,
    pub length: u64,
}

/// A file that may still be arriving.
pub trait Source: Send + Sync {
    /// Waits up to `timeout` for the file's name and length.
    fn info(&self, timeout: Duration) -> io::Result<FileInfo>;

    /// A cursor for one consumer, such as one request.
    fn open(&self) -> io::Result<Box<dyn Reader>>;

    /// A cursor for background work: it fetches only what it reads, behind other readers.
    fn open_background(&self) -> io::Result<Box<dyn Reader>> {
        self.open()
    }

    fn stats(&self) -> Option<Stats> {
        None
    }
}

pub trait Reader: Send {
    /// Where the request ends, so a reader that fetches ahead can stop there.
    fn bound(&mut self, _end: u64) {}

    /// Waits for bytes at `offset` and hands up to `max` of them to `sink`, in
    /// order. Returns how many; zero at the end of the file. While waiting, it may hand
    /// `sink` no bytes to check the consumer is still there; an error ends the read.
    fn read(
        &mut self,
        offset: u64,
        max: usize,
        sink: &mut dyn FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<usize>;
}
