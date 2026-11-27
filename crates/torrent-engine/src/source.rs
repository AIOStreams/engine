use crate::stream::{Reader, Stream};
use std::io;
use std::time::Duration;
use stream::{FileInfo, Source, Stats};
use torrent::StreamFile;

impl Source for Stream {
    fn info(&self, timeout: Duration) -> io::Result<FileInfo> {
        match self.file(timeout).map_err(io::Error::other)? {
            StreamFile::Ready { name, length, .. } => Ok(FileInfo { name, length }),
            StreamFile::Pending => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the torrent's metadata hasn't arrived",
            )),
            StreamFile::Failed(why) => Err(io::Error::other(why.to_string())),
        }
    }

    fn open(&self) -> io::Result<Box<dyn stream::Reader>> {
        Ok(Box::new(self.reader().map_err(io::Error::other)?))
    }

    fn open_background(&self) -> io::Result<Box<dyn stream::Reader>> {
        Ok(Box::new(self.background_reader().map_err(io::Error::other)?))
    }

    fn stats(&self) -> Option<Stats> {
        Stream::stats(self).ok().flatten()
    }
}

impl stream::Reader for Reader {
    fn read(
        &mut self,
        offset: u64,
        max: usize,
        sink: &mut dyn FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<usize> {
        let mut sent = 0;
        for chunk in Reader::read(self, offset, max)? {
            sink(&chunk)?;
            sent += chunk.len();
        }
        Ok(sent)
    }
}
