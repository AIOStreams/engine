use crate::Error;
use crate::engine::Shared;
use crate::reactor::Command;
use crate::stats;
use std::io;
use std::sync::Arc;
use std::sync::mpsc::{RecvTimeoutError, sync_channel};
use std::time::Duration;
use stream::Stats;
use torrent::{Chunk, Read, ReaderId, StreamFile, StreamId, StreamStatus};

const READ_TIMEOUT: Duration = Duration::from_secs(120);

/// One file being streamed. Dropping it closes the stream.
pub struct Stream {
    shared: Arc<Shared>,
    id: StreamId,
}

impl Stream {
    pub(crate) fn new(shared: Arc<Shared>, id: StreamId) -> Stream {
        Stream { shared, id }
    }

    pub fn id(&self) -> StreamId {
        self.id
    }

    /// Waits up to `timeout` for the torrent's metadata to say which file this is.
    pub fn file(&self, timeout: Duration) -> Result<StreamFile, Error> {
        let (tx, rx) = sync_channel(1);
        if !self.shared.send(Command::File {
            stream: self.id,
            reply: tx,
        }) {
            return Err(Error::Stopped);
        }
        match rx.recv_timeout(timeout) {
            Ok(Some(file)) => Ok(file),
            Ok(None) => Err(Error::Torrent(torrent::Error::UnknownStream)),
            Err(RecvTimeoutError::Timeout) => Ok(StreamFile::Pending),
            Err(RecvTimeoutError::Disconnected) => Err(Error::Stopped),
        }
    }

    pub fn choose(&self, index: usize) -> Result<(), Error> {
        let stream = self.id;
        self.shared
            .call(move |session, now| session.choose(stream, index, now))??;
        Ok(())
    }

    /// A consumer of the stream, such as one HTTP request.
    pub fn reader(&self) -> Result<Reader, Error> {
        let stream = self.id;
        self.open_reader(self.shared.call(move |session, now| session.reader(stream, now))??)
    }

    pub fn background_reader(&self) -> Result<Reader, Error> {
        let stream = self.id;
        self.open_reader(self.shared.call(move |session, now| session.background_reader(stream, now))??)
    }

    fn open_reader(&self, id: ReaderId) -> Result<Reader, Error> {
        Ok(Reader {
            shared: self.shared.clone(),
            id,
            timeout: READ_TIMEOUT,
        })
    }

    pub fn status(&self) -> Result<Option<StreamStatus>, Error> {
        let stream = self.id;
        self.shared
            .call(move |session, now| session.status(stream, now))
    }

    pub fn stats(&self) -> Result<Option<Stats>, Error> {
        Ok(self.status()?.as_ref().map(stats::from_status))
    }

    /// Where it is being read, and how many bytes from there are held in order.
    pub fn buffered(&self) -> Result<Option<(u64, u64)>, Error> {
        let stream = self.id;
        self.shared.call(move |session, _| session.buffered(stream))
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.shared.send(Command::Close(self.id));
    }
}

/// Reads a stream's file, blocking until the bytes are there. Its reads steer
/// what the engine fetches next. Dropping it lets the engine forget it.
pub struct Reader {
    shared: Arc<Shared>,
    id: ReaderId,
    timeout: Duration,
}

impl Reader {
    pub fn set_timeout(&mut self, timeout: Duration) {
        self.timeout = timeout;
    }

    /// Up to `max` bytes from `offset`; empty at the end of the file.
    pub fn read(&mut self, offset: u64, max: usize) -> io::Result<Vec<Chunk>> {
        let (tx, rx) = sync_channel(1);
        if !self.shared.send(Command::Read {
            reader: self.id,
            offset,
            max,
            reply: tx,
        }) {
            return Err(io::Error::other(Error::Stopped));
        }
        match rx.recv_timeout(self.timeout) {
            Ok(Read::Data(chunks)) => Ok(chunks),
            Ok(Read::End) => Ok(Vec::new()),
            Ok(Read::Failed(why)) => Err(io::Error::other(why.to_string())),
            Ok(Read::Pending) => Err(io::Error::other("read left pending")),
            Err(RecvTimeoutError::Timeout) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "no data from the swarm in time",
            )),
            Err(RecvTimeoutError::Disconnected) => Err(io::Error::other(Error::Stopped)),
        }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.shared.send(Command::DropReader(self.id));
    }
}
