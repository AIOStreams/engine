use super::BLOCK;
use super::handshake::{self, Handshake};
use super::message::{BlockRef, Message, PIECE};
use crate::Error;

const MAX_MESSAGE: usize = 2 << 20;
const MIN_SPACE: usize = 8192;
const INITIAL: usize = 32 * 1024;

pub(crate) enum Frame {
    Handshake(Handshake),
    Message(Message),
    /// A `piece` header. Its payload is pending until taken or read into place.
    Block(BlockRef),
}

/// Cuts a peer's byte stream into frames. Block payloads skip the buffer: the
/// caller reads them straight to where they belong.
pub(crate) struct Framer {
    buf: Vec<u8>,
    start: usize,
    end: usize,
    need: usize,
    handshaken: bool,
    payload: Option<(BlockRef, u32)>,
}

impl Framer {
    pub fn new() -> Framer {
        Framer {
            buf: vec![0; INITIAL],
            start: 0,
            end: 0,
            need: 0,
            handshaken: false,
            payload: None,
        }
    }

    /// Where the next read lands while no payload is pending.
    pub fn space(&mut self) -> &mut [u8] {
        if self.start == self.end {
            self.start = 0;
            self.end = 0;
        }
        let want = MIN_SPACE.max(self.need.saturating_sub(self.end - self.start));
        if self.buf.len() - self.end < want {
            self.buf.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
            if self.buf.len() - self.end < want {
                let size = (self.end + want).max(self.buf.len() * 2);
                self.buf.resize(size, 0);
            }
        }
        &mut self.buf[self.end..]
    }

    pub fn filled(&mut self, n: usize) {
        self.end += n;
    }

    /// The pending block and how much of its payload has arrived.
    pub fn payload(&self) -> Option<(BlockRef, u32)> {
        self.payload
    }

    /// Moves buffered payload of the pending block into `dst` (the rest of the
    /// block), or drops it. Returns the block once all of it has arrived.
    pub fn take_buffered(&mut self, dst: Option<&mut [u8]>) -> Option<BlockRef> {
        let (block, done) = self.payload.as_mut()?;
        let n = ((block.length - *done) as usize).min(self.end - self.start);
        if let Some(dst) = dst {
            dst[..n].copy_from_slice(&self.buf[self.start..self.start + n]);
        }
        self.start += n;
        *done += n as u32;
        self.finish_payload()
    }

    /// Records payload read straight into place. Returns the block once complete.
    pub fn payload_filled(&mut self, n: usize) -> Option<BlockRef> {
        let (_, done) = self.payload.as_mut()?;
        *done += n as u32;
        self.finish_payload()
    }

    fn finish_payload(&mut self) -> Option<BlockRef> {
        match self.payload {
            Some((block, done)) if done >= block.length => {
                self.payload = None;
                Some(block)
            }
            _ => None,
        }
    }

    /// The next whole frame in the buffer. Must not be called while a payload is pending.
    pub fn next(&mut self) -> Result<Option<Frame>, Error> {
        debug_assert!(self.payload.is_none());
        let avail = &self.buf[self.start..self.end];
        if !self.handshaken {
            if avail.len() < handshake::LEN {
                self.need = handshake::LEN;
                return Ok(None);
            }
            let h = Handshake::parse(avail)?;
            self.start += handshake::LEN;
            self.handshaken = true;
            return Ok(Some(Frame::Handshake(h)));
        }
        if avail.len() < 4 {
            return Ok(None);
        }
        let len = u32::from_be_bytes(avail[..4].try_into().unwrap()) as usize;
        if len == 0 {
            self.start += 4;
            return Ok(Some(Frame::Message(Message::KeepAlive)));
        }
        if avail.len() < 5 {
            return Ok(None);
        }
        let id = avail[4];
        if id == PIECE {
            if !(9..=9 + 2 * BLOCK as usize).contains(&len) {
                return Err(Error::Protocol("bad piece message length"));
            }
            if avail.len() < 13 {
                return Ok(None);
            }
            let piece = u32::from_be_bytes(avail[5..9].try_into().unwrap());
            let offset = u32::from_be_bytes(avail[9..13].try_into().unwrap());
            let block = BlockRef {
                piece,
                offset,
                length: len as u32 - 9,
            };
            self.start += 13;
            self.payload = Some((block, 0));
            return Ok(Some(Frame::Block(block)));
        }
        if len > MAX_MESSAGE {
            return Err(Error::Protocol("message too long"));
        }
        if avail.len() < 4 + len {
            self.need = 4 + len;
            return Ok(None);
        }
        let message = Message::parse(id, &avail[5..4 + len])?;
        self.start += 4 + len;
        self.need = 0;
        Ok(Some(Frame::Message(message)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::InfoHash;

    fn feed(f: &mut Framer, mut data: &[u8], chunk: usize) -> Vec<String> {
        let mut seen = Vec::new();
        let mut block_bytes = Vec::new();
        loop {
            if let Some((block, done)) = f.payload() {
                if data.is_empty() {
                    break;
                }
                let n = ((block.length - done) as usize).min(data.len()).min(chunk);
                block_bytes.extend_from_slice(&data[..n]);
                data = &data[n..];
                if let Some(b) = f.payload_filled(n) {
                    seen.push(format!("block {} {:?}", b.piece, block_bytes));
                    block_bytes.clear();
                }
                continue;
            }
            match f.next().unwrap() {
                Some(Frame::Handshake(h)) => seen.push(format!("handshake {}", h.info_hash)),
                Some(Frame::Message(m)) => seen.push(format!("{m:?}")),
                Some(Frame::Block(_)) => {
                    let mut dst = vec![0u8; 3];
                    if let Some(b) = f.take_buffered(Some(&mut dst)) {
                        seen.push(format!("block {} {:?}", b.piece, &dst[..b.length as usize]));
                    } else {
                        let (_, done) = f.payload().unwrap();
                        block_bytes = dst[..done as usize].to_vec();
                    }
                }
                None => {
                    if data.is_empty() {
                        break;
                    }
                    let space = f.space();
                    let n = space.len().min(data.len()).min(chunk);
                    space[..n].copy_from_slice(&data[..n]);
                    f.filled(n);
                    data = &data[n..];
                }
            }
        }
        seen
    }

    #[test]
    fn frames_any_split_the_same() {
        let mut stream = Vec::new();
        Handshake {
            reserved: Handshake::OURS,
            info_hash: InfoHash::new([7; 20]),
            peer_id: [1; 20],
        }
        .write(&mut stream);
        Message::Unchoke.write(&mut stream);
        Message::KeepAlive.write(&mut stream);
        stream.extend_from_slice(&[0, 0, 0, 12, 7, 0, 0, 0, 5, 0, 0, 0, 0, 9, 8, 7]);
        Message::Have(3).write(&mut stream);
        Message::Bitfield(vec![1; 40_000]).write(&mut stream);
        let whole = feed(&mut Framer::new(), &stream, usize::MAX);
        assert_eq!(whole.len(), 6);
        assert_eq!(whole[3], "block 5 [9, 8, 7]");
        for chunk in [1, 2, 5, 13, 100] {
            assert_eq!(
                feed(&mut Framer::new(), &stream, chunk),
                whole,
                "chunk {chunk}"
            );
        }
    }

    #[test]
    fn rejects_bad_frames() {
        let mut f = Framer::new();
        let space = f.space();
        space[..68].copy_from_slice(&[b'x'; 68]);
        f.filled(68);
        assert!(f.next().is_err());
    }
}
