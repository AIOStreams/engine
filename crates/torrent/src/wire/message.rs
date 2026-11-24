use crate::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct BlockRef {
    pub piece: u32,
    pub offset: u32,
    pub length: u32,
}

/// Hashes from one layer of a v2 file's tree: `length` of them from `index` of layer
/// `base` (0 being the blocks), with the uncles proving them up to layer `proof`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HashAsk {
    pub root: [u8; 32],
    pub base: u32,
    pub index: u32,
    pub length: u32,
    pub proof: u32,
}

/// Every message but `piece`, whose payload the framer hands over separately.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Message {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Vec<u8>),
    Request(BlockRef),
    Cancel(BlockRef),
    Port(u16),
    Suggest(u32),
    HaveAll,
    HaveNone,
    Reject(BlockRef),
    AllowedFast(u32),
    Extended(u8, Vec<u8>),
    HashRequest(HashAsk),
    Hashes(HashAsk, Vec<[u8; 32]>),
    HashReject(HashAsk),
    Unknown(u8),
}

pub(crate) const PIECE: u8 = 7;

impl Message {
    pub fn parse(id: u8, body: &[u8]) -> Result<Message, Error> {
        let fixed = |len: usize| {
            if body.len() == len {
                Ok(())
            } else {
                Err(Error::Protocol("bad message length"))
            }
        };
        let u32_at = |at: usize| u32::from_be_bytes(body[at..at + 4].try_into().unwrap());
        let block = || BlockRef {
            piece: u32_at(0),
            offset: u32_at(4),
            length: u32_at(8),
        };
        Ok(match id {
            0 => fixed(0).map(|_| Message::Choke)?,
            1 => fixed(0).map(|_| Message::Unchoke)?,
            2 => fixed(0).map(|_| Message::Interested)?,
            3 => fixed(0).map(|_| Message::NotInterested)?,
            4 => fixed(4).map(|_| Message::Have(u32_at(0)))?,
            5 => Message::Bitfield(body.to_vec()),
            6 => fixed(12).map(|_| Message::Request(block()))?,
            8 => fixed(12).map(|_| Message::Cancel(block()))?,
            9 => fixed(2).map(|_| Message::Port(u16::from_be_bytes([body[0], body[1]])))?,
            0x0D => fixed(4).map(|_| Message::Suggest(u32_at(0)))?,
            0x0E => fixed(0).map(|_| Message::HaveAll)?,
            0x0F => fixed(0).map(|_| Message::HaveNone)?,
            0x10 => fixed(12).map(|_| Message::Reject(block()))?,
            0x11 => fixed(4).map(|_| Message::AllowedFast(u32_at(0)))?,
            20 => match body.split_first() {
                Some((ext, payload)) => Message::Extended(*ext, payload.to_vec()),
                None => return Err(Error::Protocol("empty extended message")),
            },
            21..=23 => {
                let hashes = body
                    .get(48..)
                    .ok_or(Error::Protocol("bad message length"))?;
                if (id == 22 && hashes.len() % 32 != 0) || (id != 22 && !hashes.is_empty()) {
                    return Err(Error::Protocol("bad message length"));
                }
                let ask = HashAsk {
                    root: body[..32].try_into().unwrap(),
                    base: u32_at(32),
                    index: u32_at(36),
                    length: u32_at(40),
                    proof: u32_at(44),
                };
                match id {
                    21 => Message::HashRequest(ask),
                    22 => Message::Hashes(ask, hashes.as_chunks().0.to_vec()),
                    _ => Message::HashReject(ask),
                }
            }
            other => Message::Unknown(other),
        })
    }

    pub fn write(&self, out: &mut Vec<u8>) {
        let simple = |out: &mut Vec<u8>, id: u8| {
            out.extend_from_slice(&1u32.to_be_bytes());
            out.push(id);
        };
        let index = |out: &mut Vec<u8>, id: u8, v: u32| {
            out.extend_from_slice(&5u32.to_be_bytes());
            out.push(id);
            out.extend_from_slice(&v.to_be_bytes());
        };
        match self {
            Message::KeepAlive => out.extend_from_slice(&[0; 4]),
            Message::Choke => simple(out, 0),
            Message::Unchoke => simple(out, 1),
            Message::Interested => simple(out, 2),
            Message::NotInterested => simple(out, 3),
            Message::Have(p) => index(out, 4, *p),
            Message::Bitfield(bits) => {
                out.extend_from_slice(&(bits.len() as u32 + 1).to_be_bytes());
                out.push(5);
                out.extend_from_slice(bits);
            }
            Message::Request(b) => write_block(out, 6, b),
            Message::Cancel(b) => write_block(out, 8, b),
            Message::Port(port) => {
                out.extend_from_slice(&3u32.to_be_bytes());
                out.push(9);
                out.extend_from_slice(&port.to_be_bytes());
            }
            Message::Suggest(p) => index(out, 0x0D, *p),
            Message::HaveAll => simple(out, 0x0E),
            Message::HaveNone => simple(out, 0x0F),
            Message::Reject(b) => write_block(out, 0x10, b),
            Message::AllowedFast(p) => index(out, 0x11, *p),
            Message::Extended(id, payload) => {
                out.extend_from_slice(&(payload.len() as u32 + 2).to_be_bytes());
                out.push(20);
                out.push(*id);
                out.extend_from_slice(payload);
            }
            Message::HashRequest(ask) => write_ask(out, 21, ask, &[]),
            Message::Hashes(ask, hashes) => write_ask(out, 22, ask, hashes),
            Message::HashReject(ask) => write_ask(out, 23, ask, &[]),
            Message::Unknown(_) => {}
        }
    }
}

fn write_ask(out: &mut Vec<u8>, id: u8, ask: &HashAsk, hashes: &[[u8; 32]]) {
    out.extend_from_slice(&(49 + 32 * hashes.len() as u32).to_be_bytes());
    out.push(id);
    out.extend_from_slice(&ask.root);
    for v in [ask.base, ask.index, ask.length, ask.proof] {
        out.extend_from_slice(&v.to_be_bytes());
    }
    out.extend_from_slice(hashes.as_flattened());
}

pub(crate) fn write_piece(out: &mut Vec<u8>, piece: u32, offset: u32, data: &[u8]) {
    out.extend_from_slice(&(data.len() as u32 + 9).to_be_bytes());
    out.push(PIECE);
    out.extend_from_slice(&piece.to_be_bytes());
    out.extend_from_slice(&offset.to_be_bytes());
    out.extend_from_slice(data);
}

fn write_block(out: &mut Vec<u8>, id: u8, b: &BlockRef) {
    out.extend_from_slice(&13u32.to_be_bytes());
    out.push(id);
    out.extend_from_slice(&b.piece.to_be_bytes());
    out.extend_from_slice(&b.offset.to_be_bytes());
    out.extend_from_slice(&b.length.to_be_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_every_message() {
        let b = BlockRef {
            piece: 7,
            offset: 16384,
            length: 16384,
        };
        let ask = HashAsk {
            root: [9; 32],
            base: 5,
            index: 512,
            length: 512,
            proof: 3,
        };
        for m in [
            Message::Choke,
            Message::Unchoke,
            Message::Interested,
            Message::NotInterested,
            Message::Have(42),
            Message::Bitfield(vec![0xff, 0x80]),
            Message::Request(b),
            Message::Cancel(b),
            Message::Port(6881),
            Message::Suggest(3),
            Message::HaveAll,
            Message::HaveNone,
            Message::Reject(b),
            Message::AllowedFast(9),
            Message::Extended(1, b"d1:ai1ee".to_vec()),
            Message::HashRequest(ask),
            Message::Hashes(ask, vec![[3; 32], [4; 32]]),
            Message::HashReject(ask),
        ] {
            let mut out = Vec::new();
            m.write(&mut out);
            let len = u32::from_be_bytes(out[..4].try_into().unwrap()) as usize;
            assert_eq!(len + 4, out.len());
            assert_eq!(Message::parse(out[4], &out[5..]).unwrap(), m);
        }
    }

    #[test]
    fn rejects_wrong_lengths() {
        assert!(Message::parse(4, &[0, 0, 1]).is_err());
        assert!(Message::parse(6, &[0; 13]).is_err());
        assert!(Message::parse(0, &[1]).is_err());
        assert!(Message::parse(20, &[]).is_err());
        assert_eq!(Message::parse(99, &[1, 2]).unwrap(), Message::Unknown(99));
    }
}
