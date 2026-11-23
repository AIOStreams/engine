//! BEP 9: the info dictionary in 16 KiB pieces.

use crate::Error;
use crate::bencode;

pub(crate) const PIECE_SIZE: usize = 16384;
pub(crate) const MAX_SIZE: u32 = 64 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MetadataMessage {
    Request(u32),
    Data {
        piece: u32,
        total_size: u32,
        data: Vec<u8>,
    },
    Reject(u32),
}

impl MetadataMessage {
    pub fn parse(payload: &[u8]) -> Result<MetadataMessage, Error> {
        let (value, used) = bencode::decode_prefix(payload)?;
        let d = value
            .as_dict()
            .ok_or(Error::Protocol("metadata message is not a dictionary"))?;
        let piece = d.int("piece").filter(|p| (0..=u32::MAX as i64).contains(p));
        let piece = piece.ok_or(Error::Protocol("metadata message without a piece"))? as u32;
        match d.int("msg_type") {
            Some(0) => Ok(MetadataMessage::Request(piece)),
            Some(1) => {
                let size = d
                    .int("total_size")
                    .filter(|s| *s > 0 && *s <= MAX_SIZE as i64);
                let total_size = size.ok_or(Error::Protocol("bad metadata size"))? as u32;
                Ok(MetadataMessage::Data {
                    piece,
                    total_size,
                    data: payload[used..].to_vec(),
                })
            }
            Some(2) => Ok(MetadataMessage::Reject(piece)),
            _ => Err(Error::Protocol("unknown metadata message")),
        }
    }

    pub fn write(&self, out: &mut Vec<u8>) {
        match self {
            MetadataMessage::Request(piece) => bencode::write_dict(out, |d| {
                d.int("msg_type", 0).int("piece", *piece as i64);
            }),
            MetadataMessage::Reject(piece) => bencode::write_dict(out, |d| {
                d.int("msg_type", 2).int("piece", *piece as i64);
            }),
            MetadataMessage::Data {
                piece,
                total_size,
                data,
            } => {
                bencode::write_dict(out, |d| {
                    d.int("msg_type", 1)
                        .int("piece", *piece as i64)
                        .int("total_size", *total_size as i64);
                });
                out.extend_from_slice(data);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        for m in [
            MetadataMessage::Request(3),
            MetadataMessage::Reject(0),
            MetadataMessage::Data {
                piece: 1,
                total_size: 20_000,
                data: b"d1:x0:e and more".to_vec(),
            },
        ] {
            let mut out = Vec::new();
            m.write(&mut out);
            assert_eq!(MetadataMessage::parse(&out).unwrap(), m);
        }
        assert!(MetadataMessage::parse(b"d8:msg_typei1e5:piecei0e10:total_sizei0ee").is_err());
    }
}
