use crate::{Error, InfoHash};

const PROTOCOL: &[u8; 20] = b"\x13BitTorrent protocol";
pub(crate) const LEN: usize = 68;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Handshake {
    pub reserved: [u8; 8],
    pub info_hash: InfoHash,
    pub peer_id: [u8; 20],
}

impl Handshake {
    /// Extension protocol, Fast extension and DHT.
    pub const OURS: [u8; 8] = [0, 0, 0, 0, 0, 0x10, 0, 0x05];

    pub fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(PROTOCOL);
        out.extend_from_slice(&self.reserved);
        out.extend_from_slice(self.info_hash.as_bytes());
        out.extend_from_slice(&self.peer_id);
    }

    pub fn parse(b: &[u8]) -> Result<Handshake, Error> {
        if b.len() < LEN || &b[..20] != PROTOCOL {
            return Err(Error::Protocol("not a BitTorrent handshake"));
        }
        Ok(Handshake {
            reserved: b[20..28].try_into().unwrap(),
            info_hash: InfoHash::new(b[28..48].try_into().unwrap()),
            peer_id: b[48..68].try_into().unwrap(),
        })
    }

    pub fn extensions(&self) -> bool {
        self.reserved[5] & 0x10 != 0
    }

    pub fn fast(&self) -> bool {
        self.reserved[7] & 0x04 != 0
    }
}
