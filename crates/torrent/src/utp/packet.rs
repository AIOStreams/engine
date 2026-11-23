//! BEP 29 packets: a 20-byte header, an optional selective-ack extension, then data.

pub(crate) const HEADER: usize = 20;
const VERSION: u8 = 1;
const SACK: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Data = 0,
    Fin = 1,
    State = 2,
    Reset = 3,
    Syn = 4,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Header {
    pub kind: Kind,
    pub conn_id: u16,
    pub timestamp: u32,
    pub timestamp_diff: u32,
    pub window: u32,
    pub seq: u16,
    pub ack: u16,
    /// Packets after `ack + 1` that arrived: bit `i` is `ack + 2 + i`.
    pub sack: Vec<u8>,
}

/// Whether a datagram looks like uTP rather than DHT or tracker traffic.
pub(crate) fn is_utp(data: &[u8]) -> bool {
    data.len() >= HEADER && data[0] & 0x0f == VERSION && data[0] >> 4 <= Kind::Syn as u8
}

impl Header {
    pub fn write(&self, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER + self.sack.len() + 2 + payload.len());
        out.push((self.kind as u8) << 4 | VERSION);
        out.push(if self.sack.is_empty() { 0 } else { SACK });
        out.extend_from_slice(&self.conn_id.to_be_bytes());
        out.extend_from_slice(&self.timestamp.to_be_bytes());
        out.extend_from_slice(&self.timestamp_diff.to_be_bytes());
        out.extend_from_slice(&self.window.to_be_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.extend_from_slice(&self.ack.to_be_bytes());
        if !self.sack.is_empty() {
            out.push(0);
            out.push(self.sack.len() as u8);
            out.extend_from_slice(&self.sack);
        }
        out.extend_from_slice(payload);
        out
    }

    /// The header and where the payload starts.
    pub fn parse(data: &[u8]) -> Option<(Header, usize)> {
        if !is_utp(data) {
            return None;
        }
        let kind = match data[0] >> 4 {
            0 => Kind::Data,
            1 => Kind::Fin,
            2 => Kind::State,
            3 => Kind::Reset,
            _ => Kind::Syn,
        };
        let u16_at = |at: usize| u16::from_be_bytes([data[at], data[at + 1]]);
        let u32_at = |at: usize| u32::from_be_bytes(data[at..at + 4].try_into().unwrap());
        let mut next = data[1];
        let mut at = HEADER;
        let mut sack = Vec::new();
        while next != 0 {
            let (&following, rest) = data.get(at..)?.split_first()?;
            let len = *rest.first()? as usize;
            let body = data.get(at + 2..at + 2 + len)?;
            if next == SACK {
                sack = body.to_vec();
            }
            next = following;
            at += 2 + len;
        }
        let header = Header {
            kind,
            conn_id: u16_at(2),
            timestamp: u32_at(4),
            timestamp_diff: u32_at(8),
            window: u32_at(12),
            seq: u16_at(16),
            ack: u16_at(18),
            sack,
        };
        Some((header, at))
    }
}

/// Sequence numbers wrap: whether `a` comes before `b`.
pub(crate) fn before(a: u16, b: u16) -> bool {
    (b.wrapping_sub(a) as i16) > 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_and_reads_a_packet_with_selective_acks() {
        let h = Header {
            kind: Kind::State,
            conn_id: 7,
            timestamp: 1,
            timestamp_diff: 2,
            window: 3,
            seq: 65535,
            ack: 4,
            sack: vec![0b101, 0, 0, 0],
        };
        let packet = h.write(b"hi");
        let (back, at) = Header::parse(&packet).unwrap();
        assert_eq!(back, h);
        assert_eq!(&packet[at..], b"hi");
        assert!(before(65535, 2) && !before(2, 65535));
        assert!(!is_utp(b"d1:ad2:id20:"));
    }
}
