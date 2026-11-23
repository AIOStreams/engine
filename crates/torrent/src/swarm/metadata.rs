use crate::Time;
use crate::id::ConnId;
use crate::wire::metadata::{MAX_SIZE, PIECE_SIZE};
use std::time::Duration;

/// Pieces of the info dictionary asked per peer at once.
pub(crate) const PIPELINE: usize = 8;
const RETRY: Duration = Duration::from_millis(400);

/// The info dictionary being fetched from peers, each piece asked of up to two.
#[derive(Default)]
pub(crate) struct MetadataFetch {
    size: u32,
    parts: Vec<Option<Vec<u8>>>,
    asked: Vec<Vec<(ConnId, Time)>>,
    got: usize,
}

impl MetadataFetch {
    /// A peer says the dictionary is `size` bytes. Returns whether that is the size being fetched.
    pub fn offered(&mut self, size: u32) -> bool {
        if size == 0 || size > MAX_SIZE {
            return false;
        }
        if self.size == 0 {
            self.size = size;
            let n = (size as usize).div_ceil(PIECE_SIZE);
            self.parts = vec![None; n];
            self.asked = vec![Vec::new(); n];
            self.got = 0;
        }
        self.size == size
    }

    /// Pieces to ask `conn` for now, given how many it already has in flight.
    pub fn next_for(&mut self, conn: ConnId, in_flight: usize, now: Time) -> Vec<u32> {
        let mut out = Vec::new();
        let room = PIPELINE.saturating_sub(in_flight);
        for pass in 0..2 {
            for k in 0..self.parts.len() {
                if out.len() >= room {
                    return out;
                }
                if self.parts[k].is_some() || self.asked[k].iter().any(|(c, _)| *c == conn) {
                    continue;
                }
                let asks = &self.asked[k];
                let eligible = match pass {
                    0 => asks.is_empty(),
                    _ => asks.len() < 2 || asks.iter().all(|(_, at)| now.since(*at) >= RETRY),
                };
                if eligible && !out.contains(&(k as u32)) {
                    self.asked[k].push((conn, now));
                    out.push(k as u32);
                }
            }
        }
        out
    }

    /// Stores a piece. Returns the whole dictionary once every piece is in.
    pub fn received(
        &mut self,
        conn: ConnId,
        piece: u32,
        total: u32,
        data: &[u8],
    ) -> Option<Vec<u8>> {
        let k = piece as usize;
        if total != self.size || k >= self.parts.len() || self.parts[k].is_some() {
            return None;
        }
        let expected = (self.size as usize - k * PIECE_SIZE).min(PIECE_SIZE);
        if data.len() != expected {
            return None;
        }
        self.asked[k].retain(|(c, _)| *c != conn);
        self.parts[k] = Some(data.to_vec());
        self.got += 1;
        if self.got < self.parts.len() {
            return None;
        }
        Some(self.parts.iter().flatten().flatten().copied().collect())
    }

    pub fn rejected(&mut self, conn: ConnId, piece: u32) {
        if let Some(asks) = self.asked.get_mut(piece as usize) {
            asks.retain(|(c, _)| *c != conn);
        }
    }

    pub fn forget(&mut self, conn: ConnId) {
        for asks in &mut self.asked {
            asks.retain(|(c, _)| *c != conn);
        }
    }

    /// The assembled dictionary didn't match the info hash; start again.
    pub fn reset(&mut self) {
        *self = MetadataFetch::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spreads_then_races_then_assembles() {
        let mut m = MetadataFetch::default();
        assert!(m.offered(40_000));
        assert!(!m.offered(39_999));
        let t = Time::ZERO;
        assert_eq!(m.next_for(ConnId(1), 0, t), vec![0, 1, 2]);
        assert_eq!(m.next_for(ConnId(2), 0, t), vec![0, 1, 2]);
        assert!(m.next_for(ConnId(3), 0, t).is_empty());
        assert_eq!(m.next_for(ConnId(3), 0, t + RETRY), vec![0, 1, 2]);
        assert_eq!(m.received(ConnId(1), 0, 40_000, &[1; PIECE_SIZE]), None);
        assert_eq!(m.received(ConnId(1), 2, 40_000, &[3; 100]), None);
        assert_eq!(m.received(ConnId(1), 1, 40_000, &[2; PIECE_SIZE]), None);
        let whole = m
            .received(ConnId(2), 2, 40_000, &[3; 40_000 - 2 * PIECE_SIZE])
            .unwrap();
        assert_eq!(whole.len(), 40_000);
        assert_eq!(whole[PIECE_SIZE], 2);
    }
}
