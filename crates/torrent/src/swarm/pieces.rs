use crate::id::ConnId;
use crate::wire::BLOCK;
use crate::{Bitfield, Metainfo, Time};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Block {
    /// Who it has been asked from; a second asker means it is being raced.
    pub asked: [Option<ConnId>; 2],
    pub at: Time,
    /// The peer whose payload is being read into it.
    pub writer: Option<ConnId>,
    /// Who delivered it.
    pub from: Option<ConnId>,
}

impl Block {
    fn is_free(&self) -> bool {
        self.asked == [None, None] && self.writer.is_none() && self.from.is_none()
    }

    pub fn received(&self) -> bool {
        self.from.is_some()
    }

    pub fn askers(&self) -> usize {
        self.asked.iter().flatten().count()
    }
}

/// A piece being downloaded.
pub(crate) struct Partial {
    pub buf: Arc<Vec<u8>>,
    pub blocks: Vec<Block>,
    pub free: u32,
    pub received: u32,
    /// Asking-order position before which no block is free.
    cursor: u32,
    /// The file's last piece is asked for from its end, where an index sits.
    pub reverse: bool,
    pub hashing: bool,
    pub owner: Option<ConnId>,
}

impl Partial {
    fn block_at(&self, position: u32) -> u32 {
        if self.reverse {
            self.blocks.len() as u32 - 1 - position
        } else {
            position
        }
    }

    fn position_of(&self, block: u32) -> u32 {
        self.block_at(block)
    }
}

pub(crate) enum Write {
    Keep,
    /// Keep it, taking the block over from a writer that has gone quiet.
    TakeOver(ConnId),
    Drop,
}

pub(crate) enum Delivery {
    /// The block was not ours to fill.
    Unwanted,
    /// Stored; `cancel` lists other peers that were asked for it.
    Stored { cancel: Vec<ConnId>, complete: bool },
}

/// Which pieces we have and the block state of the ones in progress.
pub(crate) struct Pieces {
    pub meta: Arc<Metainfo>,
    pub have: Bitfield,
    partial: HashMap<u32, Partial>,
    /// How many connected peers have each piece, peers with every piece aside.
    pub availability: Vec<u16>,
    pub seeds: u32,
    pool: Vec<Vec<u8>>,
}

/// Spare piece buffers kept, so steady streaming reuses memory instead of mapping new.
const POOL: usize = 4;
const POOL_BYTES: u64 = 16 << 20;

impl Pieces {
    pub fn new(meta: Arc<Metainfo>) -> Pieces {
        let n = meta.piece_count();
        Pieces {
            have: Bitfield::new(n),
            partial: HashMap::new(),
            availability: vec![0; n as usize],
            seeds: 0,
            pool: Vec::new(),
            meta,
        }
    }

    pub fn count(&self) -> u32 {
        self.meta.piece_count()
    }

    pub fn blocks_in(&self, piece: u32) -> u32 {
        self.meta.piece_size(piece).div_ceil(BLOCK)
    }

    pub fn block_len(&self, piece: u32, block: u32) -> u32 {
        (self.meta.piece_size(piece) - block * BLOCK).min(BLOCK)
    }

    pub fn partial(&self, piece: u32) -> Option<&Partial> {
        self.partial.get(&piece)
    }

    pub fn partial_mut(&mut self, piece: u32) -> Option<&mut Partial> {
        self.partial.get_mut(&piece)
    }

    pub fn partials(&self) -> impl Iterator<Item = (u32, &Partial)> {
        self.partial.iter().map(|(p, v)| (*p, v))
    }

    /// Neither held nor waiting for its hash.
    pub fn needs(&self, piece: u32) -> bool {
        !self.have.get(piece) && !self.partial.get(&piece).is_some_and(|p| p.hashing)
    }

    /// Blocks no one has been asked for yet.
    pub fn free_blocks(&self, piece: u32) -> u32 {
        match self.partial.get(&piece) {
            Some(p) if p.hashing => 0,
            Some(p) => p.free,
            None if self.have.get(piece) => 0,
            None => self.blocks_in(piece),
        }
    }

    /// Asks `conn` for the next free block, creating the piece's buffer if needed.
    pub fn ask(&mut self, piece: u32, conn: ConnId, reverse: bool, now: Time) -> Option<u32> {
        if !self.needs(piece) {
            return None;
        }
        if !self.partial.contains_key(&piece) {
            let size = self.meta.piece_size(piece);
            let n = size.div_ceil(BLOCK);
            let buf = Arc::new(self.buffer(size as usize));
            self.partial.insert(
                piece,
                Partial {
                    buf,
                    blocks: vec![Block::default(); n as usize],
                    free: n,
                    received: 0,
                    cursor: 0,
                    reverse,
                    hashing: false,
                    owner: None,
                },
            );
        }
        let p = self.partial.get_mut(&piece).unwrap();
        if p.free == 0 {
            return None;
        }
        let n = p.blocks.len() as u32;
        while p.cursor < n && !p.blocks[p.block_at(p.cursor) as usize].is_free() {
            p.cursor += 1;
        }
        if p.cursor == n {
            return None;
        }
        let block = p.block_at(p.cursor);
        let b = &mut p.blocks[block as usize];
        b.asked = [Some(conn), None];
        b.at = now;
        p.free -= 1;
        p.cursor += 1;
        Some(block)
    }

    /// Asks another peer for a block that is late.
    pub fn race(&mut self, piece: u32, block: u32, conn: ConnId) -> bool {
        let Some(b) = self
            .partial
            .get_mut(&piece)
            .and_then(|p| p.blocks.get_mut(block as usize))
        else {
            return false;
        };
        if b.received() || b.asked.contains(&Some(conn)) || b.writer == Some(conn) {
            return false;
        }
        match b.asked {
            [None, _] if b.writer.is_some() => b.asked[0] = Some(conn),
            [Some(_), None] => b.asked[1] = Some(conn),
            _ => return false,
        }
        true
    }

    /// `conn` is no longer asked for the block. A payload it is already sending still lands.
    pub fn release(&mut self, piece: u32, block: u32, conn: ConnId) {
        self.update(piece, block, |b| {
            if b.asked[1] == Some(conn) {
                b.asked[1] = None;
            } else if b.asked[0] == Some(conn) {
                b.asked = [b.asked[1], None];
            }
        });
    }

    /// `conn` went away partway through the block's payload.
    pub fn abort_write(&mut self, piece: u32, block: u32, conn: ConnId) {
        self.update(piece, block, |b| {
            if b.writer == Some(conn) {
                b.writer = None;
            }
        });
    }

    fn update(&mut self, piece: u32, block: u32, f: impl FnOnce(&mut Block)) {
        let Some(p) = self.partial.get_mut(&piece) else {
            return;
        };
        let Some(b) = p.blocks.get_mut(block as usize) else {
            return;
        };
        let was_free = b.is_free();
        f(b);
        if !was_free && b.is_free() {
            p.free += 1;
            let position = p.position_of(block);
            p.cursor = p.cursor.min(position);
        }
    }

    /// A payload for the block is starting. A peer that was asked for it may take
    /// over from a writer whose payload began `stale` or longer ago.
    #[allow(clippy::too_many_arguments)]
    pub fn start_write(
        &mut self,
        piece: u32,
        block: u32,
        offset: u32,
        len: u32,
        conn: ConnId,
        now: Time,
        stale: Duration,
    ) -> Write {
        if offset != block * BLOCK || len != self.block_len(piece, block) {
            return Write::Drop;
        }
        let Some(p) = self.partial.get_mut(&piece) else {
            return Write::Drop;
        };
        if p.hashing {
            return Write::Drop;
        }
        let Some(b) = p.blocks.get_mut(block as usize) else {
            return Write::Drop;
        };
        if b.received() {
            return Write::Drop;
        }
        let write = match b.writer {
            Some(writer) if b.asked.contains(&Some(conn)) && now.since(b.at) >= stale => {
                Write::TakeOver(writer)
            }
            Some(_) => return Write::Drop,
            None => Write::Keep,
        };
        if b.is_free() {
            p.free -= 1;
        }
        b.writer = Some(conn);
        b.at = now;
        write
    }

    /// Where the block's bytes go while it is being written.
    pub fn region(&mut self, piece: u32, block: u32) -> Option<&mut [u8]> {
        let p = self.partial.get_mut(&piece)?;
        let start = (block * BLOCK) as usize;
        let end = (start + BLOCK as usize).min(p.buf.len());
        Some(&mut Arc::get_mut(&mut p.buf)?[start..end])
    }

    pub fn finish_write(&mut self, piece: u32, block: u32, conn: ConnId) -> Delivery {
        let Some(p) = self.partial.get_mut(&piece) else {
            return Delivery::Unwanted;
        };
        let Some(b) = p.blocks.get_mut(block as usize) else {
            return Delivery::Unwanted;
        };
        if b.writer != Some(conn) {
            return Delivery::Unwanted;
        }
        b.writer = None;
        b.from = Some(conn);
        let cancel = b
            .asked
            .iter()
            .flatten()
            .filter(|c| **c != conn)
            .copied()
            .collect();
        b.asked = [None, None];
        p.received += 1;
        let complete = p.received == p.blocks.len() as u32;
        if complete {
            p.hashing = true;
        }
        Delivery::Stored { cancel, complete }
    }

    /// The hash matched: the buffer leaves for the store.
    pub fn verified(&mut self, piece: u32) -> Option<(Arc<Vec<u8>>, Vec<ConnId>)> {
        let p = self.partial.remove(&piece)?;
        self.have.set(piece);
        let from = senders(&p);
        Some((p.buf, from))
    }

    /// The hash failed: the piece starts over. Returns who sent what.
    pub fn failed(&mut self, piece: u32) -> Vec<ConnId> {
        let Some(p) = self.partial.get_mut(&piece) else {
            return Vec::new();
        };
        let blamed = senders(p);
        if Arc::get_mut(&mut p.buf).is_none() {
            p.buf = Arc::new(vec![0; p.buf.len()]);
        }
        p.blocks.fill(Block::default());
        p.free = p.blocks.len() as u32;
        p.received = 0;
        p.cursor = 0;
        p.hashing = false;
        p.owner = None;
        blamed
    }

    /// Forgets a held piece, as when the store evicts it.
    pub fn evicted(&mut self, piece: u32) {
        self.have.clear(piece);
    }

    /// Drops a piece in progress that nothing wants any more.
    pub fn abandon(&mut self, piece: u32) -> bool {
        match self.partial.get(&piece) {
            Some(p)
                if !p.hashing
                    && p.blocks
                        .iter()
                        .all(|b| b.asked == [None, None] && b.writer.is_none()) =>
            {
                let p = self.partial.remove(&piece).unwrap();
                self.recycle(p.buf);
                true
            }
            _ => false,
        }
    }

    fn buffer(&mut self, len: usize) -> Vec<u8> {
        match self.pool.iter().position(|b| b.len() == len) {
            Some(i) => self.pool.swap_remove(i),
            None => vec![0; len],
        }
    }

    /// Keeps a buffer no one else holds for the next piece.
    pub fn recycle(&mut self, buf: Arc<Vec<u8>>) {
        if self.pool.len() < POOL
            && self.pool_bytes() + buf.len() as u64 <= POOL_BYTES
            && let Ok(buf) = Arc::try_unwrap(buf)
        {
            self.pool.push(buf);
        }
    }

    pub fn partial_bytes(&self) -> u64 {
        self.partial.values().map(|p| p.buf.len() as u64).sum()
    }

    pub fn pool_bytes(&self) -> u64 {
        self.pool.iter().map(|b| b.len() as u64).sum()
    }

    pub fn add_availability(&mut self, piece: u32) {
        if let Some(a) = self.availability.get_mut(piece as usize) {
            *a = a.saturating_add(1);
        }
    }

    pub fn remove_availability(&mut self, piece: u32) {
        if let Some(a) = self.availability.get_mut(piece as usize) {
            *a = a.saturating_sub(1);
        }
    }
}

fn senders(p: &Partial) -> Vec<ConnId> {
    let mut out: Vec<ConnId> = p.blocks.iter().filter_map(|b| b.from).collect();
    out.sort();
    out.dedup();
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::tests::torrent;

    fn pieces() -> Pieces {
        let meta = Metainfo::from_torrent(&torrent(&[("a.mkv", 3 * 65536 + 100)], 65536)).unwrap();
        Pieces::new(Arc::new(meta))
    }

    const A: ConnId = ConnId(1);
    const B: ConnId = ConnId(2);

    #[test]
    fn asks_in_order_and_reverse() {
        let mut p = pieces();
        assert_eq!(p.blocks_in(3), 1);
        assert_eq!(p.block_len(3, 0), 100);
        let t = Time::ZERO;
        assert_eq!(
            (p.ask(0, A, false, t), p.ask(0, A, false, t)),
            (Some(0), Some(1))
        );
        assert_eq!(p.ask(1, A, true, t), Some(3));
        assert_eq!(p.ask(1, B, true, t), Some(2));
        p.release(0, 0, A);
        assert_eq!(p.free_blocks(0), 3);
        assert_eq!(p.ask(0, B, false, t), Some(0));
    }

    const STALE: Duration = Duration::from_secs(2);

    #[test]
    fn races_takes_over_and_cancels() {
        let mut p = pieces();
        let t = Time::ZERO;
        for _ in 0..4 {
            p.ask(0, A, false, t);
        }
        assert!(p.race(0, 2, B));
        assert!(!p.race(0, 2, B));
        let write =
            |p: &mut Pieces, conn, now| p.start_write(0, 2, 2 * BLOCK, BLOCK, conn, now, STALE);
        assert!(matches!(write(&mut p, B, t), Write::Keep));
        assert!(matches!(write(&mut p, A, t), Write::Drop));
        assert!(matches!(write(&mut p, A, t + STALE), Write::TakeOver(B)));
        match p.finish_write(0, 2, A) {
            Delivery::Stored { cancel, complete } => {
                assert_eq!(cancel, vec![B]);
                assert!(!complete);
            }
            Delivery::Unwanted => panic!("should keep it"),
        }
        assert!(matches!(p.finish_write(0, 2, B), Delivery::Unwanted));
        assert!(matches!(write(&mut p, B, t + STALE), Write::Drop));
    }

    #[test]
    fn completes_fails_and_verifies() {
        let mut p = pieces();
        let t = Time::ZERO;
        for b in 0..4 {
            assert_eq!(p.ask(0, A, false, t), Some(b));
            assert!(matches!(
                p.start_write(0, b, b * BLOCK, BLOCK, A, t, STALE),
                Write::Keep
            ));
            p.region(0, b).unwrap().fill(b as u8);
            let done = matches!(
                p.finish_write(0, b, A),
                Delivery::Stored { complete: true, .. }
            );
            assert_eq!(done, b == 3);
        }
        assert!(!p.needs(0));
        assert_eq!(p.failed(0), vec![A]);
        assert_eq!(p.free_blocks(0), 4);
        assert!(p.needs(0));
        for b in 0..4 {
            p.ask(0, B, false, t);
            p.start_write(0, b, b * BLOCK, BLOCK, B, t, STALE);
            p.finish_write(0, b, B);
        }
        let (buf, from) = p.verified(0).unwrap();
        assert_eq!((buf.len(), from), (65536, vec![B]));
        assert!(p.have.get(0));
        assert_eq!(p.ask(0, A, false, t), None);
    }

    #[test]
    fn rejects_misaligned_payloads() {
        let mut p = pieces();
        let t = Time::ZERO;
        p.ask(3, A, false, t);
        assert!(matches!(
            p.start_write(3, 0, 0, BLOCK, A, t, STALE),
            Write::Drop
        ));
        assert!(matches!(
            p.start_write(3, 0, 1, 99, A, t, STALE),
            Write::Drop
        ));
        assert!(matches!(
            p.start_write(3, 0, 0, 100, A, t, STALE),
            Write::Keep
        ));
    }
}
