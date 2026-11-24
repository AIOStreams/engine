//! Web seeds (BEP 19): servers holding a torrent's files. They take part in the swarm
//! as peers holding every piece, and the blocks the scheduler asks of them go out as
//! HTTP byte ranges.

use super::pieces::Write;
use super::{TAKE_OVER, Torrent};
use crate::action::Action;
use crate::ctx::Ctx;
use crate::id::ConnId;
use crate::metainfo::{File, Metainfo};
use crate::peer::Peer;
use crate::url::percent_encode;
use crate::wire::{BLOCK, BlockRef};
use std::collections::HashMap;

/// The most one request asks for. A request's wait for its first byte, often a redirect
/// to where the file is, dwarfs sending a few megabytes.
const MAX_RUN: u64 = 2 << 20;
/// Requests a web seed has out at once.
const IN_FLIGHT: u32 = 3;
/// Requests in a row that fail before a web seed is dropped.
const MAX_FAILS: u32 = 3;

#[derive(Default)]
pub(super) struct WebSeeds {
    pub urls: Vec<String>,
    /// Those dropped for failing.
    dropped: Vec<String>,
    runs: HashMap<u64, Run>,
    /// Each HTTP request's run, and its place in it.
    parts: HashMap<u64, (u64, usize)>,
}

/// Blocks next to each other in the torrent, fetched as one range: one request for
/// each file the range crosses.
struct Run {
    conn: ConnId,
    blocks: Vec<BlockRef>,
    parts: Vec<Part>,
}

enum Part {
    Waiting,
    /// A padding file's bytes, which no server holds.
    Zeros(usize),
    Got(Vec<u8>),
}

impl WebSeeds {
    pub fn add(&mut self, urls: &[String]) {
        for url in urls {
            if !self.urls.contains(url) {
                self.urls.push(url.clone());
            }
        }
    }

    pub fn drop(&mut self, url: &str) {
        if !self.dropped.iter().any(|u| u == url) {
            self.dropped.push(url.to_string());
        }
    }

    /// A web seed left the swarm: what it was fetching is no use now.
    pub fn forget(&mut self, conn: ConnId) {
        self.runs.retain(|_, run| run.conn != conn);
        let runs = &self.runs;
        self.parts.retain(|_, (key, _)| runs.contains_key(key));
    }
}

impl Torrent {
    /// Each web seed not in the swarm joins it, once the files are known.
    pub(super) fn start_web(&mut self, ctx: &mut Ctx) {
        if self.meta.is_none() || self.parked {
            return;
        }
        let joining: Vec<String> = self
            .web
            .urls
            .iter()
            .filter(|url| !self.web.dropped.contains(url))
            .filter(|url| {
                !self
                    .peers
                    .values()
                    .any(|p| p.web.as_ref().is_some_and(|w| &w.url == *url))
            })
            .cloned()
            .collect();
        for url in joining {
            let conn = ConnId(ctx.out.id());
            self.peers.insert(conn, Peer::web(conn, url, ctx.now));
            if let Some(pieces) = self.pieces.as_mut() {
                pieces.seeds += 1;
            }
            self.assign_due = true;
        }
    }

    /// Sends what each web seed was asked for.
    pub(super) fn fetch_web(&mut self, ctx: &mut Ctx) {
        let Some(meta) = self.meta.clone() else {
            return;
        };
        let conns: Vec<ConnId> = self
            .peers
            .values()
            .filter(|p| p.web.as_ref().is_some_and(|w| !w.asked.is_empty()))
            .map(|p| p.conn)
            .collect();
        for conn in conns {
            while let Some(blocks) = self.take_run(conn, &meta) {
                self.send_run(conn, blocks, &meta, ctx);
            }
        }
    }

    /// The block asked for first, and those next to it in the torrent that were asked for too.
    fn take_run(&mut self, conn: ConnId, meta: &Metainfo) -> Option<Vec<BlockRef>> {
        let Peer { web, inflight, .. } = self.peers.get_mut(&conn)?;
        let web = web.as_mut()?;
        if web.fetching >= IN_FLIGHT {
            return None;
        }
        // Requests given back for taking too long went to others.
        web.asked.retain(|b| {
            inflight
                .iter()
                .any(|r| r.piece == b.piece && r.block == b.offset / BLOCK)
        });
        let first = *web.asked.first()?;
        let (mut start, mut size) = (first, first.length as u64);
        while let Some(prev) = preceding(meta, start)
            && size + prev.length as u64 <= MAX_RUN
            && web.asked.contains(&prev)
        {
            start = prev;
            size += prev.length as u64;
        }
        let mut run = vec![start];
        let mut size = start.length as u64;
        while let Some(next) = following(meta, run[run.len() - 1])
            && size + next.length as u64 <= MAX_RUN
            && web.asked.contains(&next)
        {
            run.push(next);
            size += next.length as u64;
        }
        web.asked.retain(|b| !run.contains(b));
        web.fetching += 1;
        Some(run)
    }

    fn send_run(&mut self, conn: ConnId, blocks: Vec<BlockRef>, meta: &Metainfo, ctx: &mut Ctx) {
        let Some(url) = self.peers[&conn].web.as_ref().map(|w| w.url.clone()) else {
            return;
        };
        let start = meta.piece_offset(blocks[0].piece) + blocks[0].offset as u64;
        let end = start + blocks.iter().map(|b| b.length as u64).sum::<u64>();
        let key = ctx.out.id();
        let mut parts = Vec::new();
        for file in meta.files() {
            let (from, to) = (
                start.max(file.offset()),
                end.min(file.offset() + file.length()),
            );
            if from >= to {
                continue;
            }
            if file.is_padding() {
                parts.push(Part::Zeros((to - from) as usize));
                continue;
            }
            let id = ctx.out.id();
            ctx.out.act(Action::Get {
                id,
                url: file_url(&url, meta, file),
                range: Some((from - file.offset(), to - file.offset() - 1)),
            });
            ctx.web.insert(id, self.hash);
            self.web.parts.insert(id, (key, parts.len()));
            parts.push(Part::Waiting);
        }
        let run = Run {
            conn,
            blocks,
            parts,
        };
        if run.parts.iter().any(|p| matches!(p, Part::Waiting)) {
            self.web.runs.insert(key, run);
        } else {
            self.finish_run(run, ctx);
        }
    }

    pub fn web_fetched(&mut self, id: u64, result: Result<Vec<u8>, String>, ctx: &mut Ctx) {
        let Some((key, index)) = self.web.parts.remove(&id) else {
            return;
        };
        let Some(run) = self.web.runs.get_mut(&key) else {
            return;
        };
        match result {
            Ok(bytes) => run.parts[index] = Part::Got(bytes),
            Err(why) => {
                let run = self.web.runs.remove(&key).unwrap();
                self.web.parts.retain(|_, (k, _)| *k != key);
                return self.run_failed(run, &why, ctx);
            }
        }
        if run.parts.iter().any(|p| matches!(p, Part::Waiting)) {
            return;
        }
        let run = self.web.runs.remove(&key).unwrap();
        self.finish_run(run, ctx);
    }

    fn finish_run(&mut self, run: Run, ctx: &mut Ctx) {
        let Some(web) = self.peers.get_mut(&run.conn).and_then(|p| p.web.as_mut()) else {
            return;
        };
        web.fetching = web.fetching.saturating_sub(1);
        web.fails = 0;
        let mut data = Vec::new();
        for part in run.parts {
            match part {
                Part::Got(bytes) => data.extend_from_slice(&bytes),
                Part::Zeros(n) => data.resize(data.len() + n, 0),
                Part::Waiting => return,
            }
        }
        let mut at = 0;
        for block in run.blocks {
            let len = block.length as usize;
            self.deliver(run.conn, block, &data[at..at + len], ctx);
            at += len;
        }
        self.report_readable(ctx);
        self.assign_due = true;
    }

    /// Its blocks go back to be asked of others; a web seed failing again and again is dropped.
    fn run_failed(&mut self, run: Run, why: &str, ctx: &mut Ctx) {
        let Some(p) = self.peers.get_mut(&run.conn) else {
            return;
        };
        for b in &run.blocks {
            let index = b.offset / BLOCK;
            p.unqueue(b.piece, index);
            if let Some(pieces) = self.pieces.as_mut() {
                pieces.release(b.piece, index, run.conn);
            }
        }
        let Some(web) = p.web.as_mut() else {
            return;
        };
        web.fetching = web.fetching.saturating_sub(1);
        web.fails += 1;
        log::debug!("{}: web seed {} failed: {why}", self.hash, web.url);
        if web.fails >= MAX_FAILS {
            let url = web.url.clone();
            self.web.drop(&url);
            self.remove_peer(run.conn, false, ctx);
        }
        self.assign_due = true;
    }

    /// A block's bytes go where a peer's would, and on from there the same way.
    fn deliver(&mut self, conn: ConnId, block: BlockRef, bytes: &[u8], ctx: &mut Ctx) {
        let index = block.offset / BLOCK;
        let write = match self.pieces.as_mut() {
            Some(pieces) if block.piece < pieces.count() => pieces.start_write(
                block.piece,
                index,
                block.offset,
                block.length,
                conn,
                ctx.now,
                TAKE_OVER,
            ),
            _ => Write::Drop,
        };
        if let Write::TakeOver(old) = write
            && let Some(o) = self.peers.get_mut(&old)
            && o.writing == Some((block.piece, index))
        {
            o.writing = None;
        }
        let region = match (&write, self.pieces.as_mut()) {
            (Write::Drop, _) | (_, None) => None,
            (_, Some(pieces)) => pieces.region(block.piece, index),
        };
        let stored = match region {
            Some(region) if region.len() == bytes.len() => {
                region.copy_from_slice(bytes);
                true
            }
            _ => false,
        };
        if !stored
            && !matches!(write, Write::Drop)
            && let Some(pieces) = self.pieces.as_mut()
        {
            pieces.abort_write(block.piece, index, conn);
        }
        if let Some(p) = self.peers.get_mut(&conn) {
            p.writing = stored.then_some((block.piece, index));
        }
        self.block_done(conn, block, ctx);
    }
}

fn preceding(meta: &Metainfo, b: BlockRef) -> Option<BlockRef> {
    let (piece, offset) = match (b.offset, b.piece) {
        (0, 0) => return None,
        (0, piece) => (piece - 1, (meta.piece_size(piece - 1) - 1) / BLOCK * BLOCK),
        (offset, piece) => (piece, offset - BLOCK),
    };
    Some(BlockRef {
        piece,
        offset,
        length: BLOCK.min(meta.piece_size(piece) - offset),
    })
}

/// The block after `b` in the torrent, as the scheduler would ask for it.
fn following(meta: &Metainfo, b: BlockRef) -> Option<BlockRef> {
    let (piece, offset) = if b.offset + b.length < meta.piece_size(b.piece) {
        (b.piece, b.offset + BLOCK)
    } else if b.piece + 1 < meta.piece_count() {
        (b.piece + 1, 0)
    } else {
        return None;
    };
    Some(BlockRef {
        piece,
        offset,
        length: BLOCK.min(meta.piece_size(piece) - offset),
    })
}

/// A file's address under a web seed's: the address itself for a one-file torrent
/// (with the name added when it ends in a slash), else the folder of the torrent's name.
fn file_url(base: &str, meta: &Metainfo, file: &File) -> String {
    let encode = |s: &str| percent_encode(s.as_bytes());
    if meta.is_single_file() {
        return match base.ends_with('/') {
            true => format!("{base}{}", encode(meta.name())),
            false => base.to_string(),
        };
    }
    let mut url = format!("{}/{}", base.trim_end_matches('/'), encode(meta.name()));
    for part in file.path() {
        url.push('/');
        url.push_str(&encode(part));
    }
    url
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::tests::torrent;

    #[test]
    fn names_files_under_a_web_seed() {
        let one = Metainfo::from_torrent(&torrent(&[("x", 10)], 16384)).unwrap();
        let file = &one.files()[0];
        assert_eq!(file_url("http://w/x.mkv", &one, file), "http://w/x.mkv");
        assert_eq!(file_url("http://w/", &one, file), "http://w/Show");
        let many = torrent(&[("S1/E 1.mkv", 10), ("S1/E2.mkv", 10)], 16384);
        let many = Metainfo::from_torrent(&many).unwrap();
        let file = &many.files()[0];
        assert_eq!(
            file_url("http://w/", &many, file),
            "http://w/Show/S1/E%201.mkv"
        );
        assert_eq!(
            file_url("http://w", &many, file),
            "http://w/Show/S1/E%201.mkv"
        );
    }

    #[test]
    fn steps_through_blocks_both_ways() {
        let meta = Metainfo::from_torrent(&torrent(&[("x", 3 * 40000 + 5)], 40000)).unwrap();
        let mut forward = vec![BlockRef {
            piece: 0,
            offset: 0,
            length: BLOCK,
        }];
        while let Some(next) = following(&meta, forward[forward.len() - 1]) {
            forward.push(next);
        }
        assert_eq!(
            forward.iter().map(|b| b.length as u64).sum::<u64>(),
            meta.length()
        );
        let mut back = vec![forward[forward.len() - 1]];
        while let Some(prev) = preceding(&meta, back[back.len() - 1]) {
            back.push(prev);
        }
        back.reverse();
        assert_eq!(back, forward);
    }
}
