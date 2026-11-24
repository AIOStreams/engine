//! The piece layers of a pure v2 torrent's files (BEP 52): asked of peers when the
//! torrent came without them, and given to peers that ask.

use super::Torrent;
use crate::Time;
use crate::action::Event;
use crate::ctx::Ctx;
use crate::id::ConnId;
use crate::metainfo::merkle::{self, Node};
use crate::wire::{HashAsk, Message};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

/// Hashes asked for at once, the most BEP 52 suggests.
const MAX_ASK: u32 = 512;
/// The most served at once: a 128 MiB piece's blocks.
const MAX_SERVE: u32 = 8192;
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Default)]
pub(super) struct Layers {
    asked: Vec<Asked>,
    /// Proven runs of each tree's layer, by where they start.
    got: HashMap<usize, BTreeMap<u32, Vec<Node>>>,
    /// Peers that turned a tree down, sent wrong hashes or took too long.
    refused: HashMap<usize, HashSet<ConnId>>,
    /// Each served tree, from its piece layer up.
    levels: HashMap<usize, Vec<Vec<Node>>>,
}

struct Asked {
    tree: usize,
    ask: HashAsk,
    conn: ConnId,
    at: Time,
}

impl Layers {
    pub fn forget(&mut self, conn: ConnId) {
        self.asked.retain(|a| a.conn != conn);
    }

    fn take(&mut self, conn: ConnId, ask: &HashAsk) -> Option<usize> {
        let at = self
            .asked
            .iter()
            .position(|a| a.conn == conn && a.ask == *ask)?;
        Some(self.asked.remove(at).tree)
    }
}

impl Torrent {
    /// Asks peers for the piece layers still missing, the streams' files first.
    pub(super) fn ask_layers(&mut self, ctx: &mut Ctx) {
        let Some(meta) = self.meta.clone() else {
            return;
        };
        let mut missing: Vec<usize> = (0..meta.trees().len())
            .filter(|&t| meta.trees()[t].pieces > 1 && meta.trees()[t].layer.is_none())
            .collect();
        if missing.is_empty() {
            return;
        }
        let Torrent {
            layers,
            peers,
            streams,
            ..
        } = self;
        let now = ctx.now;
        layers.asked.retain(|a| {
            let late = now.since(a.at) >= PATIENCE;
            if late {
                layers.refused.entry(a.tree).or_default().insert(a.conn);
            }
            !late
        });
        let piece_length = meta.piece_length() as u64;
        missing.sort_by_key(|&t| {
            let tree = &meta.trees()[t];
            let start = tree.first as u64 * piece_length;
            let end = start + tree.length;
            let streamed = streams
                .iter()
                .filter_map(|s| s.file.as_ref())
                .any(|f| f.offset < end && start < f.offset + f.length);
            !streamed
        });
        let base = (piece_length / merkle::LEAF).trailing_zeros();
        for t in missing {
            let tree = &meta.trees()[t];
            let width = tree.pieces.next_power_of_two();
            for index in (0..tree.pieces).step_by(MAX_ASK as usize) {
                let got = layers.got.get(&t).is_some_and(|g| g.contains_key(&index));
                if got
                    || layers
                        .asked
                        .iter()
                        .any(|a| a.tree == t && a.ask.index == index)
                {
                    continue;
                }
                let refused = layers.refused.get(&t);
                let asks = |c: ConnId| layers.asked.iter().filter(|a| a.conn == c).count();
                let Some(p) = peers
                    .values_mut()
                    .filter(|p| p.is_active() && !p.is_web())
                    .filter(|p| !refused.is_some_and(|r| r.contains(&p.conn)))
                    .min_by_key(|p| (!p.holdings.is_all(), asks(p.conn)))
                else {
                    return;
                };
                let ask = HashAsk {
                    root: tree.root,
                    base,
                    index,
                    length: (tree.pieces - index).next_power_of_two().clamp(2, MAX_ASK),
                    proof: width.trailing_zeros() - 1,
                };
                p.send(&Message::HashRequest(ask), ctx.out);
                layers.asked.push(Asked {
                    tree: t,
                    ask,
                    conn: p.conn,
                    at: now,
                });
            }
        }
    }

    pub(super) fn on_hashes(
        &mut self,
        conn: ConnId,
        ask: HashAsk,
        hashes: Vec<Node>,
        ctx: &mut Ctx,
    ) {
        let (Some(t), Some(meta)) = (self.layers.take(conn, &ask), self.meta.clone()) else {
            return;
        };
        let tree = &meta.trees()[t];
        let length = ask.length as usize;
        let uncles = (tree.pieces.next_power_of_two().trailing_zeros()
            - ask.length.trailing_zeros()) as usize;
        let proven = hashes.len() == length + uncles
            && merkle::proven_root(&hashes[..length], ask.index, &hashes[length..]) == tree.root;
        if !proven {
            log::debug!("{}: a peer sent hashes that don't prove out", self.hash);
            self.layers.refused.entry(t).or_default().insert(conn);
            return self.ask_layers(ctx);
        }
        let mut run = hashes;
        run.truncate(length.min((tree.pieces - ask.index) as usize));
        let got = self.layers.got.entry(t).or_default();
        got.insert(ask.index, run);
        if got.values().map(Vec::len).sum::<usize>() < tree.pieces as usize {
            return;
        }
        let layer: Arc<[Node]> = self
            .layers
            .got
            .remove(&t)
            .unwrap()
            .into_values()
            .flatten()
            .collect();
        if meta.fits(t, &layer) {
            let meta = Arc::new(meta.with_layer(t, layer));
            if let Some(pieces) = self.pieces.as_mut() {
                pieces.meta = meta.clone();
            }
            if meta
                .trees()
                .iter()
                .all(|t| t.pieces == 1 || t.layer.is_some())
            {
                ctx.out.emit(Event::PieceLayers { torrent: self.hash });
            }
            self.meta = Some(meta);
            self.check_unhashed(ctx);
        }
    }

    pub(super) fn on_hash_reject(&mut self, conn: ConnId, ask: HashAsk, ctx: &mut Ctx) {
        if let Some(t) = self.layers.take(conn, &ask) {
            self.layers.refused.entry(t).or_default().insert(conn);
            self.ask_layers(ctx);
        }
    }

    pub(super) fn on_hash_request(&mut self, conn: ConnId, ask: HashAsk, ctx: &mut Ctx) {
        let reply = match self.layer_hashes(&ask) {
            Some(hashes) => Message::Hashes(ask, hashes),
            None => Message::HashReject(ask),
        };
        if let Some(p) = self.peers.get_mut(&conn) {
            p.send(&reply, ctx.out);
        }
    }

    /// What `ask` wants of a piece layer this torrent holds, with its proof.
    fn layer_hashes(&mut self, ask: &HashAsk) -> Option<Vec<Node>> {
        let meta = self.meta.as_ref()?;
        let t = meta.trees().iter().position(|t| t.root == ask.root)?;
        let tree = &meta.trees()[t];
        let layer = tree.layer.as_ref()?;
        let width = tree.pieces.next_power_of_two();
        let fits = ask.base == (meta.piece_length() as u64 / merkle::LEAF).trailing_zeros()
            && ask.length.is_power_of_two()
            && ask.length <= MAX_SERVE
            && ask.index.is_multiple_of(ask.length)
            && ask
                .index
                .checked_add(ask.length)
                .is_some_and(|end| end <= width)
            && ask.proof < width.trailing_zeros();
        if !fits {
            return None;
        }
        let pad = meta.layer_pad();
        let levels = self
            .layers
            .levels
            .entry(t)
            .or_insert_with(|| merkle::levels(layer, pad));
        let range = ask.index as usize..(ask.index + ask.length) as usize;
        let mut out = levels[0][range].to_vec();
        out.extend(merkle::uncles(levels, ask.index, ask.length, ask.proof));
        Some(out)
    }
}
