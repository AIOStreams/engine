//! A RAR set's files and where their bytes are, read from as few volumes as show it.
//!
//! RAR 5 copies each volume's file headers into a quick-open block at its end, so a
//! volume's last article shows its files. The copies leave small blocks out; those are
//! walked from the bytes between the blocks copied. RAR 4 and encrypted headers have no
//! copies, so there a volume's head shows its files. A set is followed file to file, or
//! read whole when that costs less.

use super::Want;
use crate::store::{PostedView, Store, View};
use crate::archive::crypto::Keys;
use crate::archive::rar::{self, Block, Head, Tail, Version, Walk};
use crate::archive::{Crypt, Entry, Need, Run, Source, Stop};
use crate::layout::Layout;

/// Trailing bytes read for a volume's end when the volume isn't a posted file.
const TAIL_SPAN: u64 = 64 << 10;
/// A volume's first file header starts within this much of its start, past the marker
/// and the main header; further in, the copies left blocks out before it.
const LEAD: u64 = 8 + 64;
/// How far a continuation's header may sit past the main header, for a continuation
/// placed where the copies left it out: the main header's own length.
const MAIN_HEADER: std::ops::RangeInclusive<u64> = 16..=96;
/// A round trip in transferred bytes, to weigh following a set file by file against
/// reading every volume at once.
const HOP_BYTES: u64 = 4 << 20;

pub(crate) struct Volume {
    pub layout: Layout,
    /// The posted file, when the volume is one.
    pub posted: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    Missing,
    Parse,
    Encrypted,
    BadPassword,
}

#[derive(Debug)]
pub(crate) struct Solved {
    pub entries: Vec<Entry>,
    pub failure: Option<Failure>,
    /// Volumes whose articles are gone.
    pub missing: Vec<usize>,
}

/// A volume's file blocks as read.
#[derive(Debug, Clone)]
struct Read {
    blocks: Vec<Block>,
    /// The ordinal its head states.
    number: Option<u32>,
    /// Where its first block starts when that is past the main header, so the copies
    /// left blocks out before it.
    gap: Option<u64>,
    /// Placed by the geometry of volumes around it, not read.
    inferred: bool,
}

impl Read {
    fn of(blocks: Vec<Block>, inferred: bool) -> Read {
        Read {
            blocks,
            number: None,
            gap: None,
            inferred,
        }
    }
}

pub(crate) struct RarSet {
    pub volumes: Vec<Volume>,
    /// One archive split raw across the volumes (`x.001`...), read as one stream.
    pub joined: bool,
    heads: Vec<Option<(Walk, Result<Head, Stop>)>>,
    tails: Vec<Option<Result<Tail, Stop>>>,
    /// Volumes to read by their heads: their copies left out what can't be placed.
    by_head: Vec<bool>,
    full: bool,
    pub solved: Option<Solved>,
}

enum Poll<T> {
    Ready(T),
    /// The fetches it waits on; none when they are already on their way elsewhere.
    Pending(Vec<Want>),
}

macro_rules! ready {
    ($poll:expr) => {
        match $poll {
            Poll::Ready(v) => v,
            Poll::Pending(w) => return Poll::Pending(w),
        }
    };
}

impl RarSet {
    pub fn new(volumes: Vec<Volume>, joined: bool) -> RarSet {
        let n = volumes.len();
        RarSet {
            volumes,
            joined,
            heads: vec![None; n],
            tails: vec![None; n],
            by_head: vec![false; n],
            full: false,
            solved: None,
        }
    }

    /// What to fetch next, or nothing once solved. `sizes`: the volumes' sizes, exact or
    /// a sibling's; `costs`: the bytes of each volume's first and last article; `waiting`:
    /// sizes may still come from elsewhere (a PAR2 index on its way).
    pub fn step(&mut self, store: &Store, keys: &Keys, sizes: &[Option<u64>], costs: &[(u64, u64)], waiting: bool) -> Vec<Want> {
        if self.solved.is_some() {
            return Vec::new();
        }
        let n = self.volumes.len();
        if self.joined {
            match self.head(0, Walk::Joined, store, keys) {
                Poll::Pending(w) => return w,
                Poll::Ready(r) => {
                    let read = r.map(|h| Read::of(h.blocks, false));
                    self.solved = link(&[read], &[0], sizes).ok();
                    return Vec::new();
                }
            }
        }
        if !self.full {
            let mut wants = Vec::new();
            let h0 = self.head(0, Walk::Start, store, keys);
            if let Poll::Pending(w) = &h0 {
                wants.extend(w.iter().copied());
            }
            // With the first volume's start: its copies when it holds more files, the last
            // volume's end, and for RAR 5 a middle's, whose geometry RAR 4 doesn't need.
            let rest = matches!(&h0, Poll::Ready(Ok(h)) if h.partial).then_some(0);
            let middle = (n >= 3 && self.version().0 == Version::Five).then_some(n / 2);
            for v in [rest, (n >= 2).then(|| n - 1), middle].into_iter().flatten() {
                if let Poll::Pending(w) = self.read(v, store, keys) {
                    wants.extend(w);
                }
            }
            if !wants.is_empty() {
                return wants;
            }
            if let Poll::Ready(Err(stop @ (Stop::Encrypted | Stop::BadPassword))) = &h0 {
                self.solved = Some(Solved {
                    entries: Vec::new(),
                    failure: Some(crypt_failure(stop)),
                    missing: Vec::new(),
                });
                return Vec::new();
            }
            match self.chain(store, keys, sizes, costs, waiting) {
                Poll::Ready(Some(solved)) => {
                    self.solved = Some(solved);
                    return Vec::new();
                }
                Poll::Ready(None) => self.full = true,
                Poll::Pending(w) => return w,
            }
        }
        self.step_full(store, keys, sizes)
    }

    fn step_full(&mut self, store: &Store, keys: &Keys, sizes: &[Option<u64>]) -> Vec<Want> {
        let n = self.volumes.len();
        loop {
            let mut wants = Vec::new();
            let mut reads = Vec::with_capacity(n);
            for v in 0..n {
                match self.read(v, store, keys) {
                    Poll::Pending(w) => wants.extend(w),
                    Poll::Ready(r) => reads.push(r),
                }
            }
            if !wants.is_empty() {
                return wants;
            }
            // RAR 5 heads state their ordinals; follow them where they make one order.
            let numbers: Vec<Option<u32>> = (0..n)
                .map(|v| match &self.heads[v] {
                    Some((_, Ok(h))) if h.version == Version::Five => Some(h.number.unwrap_or(0)),
                    _ => None,
                })
                .collect();
            let order = header_order(&numbers).unwrap_or_else(|| (0..n).collect());
            match link(&reads, &order, sizes) {
                Ok(solved) => {
                    self.solved = Some(solved);
                    return Vec::new();
                }
                Err(volumes) => {
                    for v in volumes {
                        self.by_head[v] = true;
                    }
                }
            }
        }
    }

    fn source<'a>(&'a self, v: usize, store: &'a Store, keys: &'a Keys) -> Box<dyn Source + 'a> {
        match self.volumes[v].posted {
            Some(file) => Box::new(PostedView { store, file }),
            None => Box::new(View {
                store,
                layout: &self.volumes[v].layout,
                keys,
            }),
        }
    }

    /// A start walked short is walked on when the whole volume is asked for.
    fn head(&mut self, v: usize, walk: Walk, store: &Store, keys: &Keys) -> Poll<Result<Head, Stop>> {
        if let Some((done_by, done)) = &self.heads[v]
            && (*done_by == walk || !matches!(done, Ok(h) if h.partial))
        {
            return Poll::Ready(done.clone());
        }
        let result = rar::head(&*self.source(v, store, keys), walk, keys);
        match result {
            Err(Stop::Need(need)) => Poll::Pending(vec![Want::Bytes(need)]),
            done => {
                self.heads[v] = Some((walk, done.clone()));
                Poll::Ready(done)
            }
        }
    }

    /// The set's version and whether its headers are encrypted, as the first volume's head
    /// shows them. Until it is read, posted volumes are taken for RAR 5, which most posted
    /// sets are and whose ends are their cheaper read, and volumes inside another archive
    /// for RAR 4: there a head costs what an end does and serves either version.
    fn version(&self) -> (Version, bool) {
        match &self.heads[0] {
            Some((_, Ok(h))) => (h.version, h.encrypted_headers),
            None if self.volumes[0].posted.is_none() => (Version::Four, false),
            // Unread or unreadable: the ends may still show the copies.
            _ => (Version::Five, false),
        }
    }

    /// RAR 5 heads state each volume's ordinal.
    pub fn numbered(&self) -> bool {
        self.version().0 == Version::Five
    }

    fn tail(&mut self, v: usize, store: &Store, keys: &Keys) -> Poll<Result<Tail, Stop>> {
        if let Some(done) = &self.tails[v] {
            return Poll::Ready(done.clone());
        }
        let quick_open = match &self.heads[v] {
            Some((_, Ok(h))) => h.quick_open,
            _ => None,
        };
        let span = match self.volumes[v].posted {
            Some(file) => {
                let posted = &store.files[file as usize];
                let last = posted.segments - 1;
                match posted.articles.get(&last) {
                    Some(a) if a.has_end() => a.data.len() as u64,
                    _ if posted.failed.contains_key(&last) => {
                        let gone = Err(Stop::Missing(Need { file, start: 0, len: 0 }));
                        self.tails[v] = Some(gone.clone());
                        return Poll::Ready(gone);
                    }
                    _ => return Poll::Pending(vec![Want::Last(file)]),
                }
            }
            None => self.volumes[v].layout.size().min(TAIL_SPAN),
        };
        let result = rar::tail(&*self.source(v, store, keys), span, quick_open);
        match result {
            Err(Stop::Need(need)) => Poll::Pending(vec![Want::Bytes(need)]),
            done => {
                self.tails[v] = Some(done.clone());
                Poll::Ready(done)
            }
        }
    }

    /// A volume's file blocks: from its quick-open copies and the bytes between them
    /// where RAR 5 has copies, else from its head.
    fn read(&mut self, v: usize, store: &Store, keys: &Keys) -> Poll<Result<Read, Stop>> {
        // A head walked to the volume's end or a file running on shows what the copies would.
        if let Some((_, Ok(h))) = &self.heads[v]
            && !h.partial
        {
            return Poll::Ready(Ok(Read {
                blocks: h.blocks.clone(),
                number: h.number,
                gap: None,
                inferred: false,
            }));
        }
        if self.version() == (Version::Five, false)
            && !self.by_head[v]
            && let Ok(Tail {
                blocks: Some(mut blocks),
                quick_open: Some(qo),
                ..
            }) = ready!(self.tail(v, store, keys))
        {
            // The head walks the start, which the copies may leave out.
            if v == 0
                && let Ok(h) = ready!(self.head(0, Walk::Start, store, keys))
            {
                blocks.extend(h.blocks);
            }
            blocks.sort_by_key(|b| b.at);
            blocks.dedup_by_key(|b| b.at);
            let filled = fill(&*self.source(v, store, keys), blocks, qo, keys);
            match filled {
                Err(Stop::Need(need)) => return Poll::Pending(vec![Want::Bytes(need)]),
                Ok(Some(blocks)) => {
                    let first = blocks.first().map_or(qo, |b| b.at);
                    let number = match &self.heads[v] {
                        Some((_, Ok(h))) => h.number,
                        _ => None,
                    };
                    return Poll::Ready(Ok(Read {
                        blocks,
                        number,
                        gap: (v > 0 && first > LEAD).then_some(first),
                        inferred: false,
                    }));
                }
                // Something in the gaps isn't a block that fits: the head shows it all.
                _ => {}
            }
        }
        let head = ready!(self.head(v, Walk::Volume, store, keys));
        Poll::Ready(head.map(|h| Read {
            blocks: h.blocks,
            number: h.number,
            gap: None,
            inferred: false,
        }))
    }

    /// Follows the set file to file. A file's header and size, with the volumes' geometry,
    /// say which volume it ends in; that volume's blocks show where it ends and what comes
    /// next. The file's middles are placed by geometry, their lengths summing to the
    /// file's: a RAR 4 middle starts like the volume the file ends in and ends like the one
    /// it starts in, and RAR 5's are placed by a middle read in the same round. One file
    /// from the first volume to the last is a chain of one hop. `None` when reading every
    /// volume costs less, or something doesn't fit.
    fn chain(&mut self, store: &Store, keys: &Keys, sizes: &[Option<u64>], costs: &[(u64, u64)], waiting: bool) -> Poll<Option<Solved>> {
        let n = self.volumes.len();
        let Some((_, Ok(h0))) = self.heads[0].clone() else {
            return Poll::Ready(None);
        };
        let rar5 = h0.version == Version::Five;
        // RAR 5 numbers volumes in a variable-length field. In plain headers a longer
        // number moves a middle's data by its extra bytes; behind header encryption by
        // whole cipher blocks or none, so there each length gets a sample of its own.
        let class = |v: usize| if rar5 { vint_len(v as u64) } else { 0 };
        let mut known: Vec<Option<Read>> = vec![None; n];
        known[0] = match ready!(self.read(0, store, keys)) {
            Ok(read) => Some(read),
            Err(_) => return Poll::Ready(None),
        };
        // A middle's geometry, for predicting where files end: the round's first middle.
        let mut geometry = match rar5.then(|| self.read(n / 2, store, keys)) {
            Some(Poll::Ready(Ok(Read { blocks, gap: None, .. }))) => match (blocks.as_slice(), sizes[n / 2]) {
                ([m], Some(size)) if m.continued && m.continues => Some((m.data, size.saturating_sub(m.data + m.len))),
                _ => None,
            },
            _ => None,
        };
        let mut v = 0;
        let mut decided = false;
        while v + 1 < n {
            let Some(f) = known[v].as_ref().and_then(|r| r.blocks.last()).filter(|b| b.continues).cloned() else {
                // A whole file ends the volume; the next volume starts the next file.
                v += 1;
                let read = ready!(self.read(v, store, keys));
                match read {
                    Ok(read) if read.gap.is_none() => known[v] = Some(read),
                    Ok(_) if !self.by_head[v] => {
                        self.by_head[v] = true;
                        v -= 1;
                    }
                    _ => return Poll::Ready(None),
                }
                continue;
            };
            let streamable = f.stored && !f.solid && !(f.encrypted && f.crypt.is_none());
            let continues_f = |b: &Block| b.continued && b.name == f.name;
            // Where it ends: predicted, then corrected by what that volume shows. A
            // compressed file's end can't be predicted; it links only if it runs to the last.
            let mut u = if streamable { predict(&f, v, n, geometry, sizes) } else { n - 1 };
            if u < n - 1 && !decided {
                decided = true;
                // Reading every volume reads its copies' last article, or its head.
                let copies = h0.version == Version::Five && !h0.encrypted_headers;
                let costs: Vec<u64> = costs.iter().map(|&(first, last)| if copies { last } else { first }).collect();
                if !chain_pays(&f, v, sizes, &costs) {
                    return Poll::Ready(None);
                }
            }
            // RAR 5's middle sample: the first round's, when it lies between; else halfway.
            let sample_for = |e: usize| (rar5 && e >= v + 2).then(|| if (v + 1..e).contains(&(n / 2)) { n / 2 } else { v + (e - v) / 2 });
            let mut tries = 0;
            let (e, end) = loop {
                tries += 1;
                if tries > 6 {
                    return Poll::Ready(None);
                }
                let mut pending = Vec::new();
                let read = match self.read(u, store, keys) {
                    Poll::Pending(w) => {
                        pending.extend(w);
                        None
                    }
                    Poll::Ready(Ok(r)) => Some(r),
                    Poll::Ready(Err(_)) => return Poll::Ready(None),
                };
                // The middle that places this file's middles travels with its end.
                if streamable
                    && let Some(s) = sample_for(u)
                    && let Poll::Pending(w) = self.read(s, store, keys)
                {
                    pending.extend(w);
                }
                if !pending.is_empty() {
                    return Poll::Pending(pending);
                }
                let read = read.expect("ready");
                if read.gap.is_some() {
                    // The copies left the start out: the head shows it.
                    if self.by_head[u] {
                        return Poll::Ready(None);
                    }
                    self.by_head[u] = true;
                    continue;
                }
                match read.blocks.first().filter(|b| continues_f(b)) {
                    Some(b) if !b.continues => break (u, read),
                    Some(_) if u + 1 < n => u += 1,
                    _ if u > v + 1 => u -= 1,
                    _ => return Poll::Ready(None),
                }
            };
            let last = end.blocks[0].clone();
            if streamable {
                let mut total = f.len + last.len;
                if e > v + 1 {
                    let mut reps: Vec<usize> = sample_for(e).into_iter().collect();
                    if h0.encrypted_headers && rar5 {
                        for w in v + 1..e {
                            if !reps.iter().any(|&r| class(r) == class(w)) {
                                let same: Vec<usize> = (w..e).filter(|&x| class(x) == class(w)).collect();
                                reps.push(same[same.len() / 2]);
                            }
                        }
                    }
                    let mut samples: Vec<(usize, Block, u64)> = Vec::new();
                    if !rar5 {
                        let Some(tail) = sizes[v].and_then(|s| s.checked_sub(f.data + f.len)) else {
                            return Poll::Ready(None);
                        };
                        let m = Block {
                            continues: true,
                            ..last.clone()
                        };
                        samples.push((e, m, tail));
                    }
                    let mut pending = Vec::new();
                    for &r in &reps {
                        match self.read(r, store, keys) {
                            Poll::Pending(w) => pending.extend(w),
                            Poll::Ready(Ok(Read { blocks, gap: None, .. })) => match (blocks.as_slice(), sizes[r]) {
                                ([m], Some(size)) if continues_f(m) && m.continues && m.data + m.len <= size => {
                                    samples.push((r, m.clone(), size - (m.data + m.len)));
                                }
                                _ => return Poll::Ready(None),
                            },
                            Poll::Ready(_) => return Poll::Ready(None),
                        }
                    }
                    if !pending.is_empty() {
                        return Poll::Pending(pending);
                    }
                    geometry = Some((samples[0].1.data, samples[0].2));
                    for w in v + 1..e {
                        if let Some((_, m, _)) = samples.iter().find(|(r, ..)| *r == w) {
                            total += m.len;
                            known[w] = Some(Read::of(vec![m.clone()], false));
                            continue;
                        }
                        let Some(size) = sizes[w] else {
                            // Sizes on their way beat reading every volume.
                            return if waiting { Poll::Pending(Vec::new()) } else { Poll::Ready(None) };
                        };
                        let (r, m, tail) = samples.iter().find(|(r, ..)| class(*r) == class(w)).unwrap_or(&samples[0]);
                        let Some(data) = (m.data + class(w)).checked_sub(class(*r)) else {
                            return Poll::Ready(None);
                        };
                        let Some(len) = size.checked_sub(data + tail) else {
                            return Poll::Ready(None);
                        };
                        total += len;
                        let placed = Block {
                            at: data - (m.data - m.at),
                            data,
                            len,
                            ..m.clone()
                        };
                        known[w] = Some(Read::of(vec![placed], true));
                    }
                }
                if total != packed(&f) {
                    return Poll::Ready(None);
                }
            } else {
                // Its bytes can't be streamed, so its middles need only link it.
                let through = Block {
                    continued: true,
                    continues: true,
                    len: 0,
                    ..f.clone()
                };
                for middle in &mut known[v + 1..e] {
                    *middle = Some(Read::of(vec![through.clone()], true));
                }
            }
            known[e] = Some(end);
            v = e;
        }
        let reads: Vec<Result<Read, Stop>> = known.into_iter().map(|r| r.ok_or(Stop::Bad("volume not reached"))).collect();
        Poll::Ready(link(&reads, &(0..n).collect::<Vec<_>>(), sizes).ok())
    }
}

/// The volume a file continuing from volume `v` ends in, by the volumes' sizes and a
/// middle's geometry; the file's own first volume stands in until a middle is seen.
fn predict(f: &Block, v: usize, n: usize, geometry: Option<(u64, u64)>, sizes: &[Option<u64>]) -> usize {
    let (head, tail) = geometry.unwrap_or((f.data, sizes[v].map_or(0, |s| s.saturating_sub(f.data + f.len))));
    let mut remaining = packed(f).saturating_sub(f.len);
    let mut u = v + 1;
    while u < n - 1 {
        let capacity = sizes[u].map_or(0, |s| s.saturating_sub(head + tail));
        if capacity == 0 || remaining <= capacity {
            break;
        }
        remaining -= capacity;
        u += 1;
    }
    u
}

/// Whether following the set file to file costs less than reading every volume: each hop
/// is a round trip, worth `HOP_BYTES` of transfer, plus its end and a middle.
fn chain_pays(f: &Block, v: usize, sizes: &[Option<u64>], costs: &[u64]) -> bool {
    let total: u64 = sizes[v..].iter().map(|s| s.unwrap_or(0)).sum();
    let hops = total.div_ceil(packed(f).max(1)).max(1);
    let article = costs[v..].iter().sum::<u64>() / costs[v..].len().max(1) as u64;
    hops * (HOP_BYTES + 2 * article) < costs[v..].iter().sum::<u64>()
}

/// The blocks the copies left out, walked from the bytes between those copied and
/// before the copies themselves. `None` when what's walked doesn't fit the gaps.
fn fill(src: &dyn Source, copies: Vec<Block>, qo: u64, keys: &Keys) -> Result<Option<Vec<Block>>, Stop> {
    let mut out: Vec<Block> = Vec::with_capacity(copies.len());
    let mut end: Option<u64> = None;
    for b in copies {
        if let Some(e) = end.filter(|&e| b.at > e) {
            out.extend(rar::blocks_between(src, e, b.at, keys)?);
        }
        end = Some(b.data + b.len);
        out.push(b);
    }
    if let Some(e) = end.filter(|&e| e < qo) {
        out.extend(rar::blocks_between(src, e, qo, keys)?);
    }
    // Every block must end where the next starts, the last before the copies.
    let tiles = out.windows(2).all(|w| w[0].data + w[0].len <= w[1].at) && out.last().is_none_or(|b| b.data + b.len <= qo);
    Ok(tiles.then_some(out))
}

fn crypt_failure(stop: &Stop) -> Failure {
    match stop {
        Stop::BadPassword => Failure::BadPassword,
        _ => Failure::Encrypted,
    }
}

fn vint_len(v: u64) -> u64 {
    (64 - v.max(1).leading_zeros() as u64).div_ceil(7)
}

/// The bytes a stored file takes: CBC pads an encrypted one to whole blocks.
fn packed(b: &Block) -> u64 {
    if b.crypt.is_some() { b.size.div_ceil(16) * 16 } else { b.size }
}

fn run(v: usize, b: &Block, inferred: bool) -> Run {
    Run {
        member: v as u32,
        offset: b.data,
        len: b.len,
        inferred,
    }
}

fn entry(b: &Block, v: usize) -> Entry {
    Entry {
        name: b.name.clone(),
        size: b.size,
        runs: vec![run(v, b, false)],
        stored: b.stored,
        solid: b.solid,
        encrypted: b.encrypted,
        crypt: if b.encrypted && b.stored { b.crypt.clone() } else { None },
        locked: None,
        incomplete: b.continues,
    }
}

/// An order from RAR 5 ordinals, when every volume states one and they run gaplessly.
fn header_order(numbers: &[Option<u32>]) -> Option<Vec<usize>> {
    let n = numbers.len();
    let mut order = vec![usize::MAX; n];
    for (i, number) in numbers.iter().enumerate() {
        let k = (*number)? as usize;
        if k >= n || order[k] != usize::MAX {
            return None;
        }
        order[k] = i;
    }
    Some(order)
}

/// The open file: its entry, and its header's length, which its continuations repeat.
struct Open {
    entry: usize,
    header: u64,
}

/// Joins each volume's blocks into files, in volume order: continuations extend the
/// open file, and a file whose continuation is gone is incomplete. A continuation the
/// copies left out is placed before the volume's first block, when the bytes the file
/// still needs fit there after a main header; volumes whose headers are gone are bridged
/// like the volumes around them when the file in them is stored. `Err` names volumes
/// whose heads must be read instead.
fn link(reads: &[Result<Read, Stop>], order: &[usize], sizes: &[Option<u64>]) -> Result<Solved, Vec<usize>> {
    let mut entries: Vec<Entry> = Vec::new();
    let mut open: Option<Open> = None;
    let mut errors: Vec<(usize, Stop)> = Vec::new();
    let mut gaps: Vec<usize> = Vec::new();
    let mut last_volume: Option<usize> = None;
    let mut bridged: Vec<usize> = Vec::new();
    let mut by_head = Vec::new();
    let plain = |e: &Entry| e.stored && !e.encrypted && e.crypt.is_none();
    for &v in order {
        let read = match &reads[v] {
            Ok(read) => read,
            Err(stop) => {
                errors.push((v, stop.clone()));
                if matches!(stop, Stop::Missing(_)) && open.as_ref().is_some_and(|o| plain(&entries[o.entry])) {
                    gaps.push(v);
                } else {
                    gaps.clear();
                    if let Some(o) = open.take() {
                        entries[o.entry].incomplete = true;
                    }
                }
                continue;
            }
        };
        if !gaps.is_empty() {
            let bridgeable = match (&open, last_volume, read.blocks.first()) {
                (Some(o), Some(before), Some(next)) if read.gap.is_none() => {
                    bridge(&mut entries[o.entry], &gaps, before, v, next, reads, sizes)
                }
                _ => false,
            };
            match open.take() {
                Some(o) if bridgeable => {
                    bridged.push(o.entry);
                    open = Some(o);
                }
                Some(o) => entries[o.entry].incomplete = true,
                None => {}
            }
            gaps.clear();
        }
        if let Some(first) = read.gap {
            let placed = open.as_ref().and_then(|o| {
                let e = &entries[o.entry];
                let remaining = e.size.checked_sub(e.packed()).filter(|&r| r > 0 && plain(e))?;
                let data = first.checked_sub(remaining)?;
                MAIN_HEADER.contains(&data.checked_sub(o.header)?).then_some((data, remaining))
            });
            match placed {
                Some((data, len)) => {
                    let o = open.take().expect("placed for the open file");
                    entries[o.entry].runs.push(Run {
                        member: v as u32,
                        offset: data,
                        len,
                        inferred: true,
                    });
                }
                None => by_head.push(v),
            }
        }
        for b in &read.blocks {
            add(&mut entries, &mut open, b, v, read.inferred);
        }
        last_volume = Some(v);
    }
    if !by_head.is_empty() {
        return Err(by_head);
    }
    if let Some(o) = open.take() {
        entries[o.entry].incomplete = true;
    }
    for e in bridged {
        if entries[e].packed() != entries[e].size {
            entries[e].incomplete = true;
        }
    }
    let entries = finish(entries);
    let missing: Vec<usize> = errors.iter().filter(|(_, s)| matches!(s, Stop::Missing(_))).map(|(v, _)| *v).collect();
    let failure = (!errors.is_empty() && !entries.iter().any(|e| e.reason().is_none())).then(|| {
        errors
            .iter()
            .find_map(|(_, s)| matches!(s, Stop::Encrypted | Stop::BadPassword).then(|| crypt_failure(s)))
            .unwrap_or(if missing.is_empty() { Failure::Parse } else { Failure::Missing })
    });
    Ok(Solved {
        entries,
        failure,
        missing,
    })
}

fn add(entries: &mut Vec<Entry>, open: &mut Option<Open>, b: &Block, v: usize, inferred: bool) {
    if b.dir {
        *open = None;
        return;
    }
    if b.continued {
        match open.take() {
            Some(o) if entries[o.entry].name == b.name => {
                entries[o.entry].runs.push(run(v, b, inferred));
                if b.continues {
                    *open = Some(o);
                }
            }
            other => {
                // Its start was in a volume that's gone or unreadable.
                if let Some(o) = other {
                    entries[o.entry].incomplete = true;
                }
                if let Some(known) = entries.iter_mut().find(|e| e.name == b.name) {
                    known.incomplete = true;
                }
            }
        }
        return;
    }
    if let Some(o) = open.take() {
        entries[o.entry].incomplete = true;
    }
    // A file stored again under the same name: the later one stands.
    entries.retain(|e| e.name != b.name);
    let mut e = entry(b, v);
    e.incomplete = false;
    entries.push(e);
    if b.continues {
        *open = Some(Open {
            entry: entries.len() - 1,
            header: b.data - b.at,
        });
    }
}

/// Places the open file's runs in volumes whose headers are gone, like the volumes around
/// them; the file's size checks it afterwards.
fn bridge(file: &mut Entry, gaps: &[usize], before: usize, after: usize, next: &Block, reads: &[Result<Read, Stop>], sizes: &[Option<u64>]) -> bool {
    let Some(last) = file.runs.last().copied() else { return false };
    if !next.continued || next.name != file.name {
        return false;
    }
    let number = |v: usize| reads[v].as_ref().ok().and_then(|r| r.number);
    if let (Some(from), Some(to)) = (number(before), number(after))
        && to.checked_sub(from) != Some(gaps.len() as u32 + 1)
    {
        return false;
    }
    let header = next.data;
    let trailer = if !next.continues {
        sizes[before].and_then(|s| s.checked_sub(last.offset + last.len))
    } else {
        sizes[after].and_then(|s| s.checked_sub(next.data + next.len))
    };
    let Some(trailer) = trailer else { return false };
    let mut runs = Vec::new();
    for &g in gaps {
        let Some(len) = sizes[g].and_then(|s| s.checked_sub(header + trailer)).filter(|&l| l > 0) else {
            return false;
        };
        runs.push(Run {
            member: g as u32,
            offset: header,
            len,
            inferred: true,
        });
    }
    file.runs.extend(runs);
    true
}

/// Stored plaintext sizes follow their runs when a header understated them; an encrypted
/// file whose runs don't make whole CBC blocks for its size can't be decrypted.
fn finish(mut entries: Vec<Entry>) -> Vec<Entry> {
    for e in &mut entries {
        let total = e.packed();
        match &e.crypt {
            Some(Crypt::Rar5 { .. }) => {
                if !(total % 16 == 0 && total >= e.size && total - e.size < 16) {
                    e.crypt = None;
                }
            }
            Some(_) => {}
            None if e.stored && total > e.size && !e.incomplete && !e.encrypted => e.size = total,
            None => {}
        }
    }
    entries
}
