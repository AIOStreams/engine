//! Reading an imported file for a player: its bytes in order from wherever the player
//! asks, fetched ahead as far as the player's own pace justifies. Plain, archived and
//! nested files read alike, through their layout's posted runs. No I/O: the caller fetches
//! what `poll_fetch` asks for and hands the articles to `fetched`.

use crate::archive::crypto::Keys;
use crate::archive::rar::{self, Walk};
use crate::archive::{Crypt, Stop};
use crate::article::{Article, Keep};
use crate::fetch::{FetchError, Priority, Request};
use crate::layout::{Layout, Moves, overlaps};
use crate::nzb::Nzb;
use crate::holes::{Kind, Lost, Run};
use crate::store::{Byte, Grid, Posted, Store, View, ZEROS, view_span};
use serde::{Deserialize, Serialize};
use crate::ids::{IdMap, IdSet};
use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;
use std::task::Poll;

/// Articles fetched ahead before the player has taken any bytes.
const FLOOR: u64 = 4;
/// What is in flight and in hand, as a multiple of the bytes taken since the last seek.
const RAMP: u64 = 4;
/// A volume's start that shows its first block.
const HEAD: u64 = 64 << 10;
const MISPLACED: Stop = Stop::Bad("a volume isn't laid out as the import placed it");

/// Bytes the import placed by the geometry of the volumes around them rather than read
/// from their own volume: none is served before that volume's head shows them there.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Check {
    /// The posted bytes it vouches for.
    pub covers: Layout,
    /// The volume whose head shows them.
    pub volume: Layout,
    pub expect: Expect,
}

/// The first block a checked volume's head must show: a continuation of `name`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Expect {
    pub name: String,
    /// Where its bytes start in the volume, and how many there are.
    pub data: u64,
    pub len: u64,
    /// The volume's ordinal, which RAR 5 heads state.
    pub number: Option<u32>,
}

/// Bytes of the file a check must pass before they are served.
struct Guard {
    start: u64,
    end: u64,
    check: usize,
}

/// What reading an import's files needs: its NZB, the password's keys, and each posted
/// file's article grid as far as the import learned it.
pub struct Release {
    pub nzb: Nzb,
    pub(crate) keys: Keys,
    pub(crate) files: Vec<Posted>,
    /// Articles found missing on every provider.
    pub holes: Vec<Run>,
    /// Volumes found posted under each other's numbers, over the files the import placed.
    pub moves: Moves,
}

/// What a release's files need besides its NZB, kept between runs.
#[derive(Debug, Serialize, Deserialize)]
pub struct Saved {
    pub password: Option<String>,
    grids: Vec<Grid>,
    #[serde(default)]
    pub holes: Vec<Run>,
    #[serde(default)]
    pub moves: Moves,
}

impl Release {
    pub fn keys(&self) -> &Keys {
        &self.keys
    }

    /// A posted file's size, when it is known exactly.
    pub fn known_size(&self, file: u32) -> Option<u64> {
        self.files[file as usize].size()
    }

    /// Where an article's bytes sit in its posted file, as far as the grid tells.
    pub fn range_of(&self, part: Part) -> Option<(u64, u64)> {
        self.files[part.file as usize].range_of(part.segment)
    }

    pub fn segments(&self, file: u32) -> u32 {
        self.files[file as usize].segments
    }

    /// The fetch of article `part` whole, for a read of its file.
    pub fn request(&self, part: Part) -> Request {
        let file = &self.nzb.files[part.file as usize];
        let segment = self.nzb.segments.get(file.segments.start + part.segment as usize);
        Request {
            id: segment.id.to_string(),
            part: segment.number,
            begin: self.files[part.file as usize].begin(part.segment),
            bytes: segment.bytes,
            priority: Priority::High,
            release: Some(self.nzb.hash),
            keep: Keep::All,
            cache: true,
        }
    }

    /// The article holding a file's first byte, which a player asks for first.
    pub fn first_part(&self, layout: &Layout) -> Option<Part> {
        let mut runs = Vec::new();
        posted_runs(layout, 0, 1, &mut runs);
        let &(file, offset, _) = runs.first()?;
        let segment = self.files[file as usize].segment_at(offset);
        Some(Part { file, segment })
    }

    /// Learns a posted file's grid and size from one of its articles, without keeping it.
    pub fn learn(&mut self, part: Part, article: Arc<Article>) {
        let posted = &mut self.files[part.file as usize];
        posted.learn(part.segment, article);
        posted.articles.remove(&part.segment);
    }

    pub fn save(&self) -> Saved {
        Saved {
            password: self.keys.password().map(str::to_string),
            grids: self.files.iter().map(Posted::saved).collect(),
            holes: self.holes.clone(),
            moves: self.moves.clone(),
        }
    }

    /// Gives the NZB back when `saved` is another NZB's.
    pub fn restore(nzb: Nzb, saved: Saved) -> Result<Release, Nzb> {
        let fits = saved.grids.len() == nzb.files.len()
            && saved.grids.iter().zip(&nzb.files).all(|(g, f)| g.segments as usize == f.segments.len());
        if !fits {
            return Err(nzb);
        }
        let files = saved.grids.into_iter().zip(&nzb.files).map(|(grid, file)| Posted::restored(grid, &nzb, file)).collect();
        Ok(Release {
            keys: Keys::new(saved.password.as_deref()),
            files,
            holes: saved.holes,
            moves: saved.moves,
            nzb,
        })
    }
}

/// Bytes of a file being read: a view into an article, bytes assembled for the reader,
/// or zeros where an article is lost.
#[derive(Debug, Clone)]
pub enum Chunk {
    Article(Arc<Article>, Range<usize>),
    Owned(Vec<u8>),
    Zeros(usize),
}

impl Chunk {
    pub fn bytes(&self) -> &[u8] {
        match self {
            Chunk::Article(a, range) => &a.data[range.clone()],
            Chunk::Owned(bytes) => bytes,
            Chunk::Zeros(n) => &ZEROS[..*n],
        }
    }
}

#[derive(Debug)]
pub enum Read {
    Data(Vec<Chunk>),
    /// Nothing in hand yet; the articles are on their way.
    Pending,
    End,
    Failed(Stop),
}

/// One article of a posted file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Part {
    pub file: u32,
    pub segment: u32,
}

/// One request's reads of one file.
pub struct Reader {
    layout: Layout,
    size: u64,
    /// Where the request ends: nothing past it is fetched.
    end: u64,
    store: Store,
    /// Decoded bytes of a typical article of the file.
    article: u64,
    /// Articles in flight at most; as many again may wait in hand, out of order.
    window: u64,
    pos: u64,
    /// Bytes handed out since the last seek.
    consumed: u64,
    share: u64,
    /// Memory the articles in hand take, as the pool counts it.
    held: u64,
    /// Articles the last answer handed out, which its writer holds until it asks again.
    lent: Vec<Part>,
    in_flight: BTreeSet<Part>,
    cancelled: Vec<Part>,
    checks: Vec<Check>,
    passed: Vec<bool>,
    guards: Vec<Guard>,
    /// The checks of a misplaced volume's cycle so far, each slot's head naming the next.
    cycle: Option<Vec<usize>>,
    unplaced: IdSet<usize>,
    moved: Option<Moves>,
    /// Lost articles waiting for the owner to pad or give up on.
    lost: Vec<Lost>,
    /// Articles that timed out everywhere once, with the count of articles received then.
    timed_out: IdMap<Part, u64>,
    received: u64,
}

impl Reader {
    pub fn new(release: &Release, mut layout: Layout, mut checks: Vec<Check>, window: u32) -> Reader {
        if !release.moves.is_empty() {
            move_files(&mut layout, &mut checks, &release.moves);
        }
        let store = Store {
            files: release.files.iter().map(Posted::grid).collect(),
        };
        let mut runs = Vec::new();
        posted_runs(&layout, 0, 1, &mut runs);
        let article = runs
            .first()
            .and_then(|&(file, ..)| {
                let posted = &store.files[file as usize];
                posted.part.or(posted.hint).or_else(|| {
                    let f = &release.nzb.files[file as usize];
                    Some(release.nzb.segments.get(f.segments.start).bytes as u64)
                })
            })
            .unwrap_or(1 << 20)
            .max(1);
        let guards = guards(&layout, &checks);
        Reader {
            passed: vec![false; checks.len()],
            checks,
            guards,
            cycle: None,
            unplaced: IdSet::default(),
            moved: None,
            size: layout.size(),
            end: layout.size(),
            layout,
            store,
            article,
            window: window.max(1) as u64,
            pos: 0,
            consumed: 0,
            share: u64::MAX,
            held: 0,
            lent: Vec::new(),
            in_flight: BTreeSet::new(),
            cancelled: Vec::new(),
            lost: Vec::new(),
            timed_out: IdMap::default(),
            received: 0,
        }
    }

    pub fn passed(&self) -> &[bool] {
        &self.passed
    }

    pub fn take_passed(&mut self, passed: &[bool]) {
        for (mine, theirs) in self.passed.iter_mut().zip(passed) {
            *mine |= *theirs;
        }
    }

    /// Moves it found, over the files it read then.
    pub fn take_moves(&mut self) -> Option<Moves> {
        self.moved.take()
    }

    pub fn move_volumes(&mut self, moves: &Moves) {
        move_files(&mut self.layout, &mut self.checks, moves);
        self.cycle = None;
        self.unplaced.clear();
    }

    /// Ends the request at `end`, so nothing past it is fetched.
    pub fn bound(&mut self, end: u64) {
        self.end = end.min(self.size);
    }

    /// Bounds the read-ahead to `bytes` of memory, its share among the open reads. What
    /// lies past it goes now, farthest first, as a reader no one reads from would keep
    /// it; the nearest article and those lent stay whatever the share.
    pub fn share(&mut self, bytes: u64) {
        self.share = bytes;
        let mut used = self.held + self.in_flight.len() as u64 * self.article;
        for part in self.plan(self.horizon()).into_iter().skip(1).rev().filter(|p| !self.lent.contains(p)) {
            if used <= bytes {
                break;
            }
            if let Some(article) = self.store.files[part.file as usize].articles.remove(&part.segment) {
                let size = article.data.capacity() as u64;
                self.held -= size;
                used -= size;
            } else if self.in_flight.remove(&part) {
                self.cancelled.push(part);
                used -= self.article;
            }
        }
    }

    /// Up to `max` bytes from `offset`, as far as they are in hand.
    pub fn read(&mut self, offset: u64, max: u64, keys: &Keys) -> Read {
        self.lent.clear();
        if offset != self.pos {
            self.seek(offset);
        }
        if self.pos >= self.end {
            // What is still on its way was for bytes no one will ask for.
            self.cancelled.extend(std::mem::take(&mut self.in_flight));
            return Read::End;
        }
        self.follow(keys);
        let mut limit = self.end;
        let ahead = self.pos + self.horizon();
        for g in 0..self.guards.len() {
            let Guard { start, end, check } = self.guards[g];
            if self.passed[check] || end <= self.pos {
                continue;
            }
            let here = start <= self.pos;
            // Made once the read-ahead brings its head, so a misplaced volume moves before the
            // read reaches it.
            if here || start < ahead {
                match self.vouch(check, keys) {
                    Poll::Ready(Ok(())) => continue,
                    Poll::Ready(Err(stop)) if here => return Read::Failed(stop),
                    Poll::Pending if here => return Read::Pending,
                    _ => {}
                }
            }
            limit = limit.min(start);
        }
        match self.store.view(&self.layout, self.pos, max.min(limit - self.pos), keys) {
            Ok(chunks) => {
                let n: u64 = chunks.iter().map(|c| c.bytes().len() as u64).sum();
                self.lent = self.plan(n);
                self.pos += n;
                self.consumed += n;
                Read::Data(chunks)
            }
            Err(Stop::Need(_)) => Read::Pending,
            Err(stop) => Read::Failed(stop),
        }
    }

    /// The articles to fetch now, in order from the position: at most a window of them
    /// in flight, and what is in flight and in hand together bounded by what the request
    /// has taken since its last seek, between a few articles and two windows, and by its
    /// share of memory. The article a read waits for is always fetched, so what is held
    /// can't stall the read. Drops what the read-ahead no longer covers.
    pub fn poll_fetch(&mut self) -> Vec<Part> {
        let plan = self.plan(self.horizon());
        self.keep(&plan);
        let budget = (2 * self.window * self.article).min((FLOOR * self.article).max(RAMP * self.consumed)).min(self.share);
        let mut used = self.held + self.in_flight.len() as u64 * self.article;
        let needed = self.needed();
        let mut out = Vec::new();
        for part in plan {
            let posted = &self.store.files[part.file as usize];
            if posted.articles.contains_key(&part.segment)
                || self.in_flight.contains(&part)
                || posted.failed.contains_key(&part.segment)
                || posted.padded.contains_key(&part.segment)
            {
                continue;
            }
            if Some(part) != needed && (self.in_flight.len() as u64 >= self.window || used >= budget) {
                continue;
            }
            self.in_flight.insert(part);
            used += self.article;
            out.push(part);
        }
        out
    }

    /// Whether the read is well ahead of the player: a window of articles or half its
    /// share in hand, or nothing on its way.
    pub fn ahead(&self) -> bool {
        self.in_flight.is_empty() || self.held >= (self.window * self.article).min(self.share / 2)
    }

    pub fn position(&self) -> u64 {
        self.pos
    }

    /// Bytes handed out since the last seek.
    pub fn consumed(&self) -> u64 {
        self.consumed
    }

    /// Articles on their way, and the most that may be.
    pub fn in_flight(&self) -> (usize, u64) {
        (self.in_flight.len(), self.window)
    }

    /// Bytes in hand in order from the position; a decrypted file's in its cipher bytes.
    pub fn buffered(&self) -> u64 {
        let mut runs = Vec::new();
        posted_runs(&self.layout, self.pos, self.horizon(), &mut runs);
        let mut total = 0;
        for (file, start, len) in runs {
            let posted = &self.store.files[file as usize];
            let end = start + len;
            let mut at = start;
            while at < end {
                let (Byte::Held { to, .. } | Byte::Zeros(to)) = posted.byte(at) else {
                    return total;
                };
                total += to.min(end) - at;
                at = to;
            }
        }
        total
    }

    /// An article no longer wanted after a seek.
    pub fn poll_cancel(&mut self) -> Option<Part> {
        self.cancelled.pop()
    }

    pub fn fetched(&mut self, part: Part, result: Result<Arc<Article>, FetchError>) {
        let wanted = self.in_flight.remove(&part);
        let posted = &mut self.store.files[part.file as usize];
        let (kind, error) = match result {
            Ok(article) => {
                // Its range teaches the grid even when the article is no longer wanted.
                let cost = article.data.capacity() as u64;
                if let Some(old) = posted.articles.get(&part.segment) {
                    self.held -= old.data.capacity() as u64;
                }
                posted.learn(part.segment, article);
                let gaps = posted.find_gaps(part.segment);
                self.held += cost;
                self.received += 1;
                for (segment, from, to) in gaps {
                    if let Some(lost) = self.lost(part.file, segment, Kind::Absent, (from, to)) {
                        self.lost.push(lost);
                    }
                }
                return;
            }
            Err(_) if !wanted => return,
            Err(error @ FetchError::Missing { everywhere: true }) => (Kind::Missing, error),
            Err(error @ FetchError::Undecodable { everywhere: true, .. }) => (Kind::Undecodable, error),
            // A first timeout everywhere is asked again; a second, while other articles
            // keep arriving, means this one won't.
            Err(error @ FetchError::Unavailable { timed_out: true, .. }) => match self.timed_out.get(&part) {
                None => {
                    self.timed_out.insert(part, self.received);
                    return;
                }
                Some(&then) if self.received > then => (Kind::Unreachable, error),
                Some(_) => {
                    posted.failed.insert(part.segment, error);
                    return;
                }
            },
            Err(error) => {
                posted.failed.insert(part.segment, error);
                return;
            }
        };
        posted.failed.insert(part.segment, error);
        if posted.copy_left(part.segment) {
            return;
        }
        match self.lost_at(part, kind) {
            Some(lost) => self.lost.push(lost),
            None => log::debug!("lost article {}:{} can't be placed to pad", part.file, part.segment),
        }
    }

    /// An article lost, to pad or give up on: the owner answers with `pad`, or leaves the
    /// reads that reach it failing.
    pub fn poll_lost(&mut self) -> Option<Lost> {
        self.lost.pop()
    }

    /// Where an article sits, in its posted file and in the file read, to pad it.
    pub fn lost_at(&self, part: Part, kind: Kind) -> Option<Lost> {
        let posted = self.store.files[part.file as usize].range_of(part.segment)?;
        self.lost(part.file, part.segment, kind, posted)
    }

    /// Bytes `posted` of posted file `file` as lost, when the file read has them.
    fn lost(&self, file: u32, segment: u32, kind: Kind, posted: (u64, u64)) -> Option<Lost> {
        let target = target_range(&self.layout, file, posted.0, posted.1)?;
        Some(Lost {
            file,
            segment,
            kind,
            posted,
            target,
        })
    }

    /// Serves lost bytes as zeros.
    pub fn pad(&mut self, lost: &Lost) {
        let posted = &mut self.store.files[lost.file as usize];
        if lost.kind == Kind::Absent {
            if let Some(gap) = posted.gaps.get_mut(&lost.posted.0) {
                gap.padded = true;
            }
            return;
        }
        posted.failed.remove(&lost.segment);
        posted.padded.insert(lost.segment, lost.posted);
        self.in_flight.remove(&Part {
            file: lost.file,
            segment: lost.segment,
        });
    }

    fn seek(&mut self, offset: u64) {
        self.pos = offset;
        self.consumed = 0;
        // Its heads are fetched only while the check it started from is in view.
        self.cycle = None;
        let first: IdSet<Part> = self.plan(FLOOR * self.article).into_iter().collect();
        let stale: Vec<Part> = self.in_flight.iter().filter(|p| !first.contains(p)).copied().collect();
        for part in stale {
            self.in_flight.remove(&part);
            self.cancelled.push(part);
        }
    }

    /// The article a read at the position waits for: the first not in hand of those its
    /// view needs.
    pub fn needed(&self) -> Option<Part> {
        let plan = self.plan(view_span(&self.layout));
        plan.into_iter().find(|p| !self.store.files[p.file as usize].articles.contains_key(&p.segment))
    }

    fn horizon(&self) -> u64 {
        (2 * self.window + 1) * self.article
    }

    /// Drops the articles in hand that neither `plan` covers nor the last answer lent.
    fn keep(&mut self, plan: &[Part]) {
        let keep: IdSet<&Part> = plan.iter().chain(&self.lent).collect();
        let mut dropped = 0;
        for (file, posted) in self.store.files.iter_mut().enumerate() {
            posted.articles.retain(|&segment, a| {
                let stay = keep.contains(&Part { file: file as u32, segment });
                if !stay {
                    dropped += a.data.capacity() as u64;
                }
                stay
            });
        }
        self.held -= dropped;
    }

    /// The articles holding the next `span` bytes from the position, in order, up to
    /// the request's end, then those in hand that placed them. A file whose articles'
    /// lengths are unknown ends the plan at its first guessed article: where the rest lie
    /// depends on what that one shows.
    fn plan(&self, span: u64) -> Vec<Part> {
        let span = span.min(self.end.saturating_sub(self.pos));
        let mut runs = Vec::new();
        // The heads that vouch for placed bytes come before those bytes.
        for g in &self.guards {
            if !self.passed[g.check] && g.start < self.pos + span && g.end > self.pos {
                posted_runs(&self.checks[g.check].volume, 0, HEAD, &mut runs);
                if let Some(&next) = self.cycle.as_ref().filter(|c| c[0] == g.check).and_then(|c| c.last()) {
                    posted_runs(&self.checks[next].volume, 0, HEAD, &mut runs);
                }
            }
        }
        posted_runs(&self.layout, self.pos, span, &mut runs);
        let mut out: Vec<Part> = Vec::new();
        for (file, start, len) in runs {
            let posted = &self.store.files[file as usize];
            let (first, placed) = posted.place(start);
            let blind = posted.part.or(posted.hint).is_none() && !posted.articles.contains_key(&first);
            let last = match blind {
                true => first,
                false => posted.segment_at(start + len.max(1) - 1).max(first),
            };
            for segment in first..=last {
                if segment > first && posted.is_spare(segment) {
                    continue;
                }
                let part = Part { file, segment };
                // Runs in order can meet inside one article.
                if out.last() != Some(&part) {
                    out.push(part);
                }
            }
            // Dropped, they would move the start back, and a narrow plan would fetch and
            // drop them in turn.
            out.extend(placed.filter(|s| !(first..=last).contains(s)).map(|segment| Part { file, segment }));
            if blind {
                break;
            }
        }
        out
    }

    fn vouch(&mut self, check: usize, keys: &Keys) -> Poll<Result<(), Stop>> {
        if self.unplaced.contains(&check) {
            return Poll::Ready(Err(MISPLACED));
        }
        if self.cycle.as_ref().is_some_and(|c| c.contains(&check)) {
            return Poll::Pending;
        }
        match verify(&self.store, &self.checks[check], keys) {
            Ok(Shown::Placed) => {
                self.passed[check] = true;
                Poll::Ready(Ok(()))
            }
            Ok(Shown::Volume(number)) if self.cycle.is_none() => {
                let next = whole_file(&self.checks[check].volume).and(self.slot(&self.checks[check].expect.name, number));
                match next {
                    Some(next) => {
                        self.cycle = Some(vec![check, next]);
                        Poll::Pending
                    }
                    None => {
                        self.unplaced.insert(check);
                        Poll::Ready(Err(MISPLACED))
                    }
                }
            }
            Ok(Shown::Volume(_)) | Err(Stop::Need(_)) => Poll::Pending,
            Err(stop) => Poll::Ready(Err(stop)),
        }
    }

    /// A head naming the first slot closes the cycle: each slot's file moves to the slot its
    /// head names.
    fn follow(&mut self, keys: &Keys) {
        let Some(mut cycle) = self.cycle.take() else { return };
        let (first, last) = (cycle[0], cycle[cycle.len() - 1]);
        let number = match verify(&self.store, &self.checks[last], keys) {
            Ok(Shown::Volume(number)) => number,
            Err(Stop::Need(_)) => {
                self.cycle = Some(cycle);
                return;
            }
            // Two volumes with one number, or a head that isn't the file's.
            _ => {
                self.unplaced.insert(first);
                return;
            }
        };
        if Some(number) == self.checks[first].expect.number {
            let files: Vec<u32> = cycle.iter().filter_map(|&c| whole_file(&self.checks[c].volume)).collect();
            let moves = Moves::new((0..files.len()).map(|i| (files[(i + 1) % files.len()], files[i])));
            self.move_volumes(&moves);
            match &mut self.moved {
                Some(moved) => moved.then(&moves),
                None => self.moved = Some(moves),
            }
            return;
        }
        match self.slot(&self.checks[first].expect.name, number) {
            Some(slot) if !cycle.contains(&slot) => {
                cycle.push(slot);
                self.cycle = Some(cycle);
            }
            _ => {
                self.unplaced.insert(first);
            }
        }
    }

    fn slot(&self, name: &str, number: u32) -> Option<usize> {
        self.checks
            .iter()
            .position(|c| c.expect.number == Some(number) && c.expect.name == name && whole_file(&c.volume).is_some())
    }
}

enum Shown {
    Placed,
    Volume(u32),
}

/// What a checked volume's head shows: the block where the import placed it, or the file's
/// block of the volume with another RAR 5 number.
fn verify(store: &Store, check: &Check, keys: &Keys) -> Result<Shown, Stop> {
    let head = rar::head(&View { store, layout: &check.volume, keys }, Walk::First, keys)?;
    let e = &check.expect;
    let block = head.blocks.first().filter(|b| b.continued && b.name == e.name).ok_or(MISPLACED)?;
    match (e.number, head.number) {
        (Some(want), Some(number)) if number != want => Ok(Shown::Volume(number)),
        (want, number) if block.data == e.data && block.len == e.len && want.is_none_or(|w| number == Some(w)) => Ok(Shown::Placed),
        _ => Err(MISPLACED),
    }
}

fn whole_file(volume: &Layout) -> Option<u32> {
    match volume {
        Layout::Pieces(pieces) if pieces.len() == 1 && pieces[0].offset == 0 => Some(pieces[0].file),
        _ => None,
    }
}

fn move_files(layout: &mut Layout, checks: &mut [Check], moves: &Moves) {
    layout.move_files(moves);
    for c in checks {
        c.covers.move_files(moves);
        c.volume.move_files(moves);
    }
}

/// Where each check's posted bytes sit in the file: over its posted runs, or over a
/// decrypted file's, a cipher block either side.
fn guards(layout: &Layout, checks: &[Check]) -> Vec<Guard> {
    let (pieces, skip, pad) = match layout {
        Layout::Pieces(pieces) => (pieces, 0, 0),
        Layout::Decrypt(d) => match &d.cipher {
            Layout::Pieces(pieces) => {
                let skip = match d.crypt {
                    Crypt::SevenZip { plain_offset, .. } => plain_offset,
                    _ => 0,
                };
                (pieces, skip, 16)
            }
            _ => return Vec::new(),
        },
        Layout::Slice(..) | Layout::Join(_) => return Vec::new(),
    };
    let size = layout.size();
    let mut out = Vec::new();
    for (check, c) in checks.iter().enumerate() {
        let Layout::Pieces(covers) = &c.covers else { continue };
        let mut base = 0;
        for p in pieces {
            for cover in covers.iter().filter(|cover| cover.file == p.file) {
                let from = p.offset.max(cover.offset);
                let to = (p.offset + p.len).min(cover.offset + cover.len);
                if from < to {
                    let start = (base + from - p.offset).saturating_sub(skip + pad);
                    let end = (base + to - p.offset).saturating_sub(skip).saturating_add(pad).min(size);
                    if start < end {
                        out.push(Guard { start, end, check });
                    }
                }
            }
            base += p.len;
        }
    }
    out
}

/// Where bytes `[from, to)` of a posted file land in `layout`, as far as it reads
/// them; for a decrypted file, the plaintext blocks those cipher bytes spoil, which
/// reach one block further.
fn target_range(layout: &Layout, file: u32, from: u64, to: u64) -> Option<(u64, u64)> {
    let place = |pieces: &[crate::layout::Piece], hit: &dyn Fn(&crate::layout::Piece) -> Option<(u64, u64)>| {
        let mut base = 0;
        for p in pieces {
            if let Some((a, b)) = hit(p) {
                let (a, b) = (a.max(p.offset), b.min(p.offset + p.len));
                if a < b {
                    return Some((base + a - p.offset, base + b - p.offset));
                }
            }
            base += p.len;
        }
        None
    };
    match layout {
        Layout::Pieces(pieces) => place(pieces, &|p| (p.file == file).then_some((from, to))),
        Layout::Slice(parent, pieces) => {
            let (a, b) = target_range(parent, file, from, to)?;
            place(pieces, &|_| Some((a, b)))
        }
        Layout::Join(parts) => {
            let mut base = 0;
            for part in parts {
                if let Some((a, b)) = target_range(part, file, from, to) {
                    return Some((base + a, base + b));
                }
                base += part.size();
            }
            None
        }
        Layout::Decrypt(d) => {
            let (a, b) = target_range(&d.cipher, file, from, to)?;
            let skip = match d.crypt {
                Crypt::SevenZip { plain_offset, .. } => plain_offset,
                _ => 0,
            };
            let start = (a / 16 * 16).saturating_sub(skip);
            let end = (b.div_ceil(16) * 16 + 16).saturating_sub(skip).min(d.size);
            (start < end).then_some((start, end))
        }
    }
}

/// The posted byte runs `(file, offset, len)` that bytes `[start, start + len)` of
/// `layout` are read from; for a decrypted file, its cipher blocks and the block before.
fn posted_runs(layout: &Layout, start: u64, len: u64, out: &mut Vec<(u32, u64, u64)>) {
    let end = start.saturating_add(len).min(layout.size());
    if start >= end {
        return;
    }
    match layout {
        Layout::Pieces(pieces) => {
            for (i, from, len) in overlaps(pieces.iter().map(|p| p.len), start, end) {
                out.push((pieces[i].file, pieces[i].offset + from, len));
            }
        }
        Layout::Slice(parent, pieces) => {
            for (i, from, len) in overlaps(pieces.iter().map(|p| p.len), start, end) {
                posted_runs(parent, pieces[i].offset + from, len, out);
            }
        }
        Layout::Join(parts) => {
            for (i, from, len) in overlaps(parts.iter().map(Layout::size), start, end) {
                posted_runs(&parts[i], from, len, out);
            }
        }
        Layout::Decrypt(d) => {
            let skip = match d.crypt {
                Crypt::SevenZip { plain_offset, .. } => plain_offset,
                _ => 0,
            };
            let c0 = (skip + start) / 16 * 16;
            let c1 = ((skip + end).div_ceil(16) * 16).min(d.cipher.size());
            let from = c0.saturating_sub(16);
            posted_runs(&d.cipher, from, c1.saturating_sub(from), out);
        }
    }
}
