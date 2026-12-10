//! Articles in hand, and posted files' bytes as far as they go: each read either returns
//! the bytes or names the range still to fetch. Imports and readers both read through it.

use crate::archive::crypto::{Keys, decrypt_cbc};
use crate::archive::{Crypt, Need, Source, Stop};
use crate::article::Article;
use crate::fetch::FetchError;
use crate::layout::{Decrypt, Layout};
use crate::nzb::{File, Nzb};
use crate::read::Chunk;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

/// The most a view of a slice or a decrypted file assembles at once.
const ASSEMBLED: u64 = 256 << 10;

/// How far from a position a view reaches: one byte of posted runs, the window a slice
/// or a decrypted file assembles.
pub(crate) fn view_span(layout: &Layout) -> u64 {
    match layout {
        Layout::Pieces(_) => 1,
        _ => ASSEMBLED,
    }
}

/// What is known of one posted file.
#[derive(Debug, Default)]
pub(crate) struct Posted {
    pub segments: u32,
    /// Each article's part number, when the NZB's aren't 1 to `segments`: a part listed
    /// twice, or missing.
    numbers: Option<Arc<[u32]>>,
    pub articles: BTreeMap<u32, Arc<Article>>,
    pub failed: BTreeMap<u32, FetchError>,
    /// Exact, from the last article or a PAR2 index.
    pub size: Option<u64>,
    /// The yEnc header's size, when it fits the article grid.
    pub claim: Option<u64>,
    /// Decoded bytes per article, all but the last.
    pub part: Option<u64>,
    /// A sibling's part length, a guess until an article of this file shows its own.
    pub hint: Option<u64>,
    pub yenc_name: Option<String>,
    /// Lost articles served as zeros, with the bytes each covers.
    pub padded: BTreeMap<u32, (u64, u64)>,
    /// By where they start.
    pub gaps: BTreeMap<u64, Gap>,
}

/// Bytes between two articles that don't meet, which no article holds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Gap {
    pub to: u64,
    pub padded: bool,
}

/// What a byte of a posted file is, as far as is known.
pub(crate) enum Byte<'a> {
    /// In an article in hand, which holds the bytes from `from` to `to`.
    Held { article: &'a Arc<Article>, from: u64, to: u64 },
    /// Padded with zeros up to `to`.
    Zeros(u64),
    Lost,
    /// Not in hand yet.
    Wanted,
}

/// What padded bytes are served from.
pub(crate) static ZEROS: [u8; 64 << 10] = [0; 64 << 10];

/// What `Posted` learned of a file's articles, kept between runs.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Grid {
    pub segments: u32,
    size: Option<u64>,
    claim: Option<u64>,
    part: Option<u64>,
    hint: Option<u64>,
}

impl Posted {
    pub fn new(nzb: &Nzb, file: &File) -> Posted {
        Posted {
            segments: file.segments.len() as u32,
            numbers: numbering(nzb, file),
            ..Posted::default()
        }
    }

    pub fn size(&self) -> Option<u64> {
        self.size.or(self.claim)
    }

    fn number(&self, segment: u32) -> u32 {
        self.numbers.as_ref().map_or(segment + 1, |n| n[segment as usize])
    }

    /// The parts the file spans, by its last article's number.
    pub fn parts(&self) -> u32 {
        self.numbers.as_ref().and_then(|n| n.last().copied()).unwrap_or(self.segments)
    }

    fn is_last(&self, segment: u32) -> bool {
        self.number(segment) == self.parts()
    }

    /// Where article `segment` starts, once an article showed the part length.
    pub fn begin(&self, segment: u32) -> Option<u64> {
        self.part.map(|len| u64::from(self.number(segment) - 1) * len)
    }

    /// The article for part `number`: its first copy not known to be lost, else its last.
    fn copy_of(&self, number: u32) -> u32 {
        let first = match &self.numbers {
            Some(n) => n.partition_point(|&x| x < number) as u32,
            None => number.saturating_sub(1),
        };
        let mut s = first.min(self.segments - 1);
        while self.failed.contains_key(&s) && s + 1 < self.segments && self.number(s + 1) == self.number(s) {
            s += 1;
        }
        s
    }

    pub fn copy_left(&self, segment: u32) -> bool {
        let n = self.number(segment);
        let before = (0..segment).rev().take_while(|&s| self.number(s) == n);
        let after = (segment + 1..self.segments).take_while(|&s| self.number(s) == n);
        before.chain(after).any(|s| !self.failed.contains_key(&s) && !self.padded.contains_key(&s))
    }

    /// A later copy of a part whose earlier copy may still serve.
    pub fn is_spare(&self, segment: u32) -> bool {
        segment > 0 && self.number(segment) == self.number(segment - 1) && !self.failed.contains_key(&(segment - 1))
    }

    /// The file's first bytes, when its first article is in hand from its start.
    pub fn head(&self) -> Option<&[u8]> {
        self.articles.get(&0).filter(|a| a.skip == 0).map(|a| &a.data[..])
    }

    /// The grid and size learned, without the articles.
    pub fn grid(&self) -> Posted {
        Posted {
            numbers: self.numbers.clone(),
            ..Posted::from_saved(self.saved())
        }
    }

    pub fn saved(&self) -> Grid {
        Grid {
            segments: self.segments,
            size: self.size,
            claim: self.claim,
            part: self.part,
            hint: self.hint,
        }
    }

    pub fn restored(grid: Grid, nzb: &Nzb, file: &File) -> Posted {
        Posted {
            numbers: numbering(nzb, file),
            ..Posted::from_saved(grid)
        }
    }

    fn from_saved(grid: Grid) -> Posted {
        Posted {
            segments: grid.segments,
            size: grid.size,
            claim: grid.claim,
            part: grid.part,
            hint: grid.hint,
            ..Posted::default()
        }
    }

    pub fn learn(&mut self, segment: u32, article: Arc<Article>) {
        let last = self.is_last(segment);
        match article.range {
            Some((from, to)) => {
                let before = u64::from(self.number(segment) - 1);
                if !last && self.part.is_none() {
                    self.part = Some(to - from);
                } else if last && before > 0 && self.part.is_none() && from % before == 0 {
                    self.part = Some(from / before);
                }
                if last {
                    self.size = Some(to);
                }
            }
            None if self.segments == 1 => self.size = Some(article.size),
            None => {}
        }
        if let Some(claim) = article.begin.size
            && self.claim.is_none()
            && self.plausible(claim, &article)
        {
            self.claim = Some(claim);
        }
        if self.yenc_name.is_none() {
            self.yenc_name = article.begin.name.clone().filter(|n| !n.trim().is_empty());
        }
        self.failed.remove(&segment);
        self.articles.insert(segment, article);
    }

    /// A claimed size fits when every article but the last is one part long.
    fn plausible(&self, claim: u64, article: &Article) -> bool {
        let n = u64::from(self.parts());
        match self.part {
            _ if n == 1 => article.range.is_none_or(|(from, to)| from == 0 && to == claim) && article.size == claim,
            Some(part) => claim > (n - 1) * part && claim <= n * part,
            None => false,
        }
    }

    /// An article's bytes in the file, where the grid places them.
    pub fn range_of(&self, segment: u32) -> Option<(u64, u64)> {
        if let Some(a) = self.articles.get(&segment) {
            return Some(a.range.unwrap_or((0, a.size)));
        }
        let part = self.part.or(self.hint).filter(|&p| p > 0)?;
        let from = u64::from(self.number(segment) - 1) * part;
        let to = match self.is_last(segment) {
            true => self.size()?,
            false => from + part,
        };
        (from < to).then_some((from, to))
    }

    /// The segment holding byte `at`: one in hand that covers it, else where the grid
    /// puts it.
    pub fn segment_at(&self, at: u64) -> u32 {
        for (&segment, a) in &self.articles {
            let (from, to) = a.range.unwrap_or((0, a.size));
            if from <= at && at < to {
                return segment;
            }
        }
        let before = match (self.part.or(self.hint), self.size()) {
            (Some(part), _) if part > 0 => at / part,
            // No grid yet: the file spread evenly over its parts.
            (_, Some(size)) if size > 0 => (at as u128 * u128::from(self.parts()) / size as u128) as u64,
            _ => 0,
        };
        let guess = self.copy_of(u32::try_from(before).unwrap_or(u32::MAX).saturating_add(1));
        // A post whose parts aren't one length: step from the guess toward the byte. Turning
        // back means no article holds it; reading resumes at the later of the two.
        let mut s = guess;
        let mut up = None;
        while let Some(a) = self.articles.get(&s) {
            let (from, to) = a.range.unwrap_or((0, a.size));
            let step = if at < from && s > 0 {
                false
            } else if at >= to && s + 1 < self.segments {
                true
            } else {
                break;
            };
            if up.is_some_and(|was| was != step) {
                return s + u32::from(step);
            }
            up = Some(step);
            s = if step { s + 1 } else { s - 1 };
        }
        s
    }

    pub fn byte(&self, at: u64) -> Byte<'_> {
        let segment = self.segment_at(at);
        if let Some(&(from, to)) = self.padded.get(&segment)
            && at >= from
            && at < to
        {
            return Byte::Zeros(to);
        }
        if let Some(article) = self.articles.get(&segment) {
            let from = article.range.map_or(0, |r| r.0) + article.skip;
            let to = from + article.data.len() as u64;
            if at >= from && at < to {
                return Byte::Held { article, from, to };
            }
        }
        if let Some((_, gap)) = self.gaps.range(..=at).next_back().filter(|(_, g)| at < g.to) {
            return if gap.padded { Byte::Zeros(gap.to) } else { Byte::Lost };
        }
        match self.failed.contains_key(&segment) {
            true => Byte::Lost,
            false => Byte::Wanted,
        }
    }

    /// Records the gaps between article `segment` and those beside it in hand; the new
    /// ones, each with the segment that follows it.
    pub fn find_gaps(&mut self, segment: u32) -> Vec<(u32, u64, u64)> {
        let range = |s: u32| self.articles.get(&s).and_then(|a| a.range);
        let mut found = Vec::new();
        if let Some((from, to)) = range(segment) {
            if let Some((_, end)) = segment.checked_sub(1).and_then(range)
                && end < from
            {
                found.push((segment, end, from));
            }
            if let Some((start, _)) = range(segment + 1)
                && to < start
            {
                found.push((segment + 1, to, start));
            }
        }
        found.retain(|&(_, from, to)| match self.gaps.entry(from) {
            Entry::Vacant(gap) => {
                gap.insert(Gap { to, padded: false });
                true
            }
            Entry::Occupied(_) => false,
        });
        found
    }

    fn read(&self, file: u32, start: u64, len: u64) -> Result<Cow<'_, [u8]>, Stop> {
        let end = match self.size() {
            Some(size) => start.saturating_add(len).min(size),
            None => start.saturating_add(len),
        };
        if start >= end {
            return Ok(Cow::Borrowed(&[]));
        }
        let mut parts: Vec<&[u8]> = Vec::new();
        let mut at = start;
        while at < end {
            let need = Need {
                file,
                start: at,
                len: end - at,
            };
            match self.byte(at) {
                Byte::Held { article, from, to } => {
                    let to = end.min(to);
                    parts.push(&article.data[(at - from) as usize..(to - from) as usize]);
                    at = to;
                }
                Byte::Zeros(to) => {
                    let to = end.min(to);
                    while at < to {
                        let n = (to - at).min(ZEROS.len() as u64);
                        parts.push(&ZEROS[..n as usize]);
                        at += n;
                    }
                }
                Byte::Lost => return Err(Stop::Missing(need)),
                Byte::Wanted => return Err(Stop::Need(need)),
            }
        }
        Ok(match parts.as_slice() {
            [one] => Cow::Borrowed(one),
            many => Cow::Owned(many.concat()),
        })
    }
}

#[derive(Debug, Default)]
pub(crate) struct Store {
    pub files: Vec<Posted>,
}

impl Store {
    pub fn read_posted(&self, file: u32, start: u64, len: u64) -> Result<Cow<'_, [u8]>, Stop> {
        self.files[file as usize].read(file, start, len)
    }

    pub fn read(&self, layout: &Layout, start: u64, len: u64, keys: &Keys) -> Result<Cow<'_, [u8]>, Stop> {
        let size = layout.size();
        let end = start.saturating_add(len).min(size);
        if start >= end {
            return Ok(Cow::Borrowed(&[]));
        }
        match layout {
            Layout::Pieces(pieces) => {
                let mut out: Vec<Cow<[u8]>> = Vec::new();
                let mut base = 0;
                for p in pieces {
                    let p_end = base + p.len;
                    if start < p_end && end > base {
                        let from = start.max(base);
                        let to = end.min(p_end);
                        out.push(self.read_posted(p.file, p.offset + from - base, to - from)?);
                    }
                    base = p_end;
                    if base >= end {
                        break;
                    }
                }
                Ok(join(out))
            }
            Layout::Slice(parent, pieces) => {
                let mut out: Vec<Cow<[u8]>> = Vec::new();
                let mut base = 0;
                for p in pieces {
                    let p_end = base + p.len;
                    if start < p_end && end > base {
                        let from = start.max(base);
                        let to = end.min(p_end);
                        out.push(self.read(parent, p.offset + from - base, to - from, keys)?);
                    }
                    base = p_end;
                    if base >= end {
                        break;
                    }
                }
                Ok(join(out))
            }
            Layout::Decrypt(d) => self.read_decrypted(d, start, end - start, keys).map(Cow::Owned),
        }
    }

    /// Up to `max` bytes of `layout` from `start`, as far as they are in hand without a
    /// gap: views of the articles for posted runs, assembled bytes for slices and
    /// decryption. Names what to fetch when not even the first byte is in hand.
    pub fn view(&self, layout: &Layout, start: u64, max: u64, keys: &Keys) -> Result<Vec<Chunk>, Stop> {
        let end = start.saturating_add(max).min(layout.size());
        if start >= end {
            return Ok(Vec::new());
        }
        let Layout::Pieces(pieces) = layout else {
            // What is in hand goes out without waiting for the rest of the window.
            let mut len = (end - start).min(ASSEMBLED);
            loop {
                match self.read(layout, start, len, keys) {
                    Ok(bytes) => return Ok(vec![Chunk::Owned(bytes.into_owned())]),
                    Err(Stop::Need(_)) if len > 1 => len /= 2,
                    Err(stop) => return Err(stop),
                }
            }
        };
        let mut out = Vec::new();
        let mut at = start;
        let mut base = 0;
        'pieces: for p in pieces {
            let p_end = base + p.len;
            if at < p_end {
                let posted = &self.files[p.file as usize];
                let mut q = p.offset + (at - base);
                let q_end = p.offset + (end.min(p_end) - base);
                while q < q_end {
                    match posted.byte(q) {
                        Byte::Held { article, from, to } => {
                            let to = q_end.min(to);
                            out.push(Chunk::Article(article.clone(), (q - from) as usize..(to - from) as usize));
                            at += to - q;
                            q = to;
                        }
                        Byte::Zeros(to) => {
                            let to = q_end.min(to);
                            while q < to {
                                let n = (to - q).min(ZEROS.len() as u64);
                                out.push(Chunk::Zeros(n as usize));
                                at += n;
                                q += n;
                            }
                        }
                        Byte::Lost | Byte::Wanted => break 'pieces,
                    }
                }
            }
            base = p_end;
            if at >= end {
                break;
            }
        }
        if out.is_empty() {
            // The read names the range to fetch, or that it is gone.
            self.read(layout, start, 1, keys)?;
        }
        Ok(out)
    }

    /// Plaintext from a CBC stream: each 16-byte block decrypts with the one before it as
    /// its IV, so any range reads from one block earlier.
    fn read_decrypted(&self, d: &Decrypt, start: u64, len: u64, keys: &Keys) -> Result<Vec<u8>, Stop> {
        let (key, iv, skip): (Vec<u8>, [u8; 16], u64) = match &d.crypt {
            Crypt::Rar5 { kdf_log2, salt, iv, check } => {
                let k = keys.rar5(salt, *kdf_log2)?;
                if check.is_some_and(|c| c != k.check) {
                    return Err(Stop::BadPassword);
                }
                (k.key.to_vec(), *iv, 0)
            }
            Crypt::Rar4 { salt } => {
                let (key, iv) = keys.rar4(salt)?;
                (key.to_vec(), iv, 0)
            }
            Crypt::SevenZip { cycles, salt, iv, plain_offset } => (keys.sevenzip(salt, *cycles)?.to_vec(), *iv, *plain_offset),
        };
        let cipher_len = d.cipher.size();
        let p0 = skip + start;
        let p1 = skip + start + len;
        let c0 = p0 / 16 * 16;
        let c1 = p1.div_ceil(16) * 16;
        if c1 > cipher_len {
            return Err(Stop::Bad("encrypted file runs past its data"));
        }
        let (iv, from) = if c0 == 0 {
            (iv, 0)
        } else {
            let prev = self.read(&d.cipher, c0 - 16, 16, keys)?;
            (prev.as_ref().try_into().map_err(|_| Stop::Bad("short cipher block"))?, c0)
        };
        let mut bytes = self.read(&d.cipher, from, c1 - from, keys)?.into_owned();
        decrypt_cbc(&key, &iv, &mut bytes);
        Ok(bytes[(p0 - c0) as usize..(p1 - c0) as usize].to_vec())
    }
}

fn numbering(nzb: &Nzb, file: &File) -> Option<Arc<[u32]>> {
    let numbers: Vec<u32> = nzb.segments_of(file).map(|s| s.number).collect();
    let plain = numbers.iter().zip(1..).all(|(&n, i)| n == i);
    (!plain).then(|| numbers.into())
}

fn join(parts: Vec<Cow<'_, [u8]>>) -> Cow<'_, [u8]> {
    if parts.len() == 1 {
        return parts.into_iter().next().expect("one part");
    }
    Cow::Owned(parts.iter().flat_map(|p| p.iter().copied()).collect())
}

/// A posted file as a source.
pub(crate) struct PostedView<'a> {
    pub store: &'a Store,
    pub file: u32,
}

impl Source for PostedView<'_> {
    fn size(&self) -> Option<u64> {
        self.store.files[self.file as usize].size()
    }

    fn read(&self, start: u64, len: u64) -> Result<Cow<'_, [u8]>, Stop> {
        self.store.read_posted(self.file, start, len)
    }
}

/// A layout as a source.
pub(crate) struct View<'a> {
    pub store: &'a Store,
    pub layout: &'a Layout,
    pub keys: &'a Keys,
}

impl Source for View<'_> {
    fn size(&self) -> Option<u64> {
        Some(self.layout.size())
    }

    fn read(&self, start: u64, len: u64) -> Result<Cow<'_, [u8]>, Stop> {
        self.store.read(self.layout, start, len, self.keys)
    }
}
