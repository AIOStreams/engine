//! A repair's PAR2 index, and recovery blocks into its rows. The first pass reads volumes
//! through a packet at a time and notes where each block it takes lies; later passes read
//! only their window of those blocks.

use super::{Job, RepairError, Stage, Through};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use usenet::memory::Buffer;
use usenet::par2::repair::Repair;
use usenet::par2::{self, Scanner, Set};
use usenet::read::Part;

/// Longest packet the index is read from: the rest are recovery blocks, passed over.
const INDEX_PACKET: u64 = 64 << 20;

/// The set's description from its PAR2 files, the index first, read until it parses.
pub(super) fn index(job: &Job, par2s: &[u32], volume: &dyn Fn(u32) -> bool) -> Result<Set, RepairError> {
    let nzb = &job.release.nzb;
    let mut order = par2s.to_vec();
    order.sort_by_key(|&i| (volume(i), nzb.files[i as usize].encoded_size));
    for file in order {
        let mut scanner = Scanner::new(u64::MAX);
        let (mut packets, mut through) = (Vec::new(), Through::default());
        let segments = nzb.files[file as usize].segments.len() as u32;
        for item in job.articles(file, (0..segments).collect()) {
            let (segment, article) = item?;
            let bytes = through.bytes(job.release, Part { file, segment }, &article);
            let take = |kind: &[u8], len| !par2::is_recovery(kind) && len <= INDEX_PACKET;
            scanner.push(&bytes, take, |_, _, packet| packets.extend_from_slice(packet));
            if let Some(set) = Set::parse(&packets) {
                return Ok(set);
            }
        }
    }
    Err(RepairError::NoPar2)
}

/// A recovery block taken in the first pass: its exponent, and where its bytes start in
/// its volume.
struct Block {
    exponent: u32,
    file: u32,
    at: u64,
}

pub(super) struct Recovery<'a> {
    job: &'a Job<'a>,
    set: &'a Set,
    volumes: Vec<u32>,
    blocks: Vec<Block>,
    /// Where each article the first pass read of a volume ends.
    ends: HashMap<u32, Vec<u64>>,
}

impl<'a> Recovery<'a> {
    pub(super) fn new(job: &'a Job<'a>, set: &'a Set, volumes: Vec<u32>) -> Recovery<'a> {
        Recovery {
            job,
            set,
            volumes,
            blocks: Vec::new(),
            ends: HashMap::new(),
        }
    }

    /// Fills `repair`'s rows with recovery blocks' bytes in `window`, as many as it has
    /// rows for and the volumes hold.
    pub(super) fn fill(&mut self, repair: &mut Repair<Buffer>, window: Range<u64>, first: bool) -> Result<(), RepairError> {
        match first {
            true => self.read_through(repair, window),
            false => self.read_window(repair, window),
        }
    }

    fn read_through(&mut self, repair: &mut Repair<Buffer>, window: Range<u64>) -> Result<(), RepairError> {
        let (job, nzb) = (self.job, &self.job.release.nzb);
        let packet_len = par2::recovery_len(self.set.slice);
        let (start, end) = (window.start as usize, window.end as usize);
        self.blocks.clear();
        self.ends.clear();
        let mut taken = HashSet::new();
        for &file in &self.volumes {
            if repair.full() {
                break;
            }
            let mut scanner = Scanner::new(packet_len);
            let (mut through, mut ends, mut at) = (Through::default(), Vec::new(), 0u64);
            let segments = nzb.files[file as usize].segments.len() as u32;
            for item in job.articles(file, (0..segments).collect()) {
                let (segment, article) = item?;
                let bytes = through.bytes(job.release, Part { file, segment }, &article);
                let take = |kind: &[u8], len| par2::is_recovery(kind) && len == packet_len;
                scanner.push(&bytes, take, |_, offset, packet| {
                    let (exponent, block) = par2::recovery_block(packet);
                    if !repair.full() && taken.insert(exponent) {
                        repair.add(exponent, &block[start..end]);
                        let at = offset + (packet.len() - block.len()) as u64;
                        self.blocks.push(Block { exponent, file, at });
                    }
                });
                at += bytes.len() as u64;
                ends.push(at);
                job.report(Stage::Recovery, repair.rows() as u64, repair.capacity() as u64);
                if repair.full() {
                    break;
                }
            }
            self.ends.insert(file, ends);
        }
        Ok(())
    }

    fn read_window(&mut self, repair: &mut Repair<Buffer>, window: Range<u64>) -> Result<(), RepairError> {
        let job = self.job;
        let mut bytes = Vec::with_capacity((window.end - window.start) as usize);
        for block in &self.blocks {
            if repair.full() {
                break;
            }
            let ends = &self.ends[&block.file];
            let (from, to) = (block.at + window.start, block.at + window.end);
            let (first, last) = (ends.partition_point(|&e| e <= from), ends.partition_point(|&e| e < to));
            bytes.clear();
            let mut whole = true;
            for item in job.articles(block.file, (first as u32..=last as u32).collect()) {
                let (segment, article) = item?;
                // Lost since the first pass: another block stands in.
                let Some(article) = article else {
                    whole = false;
                    break;
                };
                let begins = segment.checked_sub(1).map_or(0, |s| ends[s as usize]);
                let (lo, hi) = (from.max(begins), to.min(begins + article.data.len() as u64));
                bytes.extend_from_slice(&article.data[(lo - begins) as usize..(hi - begins) as usize]);
            }
            if whole {
                repair.add(block.exponent, &bytes);
            }
            job.report(Stage::Recovery, repair.rows() as u64, repair.capacity() as u64);
        }
        Ok(())
    }
}
