//! The files a PAR2 set covers, read for a pass: each present slice's bytes in the window
//! folded out of the rows, fetching only the articles the window touches.

use super::{Covered, Job, Lost, RepairError, Stage};
use std::ops::Range;
use usenet::memory::Buffer;
use usenet::par2::Set;
use usenet::par2::repair::Repair;
use usenet::read::Part;

pub(super) struct Reading<'a> {
    job: &'a Job<'a>,
    set: &'a Set,
    covered: &'a [Covered],
}

impl<'a> Reading<'a> {
    pub(super) fn new(job: &'a Job<'a>, set: &'a Set, covered: &'a [Covered]) -> Reading<'a> {
        Reading { job, set, covered }
    }

    /// Folds every present slice's bytes in `window` out of `repair`'s rows, adding to
    /// `lost` what turns out lost. A slice is folded once all its window is in hand, so one
    /// an article turns out lost in never is.
    pub(super) fn fold(&self, repair: &mut Repair<Buffer>, window: Range<u64>, pass: usize, passes: usize, lost: &mut Lost) -> Result<(), RepairError> {
        let (job, release, slice) = (self.job, self.job.release, self.set.slice);
        let total: u64 = self.set.files.iter().map(|f| f.description.length).sum();
        let mut done = pass as u64 * total;
        let mut buf = Vec::with_capacity((window.end - window.start) as usize);
        for c in self.covered {
            let file = &self.set.files[c.set_file];
            let len = file.description.length;
            let segments = release.nzb.files[c.posted as usize].segments.len() as u32;
            let ranges: Vec<Option<(u64, u64)>> = (0..segments).map(|segment| release.range_of(Part { file: c.posted, segment })).collect();
            // Where the window covers whole slices, or articles' places aren't known, all of
            // them; else the ones holding a slice's window.
            let all = (window.start == 0 && window.end == slice) || ranges.iter().any(Option::is_none);
            let touches = |(x, y): (u64, u64)| (x / slice..y.div_ceil(slice)).any(|s| x.max(s * slice + window.start) < y.min(s * slice + window.end));
            let wanted = (0..segments).filter(|&s| all || ranges[s as usize].is_some_and(touches)).collect();
            let (mut at, mut part_len) = (0u64, None);
            let mut gathering: Option<(u64, bool)> = None;
            for item in job.articles(c.posted, wanted) {
                let (segment, article) = item?;
                let part = Part { file: c.posted, segment };
                let (x, y) = match (ranges[segment as usize], &article) {
                    (Some(range), _) => range,
                    (None, Some(a)) => (at, at + a.data.len() as u64),
                    (None, None) if segment + 1 == segments => (at, len),
                    (None, None) => (at, at + part_len.ok_or(RepairError::Mismatch)?),
                };
                if let Some(a) = &article
                    && segment + 1 < segments
                {
                    part_len.get_or_insert(a.data.len() as u64);
                }
                at = y;
                if article.is_none() {
                    lost.add(part, (x, y), file.first, slice);
                }
                for s in x / slice..y.div_ceil(slice) {
                    let end = (s * slice + window.end).min(len);
                    let (lo, hi) = (x.max(s * slice + window.start), y.min(end));
                    if lo >= hi {
                        continue;
                    }
                    let holed = match gathering {
                        Some((at_slice, holed)) if at_slice == s => holed,
                        _ => {
                            buf.clear();
                            false
                        }
                    };
                    let holed = match &article {
                        Some(a) if !holed => {
                            buf.extend_from_slice(&a.data[(lo - x) as usize..(hi - x) as usize]);
                            false
                        }
                        _ => true,
                    };
                    gathering = Some((s, holed));
                    if hi == end {
                        let n = file.first + s as usize;
                        if !holed && !lost.contains(n) {
                            repair.fold(n, 0, &buf);
                        }
                        gathering = None;
                    }
                }
                job.report(Stage::Reading, done + y, total * passes as u64);
            }
            done += len;
        }
        Ok(())
    }
}
