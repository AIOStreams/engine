use super::Torrent;
use crate::container::{self, Runtime};
use crate::id::StreamId;
use crate::metainfo::Metainfo;
use std::ops::RangeInclusive;

/// Enough for a Matroska file's Info, or an MP4 box's header and its `mvhd`.
const LOOK: u64 = 64 << 10;
/// Bytes a second a file can play at; outside these, its duration was misread.
const RATES: RangeInclusive<f64> = 8192.0..=(256u64 << 20) as f64;

impl Torrent {
    pub(super) fn time(&mut self, stream: StreamId) {
        let Some(meta) = self.meta.as_ref() else {
            return;
        };
        let Some((f, at)) = self.streams.iter().find(|s| s.id == stream).and_then(|s| Some((s.file?, s.timing?))) else {
            return;
        };
        let Some(bytes) = self.held(meta, f.offset + at, LOOK.min(f.length - at)) else {
            return;
        };
        let runtime = container::runtime(&bytes, at, f.length);
        let Some(s) = self.streams.iter_mut().find(|s| s.id == stream) else {
            return;
        };
        s.timing = None;
        match runtime {
            Runtime::From(next) if next > at => s.timing = Some(next),
            Runtime::Seconds(seconds) if seconds >= 1.0 && RATES.contains(&(f.length as f64 / seconds)) => {
                let rate = (f.length as f64 / seconds) as u64;
                log::debug!("{}: stream {} plays {seconds:.0} s, {rate} B/s", self.hash, stream.0);
                s.opts.bitrate = Some(rate);
                self.wants_dirty = true;
            }
            _ => {}
        }
    }

    fn held(&self, meta: &Metainfo, at: u64, len: u64) -> Option<Vec<u8>> {
        let mut out = Vec::with_capacity(len as usize);
        let (mut pos, end) = (at, at + len);
        while pos < end {
            let piece = meta.piece_at(pos);
            let base = meta.piece_offset(piece);
            let h = self.store.get(piece).filter(|h| h.contains((pos - base) as u32))?;
            let stop = (base + h.end() as u64).min(end);
            let from = (pos - base) as usize - h.start as usize;
            out.extend_from_slice(&h.buf[from..from + (stop - pos) as usize]);
            pos = stop;
        }
        Some(out)
    }
}
