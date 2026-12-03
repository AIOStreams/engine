//! The parts of a media file's container a player can't do without, found from its first
//! bytes: damage there leaves the file unplayable, where elsewhere it costs a glitch.

use crate::ebml::{Vint, read_id, read_size};

const EBML: u32 = 0x1a45_dfa3;
const SEGMENT: u32 = 0x1853_8067;
const SEEK_HEAD: u32 = 0x114d_9b74;
const INFO: u32 = 0x1549_a966;
const TRACKS: u32 = 0x1654_ae6b;
const CLUSTER: u32 = 0x1f43_b675;

/// The byte ranges of a file `size` long that a player needs, from `head`, its first
/// bytes; `None` when its format isn't one known here or the head doesn't reach them.
pub fn critical(head: &[u8], size: u64) -> Option<Vec<(u64, u64)>> {
    if head.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]) {
        return matroska(head);
    }
    if head.get(4..8).is_some_and(|t| matches!(t, b"ftyp" | b"moov" | b"mdat" | b"free" | b"wide" | b"skip")) {
        return mp4(head, size);
    }
    if head.starts_with(b"RIFF") && head.get(8..12) == Some(b"AVI ") {
        return avi(head);
    }
    // Transport and program streams repeat what a player needs every so often.
    if head.first() == Some(&0x47) || head.starts_with(&[0, 0, 1, 0xba]) {
        return Some(Vec::new());
    }
    None
}

/// Matroska: everything up to the end of its Tracks, which a demuxer reads before any
/// frame. Damage after them, in Cues, Attachments or Clusters, a Void can cover.
fn matroska(head: &[u8]) -> Option<Vec<(u64, u64)>> {
    let (mut at, mut end, mut tracks) = (0, 0, false);
    while let Vint::Ok(id, id_len) = read_id(head, at)
        && let Vint::Ok((len, unknown), size_len) = read_size(head, at + id_len)
    {
        let body = (at + id_len + size_len) as u64;
        match id {
            SEGMENT => {
                at = body as usize;
                continue;
            }
            CLUSTER => break,
            _ if unknown => break,
            EBML | SEEK_HEAD | INFO | TRACKS => {
                end = end.max(body + len);
                tracks |= id == TRACKS;
            }
            _ => {}
        }
        at = usize::try_from(body + len).ok()?;
    }
    tracks.then(|| vec![(0, end)])
}

/// MP4: its `ftyp` and `moov` boxes, the tables every frame is found by. A `moov` after
/// the `mdat` lies past the head: from the `mdat`'s end to the file's.
fn mp4(head: &[u8], size: u64) -> Option<Vec<(u64, u64)>> {
    let mut at = 0u64;
    let mut out = Vec::new();
    while let Some(h) = usize::try_from(at).ok().and_then(|i| head.get(i..)).filter(|h| h.len() >= 8) {
        let len = match u32::from_be_bytes([h[0], h[1], h[2], h[3]]) {
            0 => size.checked_sub(at)?,
            1 => u64::from_be_bytes(h.get(8..16)?.try_into().ok()?),
            n => n as u64,
        };
        if len < 8 {
            return None;
        }
        let end = at.checked_add(len)?;
        match &h[4..8] {
            b"ftyp" => out.push((at, end)),
            b"moov" => {
                out.push((at, end));
                return Some(out);
            }
            b"mdat" => {
                out.push((end, size));
                return Some(out);
            }
            _ => {}
        }
        at = end;
    }
    None
}

/// AVI: its headers, up to the `movi` list of frames.
fn avi(head: &[u8]) -> Option<Vec<(u64, u64)>> {
    let mut at = 12;
    while let Some(h) = head.get(at..at + 12) {
        if &h[0..4] == b"LIST" && &h[8..12] == b"movi" {
            return Some(vec![(0, at as u64 + 12)]);
        }
        let len = u32::from_le_bytes([h[4], h[5], h[6], h[7]]) as u64;
        at = usize::try_from(at as u64 + 8 + len + (len & 1)).ok()?;
    }
    None
}
