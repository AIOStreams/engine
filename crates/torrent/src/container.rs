const EBML: [u8; 4] = [0x1a, 0x45, 0xdf, 0xa3];
const SEGMENT: u64 = 0x1853_8067;
const INFO: u64 = 0x1549_a966;
const CLUSTER: u64 = 0x1f43_b675;
const TIMESTAMP_SCALE: u64 = 0x2a_d7b1;
const DURATION: u64 = 0x4489;
const MP4_TOP: [&[u8; 4]; 6] = [b"ftyp", b"moov", b"mdat", b"free", b"wide", b"skip"];

pub(crate) enum Runtime {
    Seconds(f64),
    /// In the MP4 box this far into the file, past the bytes given.
    From(u64),
    Unknown,
}

/// How long a file `size` long plays, from its bytes starting `at`.
pub(crate) fn runtime(bytes: &[u8], at: u64, size: u64) -> Runtime {
    if at == 0 && bytes.starts_with(&EBML) {
        return matroska(bytes).map_or(Runtime::Unknown, Runtime::Seconds);
    }
    mp4(bytes, at, size).unwrap_or(Runtime::Unknown)
}

fn matroska(b: &[u8]) -> Option<f64> {
    let mut i = 0;
    while let Some((id, body, len)) = element(b, i) {
        match id {
            SEGMENT => i = body,
            INFO => return info(b.get(body..body.checked_add(usize::try_from(len).ok()?)?)?),
            CLUSTER => return None,
            _ => i = body.checked_add(usize::try_from(len).ok()?)?,
        }
    }
    None
}

fn info(b: &[u8]) -> Option<f64> {
    let (mut scale, mut duration) = (1_000_000.0, None);
    let mut i = 0;
    while let Some((id, body, len)) = element(b, i) {
        let end = body.checked_add(usize::try_from(len).ok()?)?;
        let value = b.get(body..end)?;
        match id {
            TIMESTAMP_SCALE => scale = value.iter().fold(0u64, |v, &x| v << 8 | x as u64) as f64,
            DURATION => {
                duration = match value.len() {
                    4 => Some(f32::from_be_bytes(value.try_into().ok()?) as f64),
                    8 => Some(f64::from_be_bytes(value.try_into().ok()?)),
                    _ => None,
                }
            }
            _ => {}
        }
        i = end;
    }
    duration.map(|d| d * scale / 1e9)
}

fn element(b: &[u8], i: usize) -> Option<(u64, usize, u64)> {
    let (id, j) = vint(b, i, true)?;
    let (len, k) = vint(b, j, false)?;
    Some((id, k, len))
}

/// Ids keep the length bit (`marker`); sizes drop it.
fn vint(b: &[u8], i: usize, marker: bool) -> Option<(u64, usize)> {
    let first = *b.get(i)?;
    let len = first.leading_zeros() as usize + 1;
    let rest = b.get(i + 1..i + len).filter(|_| len <= 8)?;
    let head = if marker { first } else { first & (0xffu32 >> len) as u8 };
    Some((rest.iter().fold(head as u64, |v, &x| v << 8 | x as u64), i + len))
}

fn mp4(b: &[u8], at: u64, size: u64) -> Option<Runtime> {
    let mut i = 0;
    while let Some(h) = b.get(i..).filter(|h| h.len() >= 8) {
        let (len, header) = match u32::from_be_bytes(h[..4].try_into().ok()?) {
            0 => (size.checked_sub(at + i as u64)?, 8),
            1 => (u64::from_be_bytes(h.get(8..16)?.try_into().ok()?), 16),
            n => (n as u64, 8),
        };
        let kind: &[u8; 4] = h[4..8].try_into().ok()?;
        if len < header || (at == 0 && i == 0 && !MP4_TOP.contains(&kind)) || !kind.iter().all(u8::is_ascii_graphic) {
            return None;
        }
        if kind == b"moov" {
            return mvhd(&h[header as usize..]).map(Runtime::Seconds);
        }
        let end = at.checked_add(i as u64)?.checked_add(len)?;
        if end - at >= b.len() as u64 {
            return (end < size).then_some(Runtime::From(end));
        }
        i = (end - at) as usize;
    }
    None
}

fn mvhd(moov: &[u8]) -> Option<f64> {
    let mut i = 0;
    while let Some(h) = moov.get(i..).filter(|h| h.len() >= 8) {
        let len = u32::from_be_bytes(h[..4].try_into().ok()?) as usize;
        if &h[4..8] == b"mvhd" {
            let word = |at: usize, n: usize| Some(h.get(8 + at..8 + at + n)?.iter().fold(0u64, |v, &x| v << 8 | x as u64));
            let (scale, duration) = match h.get(8)? {
                1 => (word(20, 4)?, word(24, 8)?),
                _ => (word(12, 4)?, word(16, 4)?),
            };
            return (scale > 0 && duration > 0 && duration != u32::MAX as u64 && duration != u64::MAX)
                .then(|| duration as f64 / scale as f64);
        }
        if len < 8 {
            return None;
        }
        i += len;
    }
    None
}
