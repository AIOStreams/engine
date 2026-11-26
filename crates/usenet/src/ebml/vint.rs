//! EBML's variable-length ids and sizes, and Void headers.

use super::*;

pub(super) fn descends(id: u32) -> bool {
    matches!(id, SEGMENT | CLUSTER | BLOCK_GROUP)
}

pub(crate) enum Vint<T> {
    Ok(T, usize),
    Short,
    Bad,
}

pub(super) fn vint_len(first: u8, max: usize) -> Option<usize> {
    let len = first.leading_zeros() as usize + 1;
    (len <= max).then_some(len)
}

/// An element id, its length marker kept (a Cluster reads 0x1f43b675).
pub(crate) fn read_id(buf: &[u8], pos: usize) -> Vint<u32> {
    let Some(&first) = buf.get(pos) else { return Vint::Short };
    let Some(len) = vint_len(first, 4) else { return Vint::Bad };
    let Some(bytes) = buf.get(pos..pos + len) else { return Vint::Short };
    Vint::Ok(bytes.iter().fold(0, |id, &b| id << 8 | b as u32), len)
}

/// An element size without its marker, and whether it is the reserved "unknown".
pub(crate) fn read_size(buf: &[u8], pos: usize) -> Vint<(u64, bool)> {
    let Some(&first) = buf.get(pos) else { return Vint::Short };
    let Some(len) = vint_len(first, 8) else { return Vint::Bad };
    let Some(bytes) = buf.get(pos..pos + len) else { return Vint::Short };
    let mask = 0xffu8.checked_shr(len as u32).unwrap_or(0);
    let mut size = (first & mask) as u64;
    let mut ones = first & mask == mask;
    for &b in &bytes[1..] {
        size = size << 8 | b as u64;
        ones &= b == 0xff;
    }
    Vint::Ok((size, ones), len)
}

/// A Void header whose element, header and payload, spans exactly `span` bytes.
pub(super) fn void_header(span: u64) -> Option<Vec<u8>> {
    (1..=8u32).find_map(|len| {
        let payload = span.checked_sub(1 + len as u64)?;
        // All ones means "unknown size".
        (payload < (1u64 << (7 * len)) - 1).then(|| {
            let mut out = vec![VOID];
            out.extend_from_slice(&payload.to_be_bytes()[8 - len as usize..]);
            out[1] |= 0x80 >> (len - 1);
            out
        })
    })
}

