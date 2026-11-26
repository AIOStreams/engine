use super::{BLOCK, Coef, HALF};
use std::arch::x86_64::*;

/// Each 64 bytes: within-lane gathers of even then odd bytes, then the lanes paired up.
#[target_feature(enable = "avx2")]
pub(super) unsafe fn split(src: &[u8], dst: &mut [u8]) {
    let gather = _mm256_setr_epi8(0, 2, 4, 6, 8, 10, 12, 14, 1, 3, 5, 7, 9, 11, 13, 15, 0, 2, 4, 6, 8, 10, 12, 14, 1, 3, 5, 7, 9, 11, 13, 15);
    for (s, d) in src.as_chunks::<BLOCK>().0.iter().zip(dst.as_chunks_mut::<BLOCK>().0) {
        for h in 0..2 {
            let a = _mm256_loadu_si256(s.as_ptr().add(64 * h).cast());
            let b = _mm256_loadu_si256(s.as_ptr().add(64 * h + 32).cast());
            let a = _mm256_permute4x64_epi64::<0b11_01_10_00>(_mm256_shuffle_epi8(a, gather));
            let b = _mm256_permute4x64_epi64::<0b11_01_10_00>(_mm256_shuffle_epi8(b, gather));
            _mm256_storeu_si256(d.as_mut_ptr().add(32 * h).cast(), _mm256_permute2x128_si256::<0x20>(a, b));
            _mm256_storeu_si256(d.as_mut_ptr().add(HALF + 32 * h).cast(), _mm256_permute2x128_si256::<0x31>(a, b));
        }
    }
}

#[target_feature(enable = "avx2")]
pub(super) unsafe fn join(src: &[u8], dst: &mut [u8]) {
    for (s, d) in src.as_chunks::<BLOCK>().0.iter().zip(dst.as_chunks_mut::<BLOCK>().0) {
        for h in 0..2 {
            let lo = _mm256_loadu_si256(s.as_ptr().add(32 * h).cast());
            let hi = _mm256_loadu_si256(s.as_ptr().add(HALF + 32 * h).cast());
            let (a, b) = (_mm256_unpacklo_epi8(lo, hi), _mm256_unpackhi_epi8(lo, hi));
            _mm256_storeu_si256(d.as_mut_ptr().add(64 * h).cast(), _mm256_permute2x128_si256::<0x20>(a, b));
            _mm256_storeu_si256(d.as_mut_ptr().add(64 * h + 32).cast(), _mm256_permute2x128_si256::<0x31>(a, b));
        }
    }
}

#[target_feature(enable = "avx2")]
pub(super) unsafe fn shuffle(row: &mut [u8], c: &Coef, src: &[u8]) {
    let t = |b: &[u8; 16]| _mm256_broadcastsi128_si256(_mm_loadu_si128(b.as_ptr().cast()));
    let t = [t(&c.lo[0]), t(&c.lo[1]), t(&c.lo[2]), t(&c.lo[3]), t(&c.hi[0]), t(&c.hi[1]), t(&c.hi[2]), t(&c.hi[3])];
    let mask = _mm256_set1_epi8(0x0f);
    for (block, h) in (0..src.len()).step_by(BLOCK).flat_map(|b| [(b, 0), (b, 1)]) {
        let (lo_at, hi_at) = (block + 32 * h, block + HALF + 32 * h);
        let lo = _mm256_loadu_si256(src.as_ptr().add(lo_at).cast());
        let hi = _mm256_loadu_si256(src.as_ptr().add(hi_at).cast());
        let n = [
            _mm256_and_si256(lo, mask),
            _mm256_and_si256(_mm256_srli_epi16::<4>(lo), mask),
            _mm256_and_si256(hi, mask),
            _mm256_and_si256(_mm256_srli_epi16::<4>(hi), mask),
        ];
        let out_lo = _mm256_xor_si256(
            _mm256_xor_si256(_mm256_shuffle_epi8(t[0], n[0]), _mm256_shuffle_epi8(t[1], n[1])),
            _mm256_xor_si256(_mm256_shuffle_epi8(t[2], n[2]), _mm256_shuffle_epi8(t[3], n[3])),
        );
        let out_hi = _mm256_xor_si256(
            _mm256_xor_si256(_mm256_shuffle_epi8(t[4], n[0]), _mm256_shuffle_epi8(t[5], n[1])),
            _mm256_xor_si256(_mm256_shuffle_epi8(t[6], n[2]), _mm256_shuffle_epi8(t[7], n[3])),
        );
        let (pl, ph) = (row.as_mut_ptr().add(lo_at), row.as_mut_ptr().add(hi_at));
        _mm256_storeu_si256(pl.cast(), _mm256_xor_si256(_mm256_loadu_si256(pl.cast()), out_lo));
        _mm256_storeu_si256(ph.cast(), _mm256_xor_si256(_mm256_loadu_si256(ph.cast()), out_hi));
    }
}

#[target_feature(enable = "avx2,gfni")]
pub(super) unsafe fn affine(row: &mut [u8], c: &Coef, src: &[u8]) {
    let m = c.affine.map(|m| _mm256_set1_epi64x(m as i64));
    for (block, h) in (0..src.len()).step_by(BLOCK).flat_map(|b| [(b, 0), (b, 1)]) {
        let (lo_at, hi_at) = (block + 32 * h, block + HALF + 32 * h);
        let lo = _mm256_loadu_si256(src.as_ptr().add(lo_at).cast());
        let hi = _mm256_loadu_si256(src.as_ptr().add(hi_at).cast());
        let out_lo = _mm256_xor_si256(_mm256_gf2p8affine_epi64_epi8::<0>(lo, m[0]), _mm256_gf2p8affine_epi64_epi8::<0>(hi, m[1]));
        let out_hi = _mm256_xor_si256(_mm256_gf2p8affine_epi64_epi8::<0>(lo, m[2]), _mm256_gf2p8affine_epi64_epi8::<0>(hi, m[3]));
        let (pl, ph) = (row.as_mut_ptr().add(lo_at), row.as_mut_ptr().add(hi_at));
        _mm256_storeu_si256(pl.cast(), _mm256_xor_si256(_mm256_loadu_si256(pl.cast()), out_lo));
        _mm256_storeu_si256(ph.cast(), _mm256_xor_si256(_mm256_loadu_si256(ph.cast()), out_hi));
    }
}

#[target_feature(enable = "avx512f,avx512bw,gfni")]
pub(super) unsafe fn affine512(row: &mut [u8], c: &Coef, src: &[u8]) {
    let m = c.affine.map(|m| _mm512_set1_epi64(m as i64));
    for block in (0..src.len()).step_by(BLOCK) {
        let lo = _mm512_loadu_si512(src.as_ptr().add(block).cast());
        let hi = _mm512_loadu_si512(src.as_ptr().add(block + HALF).cast());
        let (pl, ph) = (row.as_mut_ptr().add(block), row.as_mut_ptr().add(block + HALF));
        // 0x96: a ^ b ^ c.
        let out_lo = _mm512_ternarylogic_epi64::<0x96>(_mm512_loadu_si512(pl.cast()), _mm512_gf2p8affine_epi64_epi8::<0>(lo, m[0]), _mm512_gf2p8affine_epi64_epi8::<0>(hi, m[1]));
        let out_hi = _mm512_ternarylogic_epi64::<0x96>(_mm512_loadu_si512(ph.cast()), _mm512_gf2p8affine_epi64_epi8::<0>(lo, m[2]), _mm512_gf2p8affine_epi64_epi8::<0>(hi, m[3]));
        _mm512_storeu_si512(pl.cast(), out_lo);
        _mm512_storeu_si512(ph.cast(), out_hi);
    }
}