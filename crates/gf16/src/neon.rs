use super::{BLOCK, Coef, HALF};
use std::arch::aarch64::*;

#[target_feature(enable = "neon")]
pub(super) unsafe fn split(src: &[u8], dst: &mut [u8]) {
    for (s, d) in src.as_chunks::<BLOCK>().0.iter().zip(dst.as_chunks_mut::<BLOCK>().0) {
        for q in 0..4 {
            let v = vld2q_u8(s.as_ptr().add(32 * q));
            vst1q_u8(d.as_mut_ptr().add(16 * q), v.0);
            vst1q_u8(d.as_mut_ptr().add(HALF + 16 * q), v.1);
        }
    }
}

#[target_feature(enable = "neon")]
pub(super) unsafe fn join(src: &[u8], dst: &mut [u8]) {
    for (s, d) in src.as_chunks::<BLOCK>().0.iter().zip(dst.as_chunks_mut::<BLOCK>().0) {
        for q in 0..4 {
            let v = uint8x16x2_t(vld1q_u8(s.as_ptr().add(16 * q)), vld1q_u8(s.as_ptr().add(HALF + 16 * q)));
            vst2q_u8(d.as_mut_ptr().add(32 * q), v);
        }
    }
}

#[target_feature(enable = "neon")]
pub(super) unsafe fn shuffle(row: &mut [u8], c: &Coef, src: &[u8]) {
    let t = |b: &[u8; 16]| vld1q_u8(b.as_ptr());
    let t = [t(&c.lo[0]), t(&c.lo[1]), t(&c.lo[2]), t(&c.lo[3]), t(&c.hi[0]), t(&c.hi[1]), t(&c.hi[2]), t(&c.hi[3])];
    let mask = vdupq_n_u8(0x0f);
    for block in (0..src.len()).step_by(BLOCK) {
        for q in 0..4 {
            let (lo_at, hi_at) = (block + 16 * q, block + HALF + 16 * q);
            // `src` is posted bytes: ld2 splits a word's low and high bytes as it loads.
            let uint8x16x2_t(lo, hi) = vld2q_u8(src.as_ptr().add(block + 32 * q));
            let n = [vandq_u8(lo, mask), vshrq_n_u8::<4>(lo), vandq_u8(hi, mask), vshrq_n_u8::<4>(hi)];
            let out_lo = veorq_u8(veorq_u8(vqtbl1q_u8(t[0], n[0]), vqtbl1q_u8(t[1], n[1])), veorq_u8(vqtbl1q_u8(t[2], n[2]), vqtbl1q_u8(t[3], n[3])));
            let out_hi = veorq_u8(veorq_u8(vqtbl1q_u8(t[4], n[0]), vqtbl1q_u8(t[5], n[1])), veorq_u8(vqtbl1q_u8(t[6], n[2]), vqtbl1q_u8(t[7], n[3])));
            let (pl, ph) = (row.as_mut_ptr().add(lo_at), row.as_mut_ptr().add(hi_at));
            vst1q_u8(pl, veorq_u8(vld1q_u8(pl), out_lo));
            vst1q_u8(ph, veorq_u8(vld1q_u8(ph), out_hi));
        }
    }
}