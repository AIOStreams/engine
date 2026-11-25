use super::super::tables::{Row, SSE};
use super::super::{Simd, Sink, fix_eq_mask, next_mask_at, next_mask_tail};
use std::arch::x86_64::*;

/// 32 bytes a step. `LEVEL` 0 is SSE2, 1 adds SSSE3, 2 adds SSE4.1 and POPCNT.
pub(crate) struct Sse<const LEVEL: u8>;

#[inline(always)]
unsafe fn ld(p: *const u8) -> __m128i {
    _mm_loadu_si128(p.cast())
}

#[inline(always)]
unsafe fn st(p: *mut u8, v: __m128i) {
    _mm_storeu_si128(p.cast(), v)
}

#[inline(always)]
unsafe fn c(b: u8) -> __m128i {
    _mm_set1_epi8(b as i8)
}

#[inline(always)]
unsafe fn eq(a: __m128i, b: __m128i) -> __m128i {
    _mm_cmpeq_epi8(a, b)
}

#[inline(always)]
unsafe fn and(a: __m128i, b: __m128i) -> __m128i {
    _mm_and_si128(a, b)
}

#[inline(always)]
unsafe fn or(a: __m128i, b: __m128i) -> __m128i {
    _mm_or_si128(a, b)
}

#[inline(always)]
unsafe fn add(a: __m128i, b: __m128i) -> __m128i {
    _mm_add_epi8(a, b)
}

#[inline(always)]
unsafe fn bits(a: __m128i) -> u32 {
    _mm_movemask_epi8(a) as u32
}

#[inline(always)]
unsafe fn bytes(b: [u8; 16]) -> __m128i {
    std::mem::transmute(b)
}

/// Drops the bytes marked in `mask`, highest first, without PSHUFB.
#[inline(always)]
unsafe fn compact_sse2(mut mask: u32, mut data: __m128i) -> __m128i {
    while mask != 0 {
        let bit = 31 - mask.leading_zeros();
        mask ^= 1 << bit;
        let keep = ld(SSE.unshuf[bit as usize].0.as_ptr());
        data = or(and(keep, data), _mm_andnot_si128(keep, _mm_srli_si128::<1>(data)));
    }
    data
}

#[inline(always)]
fn kept(mask: u32) -> usize {
    SSE.bits_inv[(mask & 0xff) as usize] as usize + SSE.bits_inv[(mask >> 8 & 0xff) as usize] as usize
}

impl<const LEVEL: u8> Simd for Sse<LEVEL> {
    const WIDTH: usize = 32;

    #[inline(always)]
    unsafe fn run<S: Sink>(
        src: *const u8,
        len: &mut isize,
        out: &mut *mut u8,
        esc: &mut u8,
        next_mask: &mut u16,
        lut: *const Row,
        sink: &mut S,
    ) {
        let fast_match = LEVEL >= 1;
        let blend_add = LEVEL >= 2;
        let mut p = *out;
        let mut esc_first = *esc as u32;
        let mut lf_compare = c(b'\n');
        let mut min_mask = c(b'.');
        if *next_mask != 0 {
            let at = *next_mask as usize - 1;
            if fast_match {
                let mut m = [b'.'; 16];
                m[at] = 0;
                min_mask = bytes(m);
            } else {
                let mut m = [b'\n'; 16];
                m[at] = b'.';
                lf_compare = bytes(m);
            }
        }
        next_mask_tail(src, *len, next_mask);
        // min(byte, '.') indexes this: '\n', '\r' and '=' map to themselves.
        let table = bytes([b'.', 255, 255, 255, 255, 255, 255, 255, 255, 255, b'\n', 255, 255, b'\r', b'=', 255]);

        let mut i = -*len;
        while i != 0 {
            let s = src.offset(i);
            let o_a = ld(s);
            let o_b = ld(s.add(16));
            let (cmp_a, cmp_b) = if fast_match {
                (
                    eq(o_a, _mm_shuffle_epi8(table, _mm_min_epu8(o_a, min_mask))),
                    eq(o_b, _mm_shuffle_epi8(table, _mm_min_epu8(o_b, c(b'.')))),
                )
            } else {
                (
                    or(or(eq(o_a, lf_compare), eq(o_a, c(b'\r'))), eq(o_a, c(b'='))),
                    or(or(eq(o_b, c(b'\n')), eq(o_b, c(b'\r'))), eq(o_b, c(b'='))),
                )
            };
            // Rebuilt from the flag: with 16 vector registers, carrying it gets it spilled.
            let yenc_offset = _mm_sub_epi8(_mm_set1_epi8(-42), _mm_cvtsi32_si128((esc_first << 6) as i32));
            // Without SSE4.1's blends, adding the offset up front overlaps it with the masks.
            let early_a = add(o_a, yenc_offset);
            let base_a = || if LEVEL < 2 { early_a } else { add(o_a, yenc_offset) };
            let mut mask = bits(cmp_a) | bits(cmp_b) << 16;
            if mask != 0 {
                let cmp_eq_a = eq(o_a, c(b'='));
                let cmp_eq_b = eq(o_b, c(b'='));
                let mut mask_eq = bits(cmp_eq_a) | bits(cmp_eq_b) << 16;
                if mask != mask_eq {
                    let t2a = ld(s.add(2));
                    let t2b = ld(s.add(18));
                    let eq2_b = eq(c(b'='), t2b);
                    let cr_a = eq(o_a, c(b'\r'));
                    let cr_b = eq(o_b, c(b'\r'));
                    let crdt_a = and(cr_a, eq(t2a, c(b'.')));
                    let crdt_b = and(cr_b, eq(t2b, c(b'.')));
                    let eq2_a = if LEVEL >= 1 { _mm_alignr_epi8::<2>(cmp_eq_b, cmp_eq_a) } else { eq(c(b'='), t2a) };
                    if bits(or(crdt_a, crdt_b)) != 0 {
                        let nl_a = and(eq(c(b'\n'), ld(s.add(1))), cr_a);
                        let nl_b = and(eq(c(b'\n'), ld(s.add(17))), cr_b);
                        let nldot_a = and(crdt_a, nl_a);
                        let nldot_b = and(crdt_b, nl_b);
                        let t3a = ld(s.add(3));
                        let t3b = ld(s.add(19));
                        let t4a = ld(s.add(4));
                        let t4b = ld(s.add(20));
                        let eqy3_a = and(eq2_a, eq(c(b'y'), t3a));
                        let eqy3_b = and(eq2_b, eq(c(b'y'), t3b));
                        let eqy4_a = _mm_slli_epi16::<8>(_mm_cmpeq_epi16(t4a, _mm_set1_epi16(0x793d)));
                        let eqy4_b = _mm_slli_epi16::<8>(_mm_cmpeq_epi16(t4b, _mm_set1_epi16(0x793d)));
                        // `\r\n.\r\n` or `\r\n.=y`, and `\r\n=y`.
                        let end4_a = and(
                            or(and(eq(c(b'\r'), t3a), eq(t4a, c(b'\n'))), or(eqy4_a, _mm_srli_epi16::<8>(eqy3_a))),
                            nldot_a,
                        );
                        let end4_b = and(
                            or(and(eq(c(b'\r'), t3b), eq(t4b, c(b'\n'))), or(eqy4_b, _mm_srli_epi16::<8>(eqy3_b))),
                            nldot_b,
                        );
                        let end3_a = and(eqy3_a, nl_a);
                        let end3_b = and(eqy3_b, nl_b);
                        if bits(or(or(end4_a, end3_a), or(end4_b, end3_b))) != 0 {
                            *len += i;
                            *next_mask = next_mask_at(s, mask as u64);
                            break;
                        }
                        mask |= bits(nldot_a) << 2;
                        mask |= bits(nldot_b) << 18;
                        let carry = _mm_srli_si128::<14>(nldot_b);
                        if fast_match {
                            min_mask = _mm_subs_epu8(c(b'.'), carry);
                        } else {
                            lf_compare = or(and(carry, c(b'.')), c(b'\n'));
                        }
                    } else {
                        let eqy3_a = and(eq2_a, eq(c(b'y'), ld(s.add(3))));
                        let eqy3_b = and(eq2_b, eq(c(b'y'), ld(s.add(19))));
                        if bits(or(eqy3_a, eqy3_b)) != 0 {
                            let lf1_a = eq(c(b'\n'), ld(s.add(1)));
                            let lf1_b = eq(c(b'\n'), ld(s.add(17)));
                            if bits(or(and(eqy3_a, and(lf1_a, cr_a)), and(eqy3_b, and(lf1_b, cr_b)))) != 0 {
                                *len += i;
                                *next_mask = next_mask_at(s, mask as u64);
                                break;
                            }
                        }
                        if fast_match {
                            min_mask = c(b'.');
                        } else {
                            lf_compare = c(b'\n');
                        }
                    }
                }

                let (data_a, data_b);
                let mask_eq_shift1 = (mask_eq << 1) + esc_first;
                if mask & mask_eq_shift1 != 0 {
                    mask_eq = fix_eq_mask(mask_eq, mask_eq_shift1);
                    mask &= !esc_first;
                    esc_first = mask_eq >> 31;
                    mask_eq <<= 1;
                    mask &= !mask_eq;
                    let eq_add = |m: u32| {
                        _mm_set_epi64x(
                            SSE.eq_add[(m >> 8 & 0xff) as usize] as i64,
                            SSE.eq_add[(m & 0xff) as usize] as i64,
                        )
                    };
                    data_a = add(base_a(), eq_add(mask_eq));
                    data_b = add(add(o_b, _mm_set1_epi8(-42)), eq_add(mask_eq >> 16));
                } else {
                    esc_first = mask_eq >> 31;
                    if blend_add {
                        data_a = add(o_a, _mm_blendv_epi8(yenc_offset, _mm_set1_epi8(-42 - 64), _mm_slli_si128::<1>(cmp_eq_a)));
                        data_b = add(
                            o_b,
                            _mm_blendv_epi8(_mm_set1_epi8(-42), _mm_set1_epi8(-42 - 64), _mm_alignr_epi8::<15>(cmp_eq_b, cmp_eq_a)),
                        );
                    } else {
                        let ea = and(cmp_eq_a, _mm_set1_epi8(-64));
                        let eb = and(cmp_eq_b, _mm_set1_epi8(-64));
                        let eb = if LEVEL >= 1 {
                            _mm_alignr_epi8::<15>(eb, ea)
                        } else {
                            or(_mm_slli_si128::<1>(eb), _mm_srli_si128::<15>(ea))
                        };
                        data_a = add(base_a(), _mm_slli_si128::<1>(ea));
                        data_b = add(add(o_b, _mm_set1_epi8(-42)), eb);
                    }
                }

                if LEVEL >= 1 {
                    st(p, _mm_shuffle_epi8(data_a, ld(lut.add((mask & 0x7fff) as usize).cast())));
                    let b = _mm_shuffle_epi8(data_b, ld(lut.add((mask >> 16 & 0x7fff) as usize).cast()));
                    if LEVEL >= 2 {
                        p = p.add(16 - (mask & 0xffff).count_ones() as usize);
                        st(p, b);
                        p = p.add(16 - (mask >> 16).count_ones() as usize);
                    } else {
                        p = p.add(kept(mask));
                        st(p, b);
                        p = p.add(kept(mask >> 16));
                    }
                } else {
                    st(p, compact_sse2(mask & 0xffff, data_a));
                    p = p.add(kept(mask));
                    st(p, compact_sse2(mask >> 16, data_b));
                    p = p.add(kept(mask >> 16));
                }
            } else {
                st(p, base_a());
                st(p.add(16), add(o_b, _mm_set1_epi8(-42)));
                p = p.add(32);
                esc_first = 0;
            }
            sink.pump(p);
            i += 32;
        }
        *esc = esc_first as u8;
        *out = p;
    }
}
