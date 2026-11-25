use super::super::tables::Row;
use super::super::{Simd, Sink, fix_eq_mask, next_mask_at, next_mask_tail};
use std::arch::x86_64::*;

/// 64 bytes a step. With `VBMI2` it compares into mask registers and packs bytes with
/// VPCOMPRESSB instead of table shuffles.
pub(crate) struct Avx2<const VBMI2: bool>;

#[inline(always)]
unsafe fn ld(p: *const u8) -> __m256i {
    _mm256_loadu_si256(p.cast())
}

#[inline(always)]
unsafe fn c(b: u8) -> __m256i {
    _mm256_set1_epi8(b as i8)
}

#[inline(always)]
unsafe fn eq(a: __m256i, b: __m256i) -> __m256i {
    _mm256_cmpeq_epi8(a, b)
}

#[inline(always)]
unsafe fn and(a: __m256i, b: __m256i) -> __m256i {
    _mm256_and_si256(a, b)
}

#[inline(always)]
unsafe fn or(a: __m256i, b: __m256i) -> __m256i {
    _mm256_or_si256(a, b)
}

#[inline(always)]
unsafe fn add(a: __m256i, b: __m256i) -> __m256i {
    _mm256_add_epi8(a, b)
}

#[inline(always)]
unsafe fn bits(a: __m256i) -> u64 {
    _mm256_movemask_epi8(a) as u32 as u64
}

#[inline(always)]
unsafe fn bytes(b: [u8; 32]) -> __m256i {
    std::mem::transmute(b)
}

#[inline(always)]
unsafe fn ld_row(lut: *const Row, mask: u64) -> __m128i {
    _mm_load_si128(lut.add((mask & 0x7fff) as usize).cast())
}

impl<const VBMI2: bool> Simd for Avx2<VBMI2> {
    const WIDTH: usize = 64;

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
        let mut p = *out;
        let mut esc_first = *esc as u64;
        let mut yenc_offset = _mm256_set1_epi8(-42);
        if esc_first != 0 {
            let mut o = [-42i8 as u8; 32];
            o[0] = (-42i8 - 64) as u8;
            yenc_offset = bytes(o);
        }
        let dot = c(b'.');
        let mut min_mask = dot;
        if *next_mask != 0 {
            let mut m = [b'.'; 32];
            m[*next_mask as usize - 1] = 0;
            min_mask = bytes(m);
        }
        next_mask_tail(src, *len, next_mask);
        // min(byte, '.') indexes this: '\n', '\r' and '=' map to themselves.
        let half = [b'.', 255, 255, 255, 255, 255, 255, 255, 255, 255, b'\n', 255, 255, b'\r', b'=', 255];
        let mut both = [0u8; 32];
        both[..16].copy_from_slice(&half);
        both[16..].copy_from_slice(&half);
        let table = bytes(both);

        // Opaque, so the loop keeps one induction variable: given a trip count, the compiler
        // adds a counter beside the pointer.
        let end = std::hint::black_box(src);
        let mut s = src.offset(-*len);
        while s != end {
            let o_a = ld(s);
            let o_b = ld(s.add(32));
            let cmp_a = eq(o_a, _mm256_shuffle_epi8(table, _mm256_min_epu8(o_a, min_mask)));
            let cmp_b = eq(o_b, _mm256_shuffle_epi8(table, _mm256_min_epu8(o_b, dot)));
            let mut mask = bits(cmp_b) << 32 | bits(cmp_a);
            if !VBMI2 {
                // Rebuilt from the flag: with 16 vector registers, carrying it gets it spilled.
                let esc = _mm256_zextsi128_si256(_mm_cvtsi32_si128((esc_first << 6) as i32));
                yenc_offset = _mm256_sub_epi8(_mm256_set1_epi8(-42), esc);
            }
            let mut data_a = add(o_a, yenc_offset);
            if mask != 0 {
                let cmp_eq_a = eq(o_a, c(b'='));
                let cmp_eq_b = eq(o_b, c(b'='));
                let mut mask_eq = bits(cmp_eq_b) << 32 | bits(cmp_eq_a);
                if mask != mask_eq {
                    let t2a = ld(s.add(2));
                    let t2b = ld(s.add(34));
                    if VBMI2 {
                        let eq2_a = _mm256_cmpeq_epi8_mask(c(b'='), t2a);
                        let eq2_b = _mm256_cmpeq_epi8_mask(c(b'='), t2b);
                        let cr_a = _mm256_cmpeq_epi8_mask(o_a, c(b'\r'));
                        let cr_b = _mm256_cmpeq_epi8_mask(o_b, c(b'\r'));
                        let crdt_a = _mm256_mask_cmpeq_epi8_mask(cr_a, t2a, dot);
                        let crdt_b = _mm256_mask_cmpeq_epi8_mask(cr_b, t2b, dot);
                        if crdt_a | crdt_b != 0 {
                            let nl_a = _mm256_mask_cmpeq_epi8_mask(cr_a, c(b'\n'), ld(s.add(1)));
                            let nl_b = _mm256_mask_cmpeq_epi8_mask(cr_b, c(b'\n'), ld(s.add(33)));
                            let nldot_a = crdt_a & nl_a;
                            let nldot_b = crdt_b & nl_b;
                            let t3a = ld(s.add(3));
                            let t3b = ld(s.add(35));
                            let t4a = _mm256_alignr_epi32::<1>(o_b, o_a);
                            let t4b = ld(s.add(36));
                            let eqy3_a = _mm256_mask_cmpeq_epi8_mask(eq2_a, c(b'y'), t3a);
                            let eqy3_b = _mm256_mask_cmpeq_epi8_mask(eq2_b, c(b'y'), t3b);
                            let eqy4_a = _mm256_cmpeq_epi16(t4a, _mm256_set1_epi16(0x793d));
                            let eqy4_b = _mm256_cmpeq_epi16(t4b, _mm256_set1_epi16(0x793d));
                            let eqy34_a = _mm256_shrdi_epi16::<8>(_mm256_movm_epi8(eqy3_a), eqy4_a);
                            let eqy34_b = _mm256_shrdi_epi16::<8>(_mm256_movm_epi8(eqy3_b), eqy4_b);
                            // eqy34 | (cr3 & lf4)
                            let end4_a = _mm256_ternarylogic_epi32::<0xF8>(eqy34_a, eq(c(b'\r'), t3a), eq(t4a, c(b'\n')));
                            let end4_b = _mm256_ternarylogic_epi32::<0xF8>(eqy34_b, eq(c(b'\r'), t3b), eq(t4b, c(b'\n')));
                            let end = _mm256_mask_test_epi8_mask(nldot_a, end4_a, end4_a)
                                | (eqy3_a & nl_a)
                                | _mm256_mask_test_epi8_mask(nldot_b, end4_b, end4_b)
                                | (eqy3_b & nl_b);
                            if end != 0 {
                                *len += s.offset_from(src);
                                *next_mask = next_mask_at(s, mask);
                                break;
                            }
                            mask |= (nldot_a as u64) << 2;
                            mask |= (nldot_b as u64) << 34;
                            min_mask = _mm256_maskz_mov_epi8(!(nldot_b >> 30), dot);
                        } else {
                            let eqy3_a = _mm256_mask_cmpeq_epi8_mask(eq2_a, c(b'y'), ld(s.add(3)));
                            let eqy3_b = _mm256_mask_cmpeq_epi8_mask(eq2_b, c(b'y'), ld(s.add(35)));
                            if eqy3_a | eqy3_b != 0 {
                                let lf_a = _mm256_mask_cmpeq_epi8_mask(eqy3_a, c(b'\n'), ld(s.add(1)));
                                let lf_b = _mm256_mask_cmpeq_epi8_mask(eqy3_b, c(b'\n'), ld(s.add(33)));
                                let end = _mm256_mask_cmpeq_epi8_mask(lf_a, o_a, c(b'\r'))
                                    | _mm256_mask_cmpeq_epi8_mask(lf_b, o_b, c(b'\r'));
                                if end != 0 {
                                    *len += s.offset_from(src);
                                    *next_mask = next_mask_at(s, mask);
                                    break;
                                }
                            }
                            min_mask = dot;
                        }
                    } else {
                        let eq2_a = eq(c(b'='), t2a);
                        let eq2_b = eq(c(b'='), t2b);
                        let cr_a = eq(o_a, c(b'\r'));
                        let cr_b = eq(o_b, c(b'\r'));
                        let crdt_a = and(cr_a, eq(t2a, dot));
                        let crdt_b = and(cr_b, eq(t2b, dot));
                        if bits(or(crdt_a, crdt_b)) != 0 {
                            let nl_a = and(eq(c(b'\n'), ld(s.add(1))), cr_a);
                            let nl_b = and(eq(c(b'\n'), ld(s.add(33))), cr_b);
                            let nldot_a = and(crdt_a, nl_a);
                            let nldot_b = and(crdt_b, nl_b);
                            let t3a = ld(s.add(3));
                            let t3b = ld(s.add(35));
                            let t4a = ld(s.add(4));
                            let t4b = ld(s.add(36));
                            let eqy3_a = and(eq2_a, eq(c(b'y'), t3a));
                            let eqy3_b = and(eq2_b, eq(c(b'y'), t3b));
                            let eqy4_a = _mm256_slli_epi16::<8>(_mm256_cmpeq_epi16(t4a, _mm256_set1_epi16(0x793d)));
                            let eqy4_b = _mm256_slli_epi16::<8>(_mm256_cmpeq_epi16(t4b, _mm256_set1_epi16(0x793d)));
                            let end4_a = and(
                                or(and(eq(c(b'\r'), t3a), eq(t4a, c(b'\n'))), or(eqy4_a, _mm256_srli_epi16::<8>(eqy3_a))),
                                nldot_a,
                            );
                            let end4_b = and(
                                or(and(eq(c(b'\r'), t3b), eq(t4b, c(b'\n'))), or(eqy4_b, _mm256_srli_epi16::<8>(eqy3_b))),
                                nldot_b,
                            );
                            let end3_a = and(eqy3_a, nl_a);
                            let end3_b = and(eqy3_b, nl_b);
                            if bits(or(or(end4_a, end3_a), or(end4_b, end3_b))) != 0 {
                                *len += s.offset_from(src);
                                *next_mask = next_mask_at(s, mask);
                                break;
                            }
                            mask |= bits(nldot_a) << 2;
                            mask |= bits(nldot_b) << 34;
                            let carry = _mm256_zextsi128_si256(_mm_srli_si128::<14>(_mm256_extracti128_si256::<1>(nldot_b)));
                            min_mask = _mm256_subs_epu8(dot, carry);
                        } else {
                            let eqy3_a = and(eq2_a, eq(c(b'y'), ld(s.add(3))));
                            let eqy3_b = and(eq2_b, eq(c(b'y'), ld(s.add(35))));
                            if bits(or(eqy3_a, eqy3_b)) != 0 {
                                let lf1_a = eq(c(b'\n'), ld(s.add(1)));
                                let lf1_b = eq(c(b'\n'), ld(s.add(33)));
                                if bits(or(and(eqy3_a, and(lf1_a, cr_a)), and(eqy3_b, and(lf1_b, cr_b)))) != 0 {
                                    *len += s.offset_from(src);
                                    *next_mask = next_mask_at(s, mask);
                                    break;
                                }
                            }
                            min_mask = dot;
                        }
                    }
                }

                let mut data_b = add(o_b, _mm256_set1_epi8(-42));
                let mask_eq_shift1 = (mask_eq << 1) + esc_first;
                if mask & mask_eq_shift1 != 0 {
                    mask_eq = fix_eq_mask(mask_eq, mask_eq_shift1);
                    mask &= !esc_first;
                    esc_first = mask_eq >> 63;
                    mask_eq <<= 1;
                    mask &= !mask_eq;
                    if VBMI2 {
                        data_a = _mm256_mask_add_epi8(data_a, mask_eq as u32, data_a, _mm256_set1_epi8(-64));
                        data_b = _mm256_mask_add_epi8(data_b, (mask_eq >> 32) as u32, data_b, _mm256_set1_epi8(-64));
                    } else {
                        // Each mask bit to a byte.
                        let v = _mm256_broadcastq_epi64(_mm_cvtsi64_si128(mask_eq as i64));
                        let sel = _mm256_set1_epi64x(0x8040_2010_0804_0201u64 as i64);
                        let spread = |lo: u8| {
                            let mut idx = [0u8; 32];
                            for (k, b) in idx.iter_mut().enumerate() {
                                *b = lo + (k / 8) as u8;
                            }
                            eq(and(_mm256_shuffle_epi8(v, bytes(idx)), sel), sel)
                        };
                        data_a = add(o_a, _mm256_blendv_epi8(yenc_offset, _mm256_set1_epi8(-42 - 64), spread(0)));
                        data_b = add(o_b, _mm256_blendv_epi8(_mm256_set1_epi8(-42), _mm256_set1_epi8(-42 - 64), spread(4)));
                    }
                } else {
                    esc_first = mask_eq >> 63;
                    if VBMI2 {
                        data_a = _mm256_mask_add_epi8(data_a, (mask_eq << 1) as u32, data_a, _mm256_set1_epi8(-64));
                        data_b = _mm256_mask_add_epi8(data_b, (mask_eq >> 31) as u32, data_b, _mm256_set1_epi8(-64));
                    } else {
                        // cmp_eq_a moved up a byte; byte 0 gets '=', whose top bit is clear.
                        let ea = _mm256_alignr_epi8::<15>(
                            cmp_eq_a,
                            _mm256_inserti128_si256::<1>(c(b'='), _mm256_castsi256_si128(cmp_eq_a)),
                        );
                        let eb = eq(c(b'='), ld(s.add(31)));
                        data_a = add(o_a, _mm256_blendv_epi8(yenc_offset, _mm256_set1_epi8(-42 - 64), ea));
                        data_b = add(o_b, _mm256_blendv_epi8(_mm256_set1_epi8(-42), _mm256_set1_epi8(-42 - 64), eb));
                    }
                }
                if VBMI2 {
                    yenc_offset =
                        _mm256_mask_add_epi8(_mm256_set1_epi8(-42), esc_first as u32, _mm256_set1_epi8(-42), _mm256_set1_epi8(-64));
                }

                if VBMI2 {
                    let lo = mask as u32;
                    let hi = (mask >> 32) as u32;
                    _mm256_storeu_si256(p.cast(), _mm256_maskz_compress_epi8(!lo, data_a));
                    p = p.add(32 - lo.count_ones() as usize);
                    _mm256_storeu_si256(p.cast(), _mm256_maskz_compress_epi8(!hi, data_b));
                    p = p.add(32 - hi.count_ones() as usize);
                } else {
                    let a = _mm256_shuffle_epi8(
                        data_a,
                        _mm256_inserti128_si256::<1>(_mm256_castsi128_si256(ld_row(lut, mask)), ld_row(lut, mask >> 16)),
                    );
                    _mm_storeu_si128(p.cast(), _mm256_castsi256_si128(a));
                    p = p.add(16 - (mask & 0xffff).count_ones() as usize);
                    _mm_storeu_si128(p.cast(), _mm256_extracti128_si256::<1>(a));
                    p = p.add(16 - (mask >> 16 & 0xffff).count_ones() as usize);
                    let b = _mm256_shuffle_epi8(
                        data_b,
                        _mm256_inserti128_si256::<1>(_mm256_castsi128_si256(ld_row(lut, mask >> 32)), ld_row(lut, mask >> 48)),
                    );
                    _mm_storeu_si128(p.cast(), _mm256_castsi256_si128(b));
                    p = p.add(16 - (mask >> 32 & 0xffff).count_ones() as usize);
                    _mm_storeu_si128(p.cast(), _mm256_extracti128_si256::<1>(b));
                    p = p.add(16 - (mask >> 48).count_ones() as usize);
                }
            } else {
                _mm256_storeu_si256(p.cast(), data_a);
                _mm256_storeu_si256(p.add(32).cast(), add(o_b, _mm256_set1_epi8(-42)));
                p = p.add(64);
                esc_first = 0;
                yenc_offset = _mm256_set1_epi8(-42);
            }
            sink.pump(p);
            s = s.add(64);
        }
        *esc = esc_first as u8;
        *out = p;
    }
}
