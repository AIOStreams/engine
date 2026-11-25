use super::tables::{Row, compact};
use crate::crc::arm::Crc32Sink;
use super::{NoSink, Simd, Sink, Stop, fix_eq_mask, next_mask_at, next_mask_tail, simd};
use std::arch::aarch64::*;

#[target_feature(enable = "neon")]
pub(super) unsafe fn decode(src: &mut *const u8, dst: &mut *mut u8, len: usize, state: &mut u8) -> Stop {
    simd::<Neon, _>(src, dst, len, state, compact(), &mut NoSink)
}

/// [`decode`] with the CRC of its output taken as it's written.
#[target_feature(enable = "neon,crc")]
pub(super) unsafe fn decode_crc(src: &mut *const u8, dst: &mut *mut u8, len: usize, state: &mut u8, crc: &mut u32) -> Stop {
    let mut sink = Crc32Sink::new(*dst, *crc);
    let stop = simd::<Neon, _>(src, dst, len, state, compact(), &mut sink);
    *crc = sink.finish(*dst);
    stop
}

/// 64 bytes a step.
struct Neon;

#[inline(always)]
unsafe fn v(b: [u8; 16]) -> uint8x16_t {
    std::mem::transmute(b)
}

#[inline(always)]
unsafe fn dup(b: u8) -> uint8x16_t {
    vdupq_n_u8(b)
}

#[inline(always)]
unsafe fn and(a: uint8x16_t, b: uint8x16_t) -> uint8x16_t {
    vandq_u8(a, b)
}

#[inline(always)]
unsafe fn or(a: uint8x16_t, b: uint8x16_t) -> uint8x16_t {
    vorrq_u8(a, b)
}

#[inline(always)]
unsafe fn eq(a: uint8x16_t, b: u8) -> uint8x16_t {
    vceqq_u8(a, vdupq_n_u8(b))
}

#[inline(always)]
unsafe fn nonzero(x: uint8x16_t) -> bool {
    vget_lane_u64::<0>(vreinterpret_u64_u32(vqmovn_u64(vreinterpretq_u64_u8(x)))) != 0
}

/// Packs four compare vectors into one whose bits still say whether any matched.
#[inline(always)]
unsafe fn merge(a: uint8x16_t, b: uint8x16_t, c: uint8x16_t, d: uint8x16_t) -> uint8x16_t {
    vbslq_u8(dup(b'='), vbslq_u8(dup(b'y'), a, b), vbslq_u8(dup(b'y'), c, d))
}

/// `=y` at each 16-bit lane.
#[inline(always)]
unsafe fn eq_y(x: uint8x16_t) -> uint8x16_t {
    vreinterpretq_u8_u16(vceqq_u16(vreinterpretq_u16_u8(x), vdupq_n_u16(0x793d)))
}

/// One bit per byte of four compare vectors.
#[inline(always)]
unsafe fn pack(a: uint8x16_t, b: uint8x16_t, c: uint8x16_t, d: uint8x16_t, bits: uint8x16_t) -> uint8x16_t {
    vpaddq_u8(vpaddq_u8(and(a, bits), and(b, bits)), vpaddq_u8(and(c, bits), and(d, bits)))
}

impl Simd for Neon {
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
        let bits = v([1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128]);
        let mut p = *out;
        let mut esc_first = *esc as u64;
        let mut next_mix = dup(0);
        if *next_mask == 1 {
            next_mix = vsetq_lane_u8::<0>(1, next_mix);
        }
        if *next_mask == 2 {
            next_mix = vsetq_lane_u8::<1>(2, next_mix);
        }
        let mut yenc_offset = dup(42);
        if esc_first != 0 {
            yenc_offset = vsetq_lane_u8::<0>(42 + 64, yenc_offset);
        }
        next_mask_tail(src, *len, next_mask);
        let crlf = v([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255, 0, 0, 255, 0, 0]);

        let mut s = src.offset(-*len);
        while s != src {
            let uint8x16x4_t(mut da, mut db, mut dc, mut dd) = vld1q_u8_x4(s);
            let eq_a = eq(da, b'=');
            let eq_b = eq(db, b'=');
            let eq_c = eq(dc, b'=');
            let eq_d = eq(dd, b'=');
            let cmp_a = or(vqtbx1q_u8(eq_a, crlf, da), next_mix);
            let cmp_b = vqtbx1q_u8(eq_b, crlf, db);
            let cmp_c = vqtbx1q_u8(eq_c, crlf, dc);
            let cmp_d = vqtbx1q_u8(eq_d, crlf, dd);
            if nonzero(or(or(cmp_a, cmp_b), or(cmp_c, cmp_d))) {
                let mut combined = vpaddq_u8(pack(cmp_a, cmp_b, cmp_c, cmp_d, bits), pack(eq_a, eq_b, eq_c, eq_d, bits));
                let mut mask = vgetq_lane_u64::<0>(vreinterpretq_u64_u8(combined));
                let mut mask_eq = vgetq_lane_u64::<1>(vreinterpretq_u64_u8(combined));
                if mask != mask_eq {
                    // Only the 4 bytes after the block count; loading just them stays inside
                    // the input.
                    let next = vreinterpretq_u8_u32(vsetq_lane_u32::<0>(
                        (s.add(64) as *const u32).read_unaligned(),
                        vdupq_n_u32(0),
                    ));
                    let t2 = vextq_u8::<2>(dd, next);
                    let cr_a = eq(da, b'\r');
                    let cr_b = eq(db, b'\r');
                    let cr_c = eq(dc, b'\r');
                    let cr_d = eq(dd, b'\r');
                    let eq2_d = eq(t2, b'=');
                    let crdot_a = and(cr_a, eq(vextq_u8::<2>(da, db), b'.'));
                    let crdot_b = and(cr_b, eq(vextq_u8::<2>(db, dc), b'.'));
                    let crdot_c = and(cr_c, eq(vextq_u8::<2>(dc, dd), b'.'));
                    let crdot_d = and(cr_d, eq(t2, b'.'));
                    if nonzero(or(or(crdot_a, crdot_b), or(crdot_c, crdot_d))) {
                        let lf1_a = eq(vextq_u8::<1>(da, db), b'\n');
                        let lf1_b = eq(vextq_u8::<1>(db, dc), b'\n');
                        let lf1_c = eq(vextq_u8::<1>(dc, dd), b'\n');
                        let lf1_d = eq(vextq_u8::<1>(dd, next), b'\n');
                        let nldot_a = and(crdot_a, lf1_a);
                        let nldot_b = and(crdot_b, lf1_b);
                        let nldot_c = and(crdot_c, lf1_c);
                        let nldot_d = and(crdot_d, lf1_d);
                        let nl_a = and(lf1_a, cr_a);
                        let nl_b = and(lf1_b, cr_b);
                        let nl_c = and(lf1_c, cr_c);
                        let nl_d = and(lf1_d, cr_d);
                        let t3 = vextq_u8::<3>(dd, next);
                        let t4 = vextq_u8::<4>(dd, next);
                        // `\r\n.\r\n` or `\r\n.=y`, and `\r\n=y`.
                        let nl4 = merge(
                            vextq_u8::<3>(nl_a, nl_b),
                            vextq_u8::<3>(nl_b, nl_c),
                            vextq_u8::<3>(nl_c, nl_d),
                            and(eq(t3, b'\r'), eq(t4, b'\n')),
                        );
                        let eqy4 = merge(
                            eq_y(vextq_u8::<4>(da, db)),
                            eq_y(vextq_u8::<4>(db, dc)),
                            eq_y(vextq_u8::<4>(dc, dd)),
                            eq_y(t4),
                        );
                        let eqy3 = merge(
                            and(eq(vextq_u8::<3>(da, db), b'y'), vextq_u8::<2>(eq_a, eq_b)),
                            and(eq(vextq_u8::<3>(db, dc), b'y'), vextq_u8::<2>(eq_b, eq_c)),
                            and(eq(vextq_u8::<3>(dc, dd), b'y'), vextq_u8::<2>(eq_c, eq_d)),
                            and(eq(t3, b'y'), eq2_d),
                        );
                        let end4 = and(
                            or(nl4, vreinterpretq_u8_u16(vsriq_n_u16::<8>(vreinterpretq_u16_u8(eqy4), vreinterpretq_u16_u8(eqy3)))),
                            merge(nldot_a, nldot_b, nldot_c, nldot_d),
                        );
                        let end3 = and(eqy3, merge(nl_a, nl_b, nl_c, nl_d));
                        if nonzero(or(end4, end3)) {
                            *len += s.offset_from(src);
                            *next_mask = next_mask_at(s, mask);
                            break;
                        }
                        let kill = pack(nldot_a, nldot_b, nldot_c, nldot_d, bits);
                        let kill = vshlq_n_u64::<2>(vreinterpretq_u64_u8(vpaddq_u8(kill, kill)));
                        mask |= vgetq_lane_u64::<0>(kill);
                        combined = or(combined, vreinterpretq_u8_u64(kill));
                        next_mix = vextq_u8::<14>(nldot_d, dup(0));
                    } else {
                        let eqy3_a = and(vextq_u8::<2>(eq_a, eq_b), eq(vextq_u8::<3>(da, db), b'y'));
                        let eqy3_b = and(vextq_u8::<2>(eq_b, eq_c), eq(vextq_u8::<3>(db, dc), b'y'));
                        let eqy3_c = and(vextq_u8::<2>(eq_c, eq_d), eq(vextq_u8::<3>(dc, dd), b'y'));
                        let eqy3_d = and(eq2_d, eq(vextq_u8::<3>(dd, next), b'y'));
                        if nonzero(or(or(eqy3_a, eqy3_b), or(eqy3_c, eqy3_d))) {
                            let lf1_a = eq(vextq_u8::<1>(da, db), b'\n');
                            let lf1_b = eq(vextq_u8::<1>(db, dc), b'\n');
                            let lf1_c = eq(vextq_u8::<1>(dc, dd), b'\n');
                            let lf1_d = eq(vextq_u8::<1>(dd, next), b'\n');
                            let end = or(
                                or(and(eqy3_a, and(lf1_a, cr_a)), and(eqy3_b, and(lf1_b, cr_b))),
                                or(and(eqy3_c, and(lf1_c, cr_c)), and(eqy3_d, and(lf1_d, cr_d))),
                            );
                            if nonzero(end) {
                                *len += s.offset_from(src);
                                *next_mask = next_mask_at(s, mask);
                                break;
                            }
                        }
                        next_mix = dup(0);
                    }
                }

                let mask_eq_shift1 = (mask_eq << 1) | esc_first;
                if mask & mask_eq_shift1 != 0 {
                    mask_eq = fix_eq_mask(mask_eq, mask_eq_shift1);
                    let next_esc = mask_eq >> 63;
                    mask_eq = (mask_eq << 1) | esc_first;
                    mask &= !mask_eq;
                    esc_first = next_esc;
                    let mut m = vreinterpretq_u8_u64(vmovq_n_u64(mask_eq));
                    combined = vbicq_u8(combined, m);
                    let spread = v([0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1]);
                    let sub = |d: &mut uint8x16_t, m: uint8x16_t| {
                        let esc = vtstq_u8(vqtbl1q_u8(m, spread), bits);
                        *d = vsubq_u8(*d, vbslq_u8(esc, dup(42 + 64), dup(42)));
                    };
                    sub(&mut da, m);
                    m = vextq_u8::<2>(m, m);
                    sub(&mut db, m);
                    m = vextq_u8::<2>(m, m);
                    sub(&mut dc, m);
                    m = vextq_u8::<2>(m, m);
                    sub(&mut dd, m);
                } else {
                    esc_first = mask_eq >> 63;
                    // vbsl on 42 itself as the selector keeps byte 0 at yenc_offset's.
                    da = vsubq_u8(da, vbslq_u8(vextq_u8::<15>(dup(42), eq_a), dup(42 + 64), yenc_offset));
                    db = vsubq_u8(db, vbslq_u8(vextq_u8::<15>(eq_a, eq_b), dup(42 + 64), dup(42)));
                    dc = vsubq_u8(dc, vbslq_u8(vextq_u8::<15>(eq_b, eq_c), dup(42 + 64), dup(42)));
                    dd = vsubq_u8(dd, vbslq_u8(vextq_u8::<15>(eq_c, eq_d), dup(42 + 64), dup(42)));
                }
                yenc_offset = vsetq_lane_u8::<0>((esc_first << 6) as u8 | 42, yenc_offset);

                // Bytes kept per 16, in bytes 0, 2, 4 and 6.
                let mut counts = vget_lane_u64::<0>(vreinterpret_u64_u8(vcnt_u8(vget_low_u8(combined))));
                counts = 0x0808_0808_0808_0808 - counts;
                counts += counts >> 8;
                for (n, d) in [da, db, dc, dd].into_iter().enumerate() {
                    let row = lut.add((mask >> (16 * n) & 0x7fff) as usize);
                    vst1q_u8(p, vqtbl1q_u8(d, vld1q_u8(row.cast())));
                    p = p.add((counts >> (16 * n) & 0xff) as usize);
                }
            } else {
                da = vsubq_u8(da, yenc_offset);
                db = vsubq_u8(db, dup(42));
                dc = vsubq_u8(dc, dup(42));
                dd = vsubq_u8(dd, dup(42));
                vst1q_u8_x4(p, uint8x16x4_t(da, db, dc, dd));
                p = p.add(64);
                esc_first = 0;
                yenc_offset = dup(42);
            }
            sink.pump(p);
            s = s.add(64);
        }
        *esc = esc_first as u8;
        *out = p;
    }
}
