//! 32-bit ARM NEON, in `asm!` since Rust's 32-bit NEON intrinsics aren't stable and the
//! Android armv7 target is built without NEON. Each 32-byte block is masked for `=`, `\r`,
//! `\n` and `.`, its escapes and line ends dropped, and the rest packed with table lookups.
//! A block holding anything else (a line starting `.` or `=`, `==`, an escaped line end, or
//! a `\r` last) is left to the scalar decoder, one block at a time.

use super::{CRLF, EQ, NONE, Stop, scalar};
use std::arch::asm;
use std::ffi::c_ulong;

unsafe extern "C" {
    fn getauxval(kind: c_ulong) -> c_ulong;
}

pub(super) fn supported() -> bool {
    const AT_HWCAP: c_ulong = 16;
    const HWCAP_NEON: c_ulong = 1 << 12;
    // SAFETY: getauxval only reads the auxiliary vector.
    unsafe { getauxval(AT_HWCAP) & HWCAP_NEON != 0 }
}

static BITS: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128];

/// For each byte of drop bits, the indices of the kept bytes of 8, packed to the front.
static COMPACT: [[u8; 8]; 256] = {
    let mut t = [[0xffu8; 8]; 256];
    let mut m = 0;
    while m < 256 {
        let mut n = 0;
        let mut j = 0;
        while j < 8 {
            if m >> j & 1 == 0 {
                t[m][n] = j as u8;
                n += 1;
            }
            j += 1;
        }
        m += 1;
    }
    t
};

/// Decodes up to `blocks` blocks of 32 bytes from `s` to `p`, stopping before one it can't
/// take; `blocks` is left at the number not decoded. `st` carries bit 0 for an escape
/// pending and bit 1 for a line start. Writes up to 8 bytes past each block's output,
/// within what the block read.
///
/// Per block, as bit masks: `lead` = `=` not escaped, `escaped` = `lead << 1 | esc`, line
/// starts = `cr & lf >> 1` moved up 2 bytes; hard if `lead & eq >> 1`, `escaped & (cr|lf)`,
/// a start on `.` or `=`, or `\r` in byte 31.
#[inline(always)]
unsafe fn blocks(s: &mut *const u8, p: &mut *mut u8, blocks: &mut usize, st: &mut u32) {
    asm!(
        ".fpu neon",
        // q8-q15 hold the constants and spare masks. A target without NEON can't name them
        // as clobbers, so they're saved here and restored at the only exit.
        "vpush {{d16-d31}}",
        "vld1.8 {{d14-d15}}, [{e}]",
        "vmov.i8 q8, #61",
        "vmov.i8 q9, #13",
        "vmov.i8 q10, #10",
        "vmov.i8 q11, #46",
        "vmov.i8 q12, #42",
        "2:",
        "cmp {n}, #0",
        "beq 8f",
        "vld1.8 {{d0-d3}}, [{s}]",
        // eq | cr into d12, lf | dot into d13
        "vceq.i8 q2, q0, q8",
        "vceq.i8 q3, q1, q8",
        "vceq.i8 q4, q0, q9",
        "vceq.i8 q5, q1, q9",
        "vceq.i8 q13, q0, q10",
        "vceq.i8 q14, q1, q10",
        "vceq.i8 q15, q0, q11",
        "vceq.i8 q6, q1, q11",
        "vand q2, q2, q7",
        "vand q3, q3, q7",
        "vand q4, q4, q7",
        "vand q5, q5, q7",
        "vand q13, q13, q7",
        "vand q14, q14, q7",
        "vand q15, q15, q7",
        "vand q6, q6, q7",
        "vpadd.i8 d4, d4, d5",
        "vpadd.i8 d5, d6, d7",
        "vpadd.i8 d8, d8, d9",
        "vpadd.i8 d9, d10, d11",
        "vpadd.i8 d26, d26, d27",
        "vpadd.i8 d27, d28, d29",
        "vpadd.i8 d30, d30, d31",
        "vpadd.i8 d31, d12, d13",
        "vpadd.i8 d4, d4, d5",
        "vpadd.i8 d5, d8, d9",
        "vpadd.i8 d26, d26, d27",
        "vpadd.i8 d27, d30, d31",
        "vpadd.i8 d12, d4, d5",
        "vpadd.i8 d13, d26, d27",
        "vmov {e}, {c}, d12",
        "vmov.32 {l}, d13[0]",
        // nothing special and no state: just subtract 42
        "orr {t}, {e}, {c}",
        "orr {t}, {t}, {l}",
        "orrs {t}, {t}, {st}",
        "bne 3f",
        "vsub.i8 q0, q0, q12",
        "vsub.i8 q1, q1, q12",
        "vst1.8 {{d0-d3}}, [{p}]!",
        "add {s}, {s}, #32",
        "sub {n}, {n}, #1",
        "b 2b",
        "3:",
        "tst {c}, #0x80000000",
        "bne 8f",
        "and {t}, {st}, #1",
        "bic {x}, {e}, {t}",
        "tst {x}, {e}, lsr #1",
        "bne 8f",
        "orr {t}, {t}, {x}, lsl #1",
        "and {y}, {c}, {l}, lsr #1",
        "orr {c}, {c}, {l}",
        "tst {t}, {c}",
        "bne 8f",
        "lsr {l}, {st}, #1",
        "orrs {l}, {l}, {y}, lsl #2",
        "beq 4f",
        "vmov.32 {x}, d13[1]",
        "orr {x}, {x}, {e}",
        "tst {l}, {x}",
        "bne 8f",
        // lead again: with `==` ruled out, no escaped byte is an `=` but the first
        "bic {x}, {e}, {t}",
        "4:",
        // new state, then x = bytes to drop
        "lsr {st}, {x}, #31",
        "ubfx {e}, {y}, #30, #1",
        "orr {st}, {st}, {e}, lsl #1",
        "orr {x}, {x}, {c}",
        "vsub.i8 q0, q0, q12",
        "vsub.i8 q1, q1, q12",
        "vdup.32 d8, {t}",
        "vdup.8 d10, d8[0]",
        "vdup.8 d11, d8[1]",
        "vdup.8 d12, d8[2]",
        "vdup.8 d13, d8[3]",
        "vtst.8 q5, q5, q7",
        "vtst.8 q6, q6, q7",
        "vmov.i8 q4, #64",
        "vand q5, q5, q4",
        "vand q6, q6, q4",
        "vsub.i8 q0, q0, q5",
        "vsub.i8 q1, q1, q6",
        "vdup.32 d8, {x}",
        "vcnt.8 d8, d8",
        "vmov.32 {c}, d8[0]",
        "uxtb {e}, {x}",
        "add {e}, {tab}, {e}, lsl #3",
        "vld1.8 {{d9}}, [{e}]",
        "vtbl.8 d9, {{d0}}, d9",
        "vst1.8 {{d9}}, [{p}]",
        "uxtb {e}, {c}",
        "add {p}, {p}, #8",
        "sub {p}, {p}, {e}",
        "ubfx {e}, {x}, #8, #8",
        "add {e}, {tab}, {e}, lsl #3",
        "vld1.8 {{d9}}, [{e}]",
        "vtbl.8 d9, {{d1}}, d9",
        "vst1.8 {{d9}}, [{p}]",
        "ubfx {e}, {c}, #8, #8",
        "add {p}, {p}, #8",
        "sub {p}, {p}, {e}",
        "ubfx {e}, {x}, #16, #8",
        "add {e}, {tab}, {e}, lsl #3",
        "vld1.8 {{d9}}, [{e}]",
        "vtbl.8 d9, {{d2}}, d9",
        "vst1.8 {{d9}}, [{p}]",
        "ubfx {e}, {c}, #16, #8",
        "add {p}, {p}, #8",
        "sub {p}, {p}, {e}",
        "lsr {e}, {x}, #24",
        "add {e}, {tab}, {e}, lsl #3",
        "vld1.8 {{d9}}, [{e}]",
        "vtbl.8 d9, {{d3}}, d9",
        "vst1.8 {{d9}}, [{p}]",
        "lsr {e}, {c}, #24",
        "add {p}, {p}, #8",
        "sub {p}, {p}, {e}",
        "add {s}, {s}, #32",
        "sub {n}, {n}, #1",
        "b 2b",
        "8:",
        "vpop {{d16-d31}}",
        s = inout(reg) *s,
        p = inout(reg) *p,
        n = inout(reg) *blocks,
        st = inout(reg) *st,
        tab = in(reg) COMPACT.as_ptr(),
        e = inout(reg) BITS.as_ptr() => _,
        c = out(reg) _,
        l = out(reg) _,
        t = out(reg) _,
        x = out(reg) _,
        y = out(reg) _,
        out("d0") _, out("d1") _, out("d2") _, out("d3") _, out("d4") _, out("d5") _, out("d6") _, out("d7") _,
        out("d8") _, out("d9") _, out("d10") _, out("d11") _, out("d12") _, out("d13") _, out("d14") _, out("d15") _,
    );
}

pub(super) unsafe fn decode(src: &mut *const u8, dst: &mut *mut u8, len: usize, state: &mut u8) -> Stop {
    let mut s = *src;
    let end = s.add(len);
    let mut p = *dst;
    loop {
        if matches!(*state, NONE | EQ | CRLF) {
            let mut st = (*state == EQ) as u32 | ((*state == CRLF) as u32) << 1;
            let mut n = end.offset_from(s) as usize / 32;
            blocks(&mut s, &mut p, &mut n, &mut st);
            *state = match st {
                0 => NONE,
                1 => EQ,
                _ => CRLF,
            };
        }
        let left = end.offset_from(s) as usize;
        if left == 0 {
            *src = s;
            *dst = p;
            return Stop::More;
        }
        let (mut s2, mut p2) = (s, p);
        let stop = scalar(&mut s2, &mut p2, left.min(32), state);
        (s, p) = (s2, p2);
        if stop != Stop::More {
            *src = s;
            *dst = p;
            return stop;
        }
    }
}
