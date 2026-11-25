//! The ARMv8 CRC32 instructions in 32-bit mode, which ARMv8 cores running a 32-bit system
//! have. In `asm!`, since no 32-bit ARM target enables them.

use std::arch::asm;
use std::ffi::c_ulong;

unsafe extern "C" {
    fn getauxval(kind: c_ulong) -> c_ulong;
}

pub(super) fn supported() -> bool {
    const AT_HWCAP2: c_ulong = 26;
    const HWCAP2_CRC32: c_ulong = 1 << 4;
    // SAFETY: getauxval only reads the auxiliary vector.
    unsafe { getauxval(AT_HWCAP2) & HWCAP2_CRC32 != 0 }
}

// `.arch` holds only within its own `asm!` block.
macro_rules! step {
    ($op:literal, $crc:ident, $v:expr) => {
        asm!(
            ".arch armv8-a",
            ".arch_extension crc",
            concat!($op, " {c}, {c}, {v}"),
            c = inout(reg) $crc,
            v = in(reg) $v,
            options(pure, nomem, nostack, preserves_flags),
        )
    };
}

pub(super) unsafe fn crc32(data: &[u8], init: u32) -> u32 {
    let mut crc = !init;
    let mut src = data.as_ptr();
    let end = src.add(data.len());
    while src < end && src as usize & 3 != 0 {
        step!("crc32b", crc, *src as u32);
        src = src.add(1);
    }
    while end.offset_from(src) >= 16 {
        let w = src as *const u32;
        let (a, b, c, d) = (w.read(), w.add(1).read(), w.add(2).read(), w.add(3).read());
        asm!(
            ".arch armv8-a",
            ".arch_extension crc",
            "crc32w {crc}, {crc}, {a}",
            "crc32w {crc}, {crc}, {b}",
            "crc32w {crc}, {crc}, {c}",
            "crc32w {crc}, {crc}, {d}",
            crc = inout(reg) crc,
            a = in(reg) u32::from_le(a),
            b = in(reg) u32::from_le(b),
            c = in(reg) u32::from_le(c),
            d = in(reg) u32::from_le(d),
            options(pure, nomem, nostack, preserves_flags),
        );
        src = src.add(16);
    }
    while end.offset_from(src) >= 4 {
        step!("crc32w", crc, u32::from_le((src as *const u32).read()));
        src = src.add(4);
    }
    while src < end {
        step!("crc32b", crc, *src as u32);
        src = src.add(1);
    }
    !crc
}
