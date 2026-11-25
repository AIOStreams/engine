use std::arch::aarch64::{__crc32b, __crc32d, __crc32h, __crc32w};

#[target_feature(enable = "crc")]
pub(super) unsafe fn crc32(data: &[u8], init: u32) -> u32 {
    let mut crc = !init;
    let mut src = data.as_ptr();
    let mut len = data.len() as isize;
    if len >= 16 {
        if src as usize & 1 != 0 {
            crc = __crc32b(crc, *src);
            src = src.add(1);
            len -= 1;
        }
        if src as usize & 2 != 0 {
            crc = __crc32h(crc, u16::from_le((src as *const u16).read()));
            src = src.add(2);
            len -= 2;
        }
        if src as usize & 4 != 0 {
            crc = __crc32w(crc, u32::from_le((src as *const u32).read()));
            src = src.add(4);
            len -= 4;
        }
    }
    let mut w = src as *const u64;
    let mut next = || {
        let v = u64::from_le(w.read_unaligned());
        w = w.add(1);
        v
    };
    loop {
        len -= 64;
        if len < 0 {
            break;
        }
        for _ in 0..8 {
            crc = __crc32d(crc, next());
        }
    }
    // `len` is now the remainder less 64, which keeps its low six bits.
    if len & 32 != 0 {
        for _ in 0..4 {
            crc = __crc32d(crc, next());
        }
    }
    if len & 16 != 0 {
        crc = __crc32d(crc, next());
        crc = __crc32d(crc, next());
    }
    if len & 8 != 0 {
        crc = __crc32d(crc, next());
    }
    src = w as *const u8;
    if len & 4 != 0 {
        crc = __crc32w(crc, u32::from_le((src as *const u32).read_unaligned()));
        src = src.add(4);
    }
    if len & 2 != 0 {
        crc = __crc32h(crc, u16::from_le((src as *const u16).read_unaligned()));
        src = src.add(2);
    }
    if len & 1 != 0 {
        crc = __crc32b(crc, *src);
    }
    !crc
}

/// How far the CRC trails the decoder's stores, so its loads find the bytes in cache rather
/// than waiting on stores it can't forward from.
const LAG: usize = 128;

/// The CRC of a decoder's output, 64 bytes at a time as blocks are written; needs `crc`.
pub(crate) struct Crc32Sink {
    /// Inverted, as the instructions keep it.
    crc: u32,
    pos: *const u8,
}

impl Crc32Sink {
    #[inline(always)]
    pub(crate) fn new(start: *const u8, initial: u32) -> Crc32Sink {
        Crc32Sink { crc: !initial, pos: start }
    }

    #[inline(always)]
    pub(crate) unsafe fn finish(self, end: *const u8) -> u32 {
        crc32(std::slice::from_raw_parts(self.pos, end.offset_from(self.pos) as usize), !self.crc)
    }
}

impl crate::decode::Sink for Crc32Sink {
    #[inline(always)]
    unsafe fn pump(&mut self, end: *const u8) {
        if end as usize - self.pos as usize >= LAG + 64 {
            let w = self.pos as *const u64;
            for k in 0..8 {
                self.crc = __crc32d(self.crc, u64::from_le(w.add(k).read_unaligned()));
            }
            self.pos = self.pos.add(64);
        }
    }
}