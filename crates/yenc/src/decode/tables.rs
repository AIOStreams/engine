use std::sync::OnceLock;

#[repr(C, align(16))]
#[derive(Clone, Copy)]
pub(crate) struct Row(pub [u8; 16]);

/// For each 15-bit mask of bytes to drop from 16, the shuffle packing the kept ones to the
/// front. The 16th byte always comes last; the next store overwrites it when it's dropped.
pub(crate) fn compact() -> *const Row {
    static TABLE: OnceLock<Box<[Row]>> = OnceLock::new();
    TABLE
        .get_or_init(|| {
            (0..32768u32)
                .map(|mask| {
                    let mut row = [0x80u8; 16];
                    let mut n = 0;
                    for j in 0..16 {
                        if mask >> j & 1 == 0 {
                            row[n] = j as u8;
                            n += 1;
                        }
                    }
                    Row(row)
                })
                .collect()
        })
        .as_ptr()
}

#[cfg(target_arch = "x86_64")]
pub(crate) struct SseTables {
    /// 8 minus the bits set in each byte.
    pub bits_inv: [u8; 256],
    /// Each bit of a byte widened to a byte of -64.
    pub eq_add: [u64; 256],
    /// For the highest dropped byte `n`, keeps bytes below it.
    pub unshuf: [Row; 16],
}

#[cfg(target_arch = "x86_64")]
pub(crate) static SSE: SseTables = {
    let mut t = SseTables { bits_inv: [0; 256], eq_add: [0; 256], unshuf: [Row([0; 16]); 16] };
    let mut i = 0;
    while i < 256 {
        t.bits_inv[i] = 8 - (i as u8).count_ones() as u8;
        let mut k = 0;
        while k < 8 {
            if i >> k & 1 != 0 {
                t.eq_add[i] |= 192 << (k * 8);
            }
            k += 1;
        }
        i += 1;
    }
    let mut n = 0;
    while n < 16 {
        let mut j = 0;
        while j < 16 {
            t.unshuf[n].0[j] = if n > j { 0xff } else { 0 };
            j += 1;
        }
        n += 1;
    }
    t
};
