//! PAR2's GF(2^16), polynomial 0x1100b, and the multiply-accumulate a repair spends its
//! time in: rows each folded with `c * input` for a constant of their own.
//!
//! Rows are kept split: each 128-byte block holds its 64 words' low bytes, then their high
//! bytes, so each row's work is table lookups or affine transforms on whole vectors.

#![allow(unsafe_op_in_unsafe_fn)]

#[cfg(target_arch = "aarch64")]
mod neon;
#[cfg(target_arch = "x86_64")]
mod x86;

use std::sync::OnceLock;

pub const BLOCK: usize = 128;
const HALF: usize = BLOCK / 2;
/// Input multiplied into every row before the next chunk, so it stays in L1 meanwhile.
const CHUNK: usize = 16 * BLOCK;

pub struct Field {
    log: Vec<u16>,
    exp: Vec<u16>,
}

pub fn field() -> &'static Field {
    static FIELD: OnceLock<Field> = OnceLock::new();
    FIELD.get_or_init(|| {
        let (mut log, mut exp) = (vec![0u16; 65_536], vec![0u16; 131_070]);
        let mut v = 1u32;
        for (i, e) in exp[..65_535].iter_mut().enumerate() {
            *e = v as u16;
            log[v as usize] = i as u16;
            v <<= 1;
            if v & 0x1_0000 != 0 {
                v ^= 0x1_100b;
            }
        }
        exp.copy_within(..65_535, 65_535);
        Field { log, exp }
    })
}

impl Field {
    pub fn mul(&self, a: u16, b: u16) -> u16 {
        if a == 0 || b == 0 {
            return 0;
        }
        self.exp[self.log[a as usize] as usize + self.log[b as usize] as usize]
    }

    pub fn pow(&self, a: u16, e: u32) -> u16 {
        match (a, e) {
            (_, 0) => 1,
            (0, _) => 0,
            _ => self.exp[((self.log[a as usize] as u64 * e as u64) % 65_535) as usize],
        }
    }

    /// Of a nonzero element.
    pub fn inv(&self, a: u16) -> u16 {
        self.exp[65_535 - self.log[a as usize] as usize]
    }

    /// The constants of a recovery set's first `n` input slices: 2 to the powers coprime
    /// to 65535.
    pub fn constants(&self, n: usize) -> Vec<u16> {
        (1u32..65_535)
            .filter(|x| x % 3 != 0 && x % 5 != 0 && x % 17 != 0 && x % 257 != 0)
            .take(n)
            .map(|x| self.exp[x as usize])
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kernel {
    Scalar,
    /// `pshufb` split tables on 256-bit vectors.
    Avx2,
    /// `gf2p8affineqb` on 256-bit vectors.
    Gfni,
    /// `gf2p8affineqb` on 512-bit vectors.
    Gfni512,
    /// `tbl` split tables, reading posted words as `ld2` splits them.
    Neon,
}

impl Kernel {
    pub const ALL: [Kernel; 5] = [Kernel::Scalar, Kernel::Avx2, Kernel::Gfni, Kernel::Gfni512, Kernel::Neon];

    pub fn supported(self) -> bool {
        match self {
            Kernel::Scalar => true,
            #[cfg(target_arch = "x86_64")]
            Kernel::Avx2 => is_x86_feature_detected!("avx2"),
            #[cfg(target_arch = "x86_64")]
            Kernel::Gfni => is_x86_feature_detected!("avx2") && is_x86_feature_detected!("gfni"),
            #[cfg(target_arch = "x86_64")]
            Kernel::Gfni512 => is_x86_feature_detected!("avx512bw") && is_x86_feature_detected!("gfni"),
            #[cfg(target_arch = "aarch64")]
            Kernel::Neon => std::arch::is_aarch64_feature_detected!("neon"),
            #[allow(unreachable_patterns)]
            _ => false,
        }
    }

    pub fn best() -> Kernel {
        static BEST: OnceLock<Kernel> = OnceLock::new();
        *BEST.get_or_init(|| {
            [Kernel::Gfni512, Kernel::Gfni, Kernel::Avx2, Kernel::Neon].into_iter().find(|k| k.supported()).unwrap_or(Kernel::Scalar)
        })
    }
}

/// What the kernels multiply by: split tables (the low then the high result byte, for
/// each of a word's four nibbles), and `gf2p8affineqb`'s 8x8 bit matrices.
#[derive(Clone, Copy)]
#[repr(C, align(32))]
pub struct Coef {
    c: u16,
    lo: [[u8; 16]; 4],
    hi: [[u8; 16]; 4],
    /// Low to low, high to low, low to high, high to high.
    affine: [u64; 4],
}

impl Coef {
    pub fn new(c: u16) -> Coef {
        let f = field();
        let (mut lo, mut hi) = ([[0u8; 16]; 4], [[0u8; 16]; 4]);
        for n in 0..4 {
            for v in 0..16u16 {
                let p = f.mul(c, v << (4 * n));
                lo[n][v as usize] = p as u8;
                hi[n][v as usize] = (p >> 8) as u8;
            }
        }
        // Row i (byte 7 - i) masks the input bits whose parity is output bit i.
        let matrix = |input: u32, output: u32| {
            let mut m = 0u64;
            for i in 0..8 {
                let mut row = 0u8;
                for j in 0..8 {
                    if f.mul(c, 1 << (input + j)) >> (output + i) & 1 == 1 {
                        row |= 1 << j;
                    }
                }
                m |= (row as u64) << (8 * (7 - i));
            }
            m
        };
        Coef {
            c,
            lo,
            hi,
            affine: [matrix(0, 0), matrix(8, 0), matrix(0, 8), matrix(8, 8)],
        }
    }
}

/// Interleaved little-endian words into split blocks; a whole number of blocks.
pub fn split(kernel: Kernel, src: &[u8], dst: &mut [u8]) {
    assert!(src.len() == dst.len() && src.len().is_multiple_of(BLOCK));
    match kernel {
        #[cfg(target_arch = "x86_64")]
        Kernel::Avx2 | Kernel::Gfni | Kernel::Gfni512 => unsafe { x86::split(src, dst) },
        #[cfg(target_arch = "aarch64")]
        Kernel::Neon => unsafe { neon::split(src, dst) },
        _ => {
            for (s, d) in src.as_chunks::<BLOCK>().0.iter().zip(dst.as_chunks_mut::<BLOCK>().0) {
                for w in 0..HALF {
                    d[w] = s[2 * w];
                    d[HALF + w] = s[2 * w + 1];
                }
            }
        }
    }
}

/// Split blocks back into interleaved words.
pub fn join(kernel: Kernel, src: &[u8], dst: &mut [u8]) {
    assert!(src.len() == dst.len() && src.len().is_multiple_of(BLOCK));
    match kernel {
        #[cfg(target_arch = "x86_64")]
        Kernel::Avx2 | Kernel::Gfni | Kernel::Gfni512 => unsafe { x86::join(src, dst) },
        #[cfg(target_arch = "aarch64")]
        Kernel::Neon => unsafe { neon::join(src, dst) },
        _ => {
            for (s, d) in src.as_chunks::<BLOCK>().0.iter().zip(dst.as_chunks_mut::<BLOCK>().0) {
                for w in 0..HALF {
                    d[2 * w] = s[w];
                    d[2 * w + 1] = s[HALF + w];
                }
            }
        }
    }
}

/// Interleaved words as [`mul_add`] takes them: split, except for kernels that split as
/// they load.
pub fn prepare<'a>(kernel: Kernel, src: &'a [u8], scratch: &'a mut Vec<u8>) -> &'a [u8] {
    if kernel == Kernel::Neon {
        return src;
    }
    scratch.resize(src.len(), 0);
    split(kernel, src, scratch);
    scratch
}

/// A split row as [`mul_add`] takes its input.
pub fn source<'a>(kernel: Kernel, split_row: &'a [u8], scratch: &'a mut Vec<u8>) -> &'a [u8] {
    if kernel != Kernel::Neon {
        return split_row;
    }
    scratch.resize(split_row.len(), 0);
    join(kernel, split_row, scratch);
    scratch
}

/// `rows[r] ^= coefs[r] * src`: rows split, `src` as [`prepare`] gives it, whole blocks,
/// every row as long as `src`.
pub fn mul_add(kernel: Kernel, rows: &mut [&mut [u8]], coefs: &[Coef], src: &[u8]) {
    assert!(rows.len() == coefs.len() && src.len().is_multiple_of(BLOCK) && rows.iter().all(|r| r.len() == src.len()));
    assert!(kernel.supported());
    let one: unsafe fn(&mut [u8], &Coef, &[u8]) = match kernel {
        #[cfg(target_arch = "x86_64")]
        Kernel::Avx2 => x86::shuffle,
        #[cfg(target_arch = "x86_64")]
        Kernel::Gfni => x86::affine,
        #[cfg(target_arch = "x86_64")]
        Kernel::Gfni512 => x86::affine512,
        #[cfg(target_arch = "aarch64")]
        Kernel::Neon => neon::shuffle,
        _ => scalar,
    };
    for at in (0..src.len()).step_by(CHUNK) {
        let end = (at + CHUNK).min(src.len());
        for (row, coef) in rows.iter_mut().zip(coefs) {
            // SAFETY: `supported` checked that the CPU runs the kernel.
            unsafe { one(&mut row[at..end], coef, &src[at..end]) };
        }
    }
}

unsafe fn scalar(row: &mut [u8], coef: &Coef, src: &[u8]) {
    let f = field();
    for (s, d) in src.as_chunks::<BLOCK>().0.iter().zip(row.as_chunks_mut::<BLOCK>().0) {
        for w in 0..HALF {
            let p = f.mul(coef.c, u16::from_le_bytes([s[w], s[HALF + w]]));
            d[w] ^= p as u8;
            d[HALF + w] ^= (p >> 8) as u8;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
    }

    /// Every kernel this CPU runs multiplies as the scalar one does.
    #[test]
    fn kernels_agree() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let mut bytes = |n: usize| (0..n).map(|_| rng.next() as u8).collect::<Vec<u8>>();
        for (blocks, k) in [(1, 1), (3, 2), (17, 5), (64, 3)] {
            let words = bytes(blocks * BLOCK);
            let mut coefs: Vec<Coef> = bytes(2 * k).chunks(2).map(|c| Coef::new(u16::from_le_bytes([c[0], c[1]]))).collect();
            coefs[0] = Coef::new(1);
            let start: Vec<Vec<u8>> = (0..k).map(|_| bytes(blocks * BLOCK)).collect();
            let mut split_words = vec![0; words.len()];
            split(Kernel::Scalar, &words, &mut split_words);
            let mut want = start.clone();
            mul_add(Kernel::Scalar, &mut want.iter_mut().map(|r| &mut r[..]).collect::<Vec<_>>(), &coefs, &split_words);
            for kernel in Kernel::ALL.into_iter().filter(|k| k.supported()) {
                let mut got = start.clone();
                let mut scratch = Vec::new();
                let input = prepare(kernel, &words, &mut scratch);
                mul_add(kernel, &mut got.iter_mut().map(|r| &mut r[..]).collect::<Vec<_>>(), &coefs, input);
                assert!(got == want, "{kernel:?} {blocks} blocks {k} rows");
                let mut back = vec![0; words.len()];
                let mut s = vec![0; words.len()];
                split(kernel, &words, &mut s);
                join(kernel, &s, &mut back);
                assert!(back == words, "{kernel:?} split and join");
            }
        }
    }
}
