//! The decoder: a scalar state machine for the edges of each call, and a driver that runs a
//! SIMD kernel over the aligned middle.

#![cfg_attr(not(any(target_arch = "x86_64", target_arch = "aarch64")), allow(dead_code))]

#[cfg(target_arch = "aarch64")]
mod neon;
#[cfg(target_arch = "arm")]
mod neon32;
mod tables;
#[cfg(target_arch = "x86_64")]
mod x86;

use std::sync::OnceLock;
use tables::Row;

// What the last bytes read were, which decides how the next call reads its first bytes.
// The values are rapidyenc's, so states compare across the two.
const CRLF: u8 = 0;
const EQ: u8 = 1;
const CR: u8 = 2;
const NONE: u8 = 3;
const CRLFDT: u8 = 4;
const CRLFDTCR: u8 = 5;
/// `\r\n=`, or `\r\n.=`.
const CRLFEQ: u8 = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// Input ran out.
    More,
    /// A line starting `=y` began; its `=y` was read.
    Control,
    /// The article's `.` line was read.
    Article,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kernel {
    Scalar,
    Sse2,
    Ssse3,
    /// SSE4.1 and POPCNT, VEX-encoded.
    Avx,
    /// AVX2 with BMI1, BMI2 and LZCNT.
    Avx2,
    /// AVX-512 VBMI2, VL and BW on 256-bit vectors.
    Vbmi2,
    /// Advanced SIMD on AArch64; NEON in `asm!` on 32-bit ARM.
    Neon,
}

type DecodeFn = unsafe fn(&mut *const u8, &mut *mut u8, usize, &mut u8) -> Stop;
type DecodeCrcFn = unsafe fn(&mut *const u8, &mut *mut u8, usize, &mut u8, &mut u32) -> Stop;

impl Kernel {
    pub const ALL: [Kernel; 7] = [
        Kernel::Scalar,
        Kernel::Sse2,
        Kernel::Ssse3,
        Kernel::Avx,
        Kernel::Avx2,
        Kernel::Vbmi2,
        Kernel::Neon,
    ];

    pub fn best() -> Kernel {
        static BEST: OnceLock<Kernel> = OnceLock::new();
        *BEST.get_or_init(|| {
            #[cfg(target_arch = "x86_64")]
            return x86::best();
            #[cfg(target_arch = "aarch64")]
            if std::arch::is_aarch64_feature_detected!("neon") {
                return Kernel::Neon;
            }
            #[cfg(target_arch = "arm")]
            if neon32::supported() {
                return Kernel::Neon;
            }
            #[allow(unreachable_code)]
            Kernel::Scalar
        })
    }

    pub fn supported(self) -> bool {
        static SUPPORTED: OnceLock<[bool; 7]> = OnceLock::new();
        SUPPORTED.get_or_init(|| Kernel::ALL.map(Kernel::detect))[self as usize]
    }

    fn detect(self) -> bool {
        match self {
            Kernel::Scalar => true,
            #[cfg(target_arch = "x86_64")]
            Kernel::Sse2 | Kernel::Ssse3 | Kernel::Avx | Kernel::Avx2 | Kernel::Vbmi2 => {
                x86::supported(self)
            }
            #[cfg(target_arch = "aarch64")]
            Kernel::Neon => std::arch::is_aarch64_feature_detected!("neon"),
            #[cfg(target_arch = "arm")]
            Kernel::Neon => neon32::supported(),
            #[allow(unreachable_patterns)]
            _ => false,
        }
    }

    fn entry(self) -> Option<DecodeFn> {
        if !self.supported() {
            return None;
        }
        Some(match self {
            Kernel::Scalar => scalar,
            #[cfg(target_arch = "x86_64")]
            Kernel::Sse2 => x86::sse2,
            #[cfg(target_arch = "x86_64")]
            Kernel::Ssse3 => x86::ssse3,
            #[cfg(target_arch = "x86_64")]
            Kernel::Avx => x86::avx,
            #[cfg(target_arch = "x86_64")]
            Kernel::Avx2 => x86::avx2,
            #[cfg(target_arch = "x86_64")]
            Kernel::Vbmi2 => x86::vbmi2,
            #[cfg(target_arch = "aarch64")]
            Kernel::Neon => neon::decode,
            #[cfg(target_arch = "arm")]
            Kernel::Neon => neon32::decode,
            #[allow(unreachable_patterns)]
            _ => return None,
        })
    }

    /// The kernel with the CRC folded into its loop, where there is one.
    fn fused(self) -> Option<DecodeCrcFn> {
        if !self.supported() {
            return None;
        }
        match self {
            #[cfg(target_arch = "aarch64")]
            Kernel::Neon if crate::CrcKernel::Arm.supported() => Some(neon::decode_crc),
            _ => None,
        }
    }
}

/// Decodes an article's data lines, split anywhere, until a `=y` line or the article's end.
#[derive(Clone)]
pub struct Decoder {
    state: u8,
    kernel: DecodeFn,
    fused: Option<DecodeCrcFn>,
}

impl Decoder {
    /// Starts at the beginning of a line.
    pub fn new() -> Decoder {
        Decoder::with_kernel(Kernel::best()).expect("the best kernel runs here")
    }

    /// A decoder on a given kernel, if this CPU runs it.
    pub fn with_kernel(kernel: Kernel) -> Option<Decoder> {
        Some(Decoder { state: CRLF, kernel: kernel.entry()?, fused: kernel.fused() })
    }

    /// Decodes `src` into `dst`, which must be at least as long; returns the bytes read,
    /// the bytes written, and why it stopped. Bytes of `dst` past those written may change.
    pub fn decode(&mut self, src: &[u8], dst: &mut [u8]) -> (usize, usize, Stop) {
        assert!(dst.len() >= src.len());
        let mut from = src.as_ptr();
        let mut to = dst.as_mut_ptr();
        // SAFETY: the kernels read only `src` and write only within `dst`'s first `src.len()`
        // bytes, since no byte read writes more than one.
        unsafe {
            let stop = (self.kernel)(&mut from, &mut to, src.len(), &mut self.state);
            (from.offset_from(src.as_ptr()) as usize, to.offset_from(dst.as_ptr()) as usize, stop)
        }
    }

    /// [`Decoder::decode`], also returning the CRC32 of the bytes written continuing from
    /// `crc`, taken in the same pass where the kernel can.
    pub fn decode_crc(&mut self, src: &[u8], dst: &mut [u8], crc: u32) -> (usize, usize, Stop, u32) {
        let Some(fused) = self.fused else {
            let (read, written, stop) = self.decode(src, dst);
            return (read, written, stop, crate::crc32(&dst[..written], crc));
        };
        assert!(dst.len() >= src.len());
        let mut from = src.as_ptr();
        let mut to = dst.as_mut_ptr();
        let mut crc = crc;
        // SAFETY: as in `decode`; the CRC reads only bytes the kernel has written.
        unsafe {
            let stop = fused(&mut from, &mut to, src.len(), &mut self.state, &mut crc);
            (from.offset_from(src.as_ptr()) as usize, to.offset_from(dst.as_ptr()) as usize, stop, crc)
        }
    }

    /// The carried state, as rapidyenc numbers it.
    #[doc(hidden)]
    pub fn state(&self) -> u8 {
        self.state
    }

    #[doc(hidden)]
    pub fn set_state(&mut self, state: u8) {
        assert!(state <= CRLFEQ);
        self.state = state;
    }
}

impl Default for Decoder {
    fn default() -> Decoder {
        Decoder::new()
    }
}

const LO: u64 = 0x0101_0101_0101_0101;
const HI: u64 = 0x8080_8080_8080_8080;

/// High bit set in the first zero byte and maybe ones after it.
#[inline(always)]
fn zero_bytes(v: u64) -> u64 {
    v.wrapping_sub(LO) & !v & HI
}

/// Marks `=`, `\r` and `\n`; the lowest mark is always exact.
#[inline(always)]
fn specials(w: u64) -> u64 {
    zero_bytes(w ^ (LO * b'=' as u64)) | zero_bytes(w ^ (LO * b'\r' as u64)) | zero_bytes(w ^ (LO * b'\n' as u64))
}

/// Subtracts 42 from each byte.
#[inline(always)]
fn sub42(w: u64) -> u64 {
    ((w | HI) - LO * 42) ^ ((w ^ !(LO * 42)) & HI)
}

/// Decodes `len` bytes from `*src` into `*dst`, advancing both, until the input runs out, a
/// line starts `=y` (read through the `y`), or the article's `.` line ends.
pub(crate) unsafe fn scalar(src: &mut *const u8, dst: &mut *mut u8, len: usize, state: &mut u8) -> Stop {
    if len == 0 {
        return Stop::More;
    }
    let es = src.add(len);
    let mut p = *dst;
    let mut i = -(len as isize);
    macro_rules! at {
        ($k:expr) => {
            *es.offset($k)
        };
    }
    macro_rules! put {
        ($v:expr) => {{
            *p = $v;
            p = p.add(1);
        }};
    }
    macro_rules! check_end {
        ($s:expr) => {
            if i == 0 {
                *state = $s;
                *src = es;
                *dst = p;
                return Stop::More;
            }
        };
    }
    macro_rules! stop {
        ($s:expr, $stop:expr) => {{
            *state = $s;
            *src = es.offset(i + 1);
            *dst = p;
            return $stop;
        }};
    }

    #[derive(Clone, Copy)]
    enum At {
        CrlfEq,
        Eq,
        Cr,
        Crlf,
        CrlfDt,
        CrlfDtCr,
        Lines,
    }
    let mut at = match *state {
        CRLFEQ => At::CrlfEq,
        EQ => At::Eq,
        CR => At::Cr,
        CRLF => At::Crlf,
        CRLFDT => At::CrlfDt,
        CRLFDTCR => At::CrlfDtCr,
        _ => At::Lines,
    };
    loop {
        at = match at {
            At::CrlfEq => {
                if at!(i) == b'y' {
                    stop!(NONE, Stop::Control);
                }
                At::Eq
            }
            At::Eq => {
                let c = at!(i);
                put!(c.wrapping_sub(42 + 64));
                i += 1;
                if c != b'\r' {
                    At::Lines
                } else {
                    check_end!(CR);
                    At::Cr
                }
            }
            At::Cr => {
                if at!(i) != b'\n' {
                    At::Lines
                } else {
                    i += 1;
                    check_end!(CRLF);
                    At::Crlf
                }
            }
            At::Crlf => {
                if at!(i) == b'.' {
                    i += 1;
                    check_end!(CRLFDT);
                    At::CrlfDt
                } else if at!(i) == b'=' {
                    i += 1;
                    check_end!(CRLFEQ);
                    At::CrlfEq
                } else {
                    At::Lines
                }
            }
            At::CrlfDt => {
                if at!(i) == b'\r' {
                    i += 1;
                    check_end!(CRLFDTCR);
                    At::CrlfDtCr
                } else if at!(i) == b'=' {
                    i += 1;
                    check_end!(CRLFEQ);
                    At::CrlfEq
                } else {
                    At::Lines
                }
            }
            At::CrlfDtCr => {
                if at!(i) == b'\n' {
                    stop!(CRLF, Stop::Article);
                }
                At::Lines
            }
            At::Lines => break,
        };
    }

    // The last two bytes are left for after the loop, which can look two ahead.
    while i < -2 {
        if i <= -10 {
            let w = u64::from_le((es.offset(i) as *const u64).read_unaligned());
            (p as *mut u64).write_unaligned(sub42(w).to_le());
            let m = specials(w);
            if m == 0 {
                p = p.add(8);
                i += 8;
                continue;
            }
            let k = m.trailing_zeros() as usize / 8;
            p = p.add(k);
            i += k as isize;
        }
        let c = at!(i);
        match c {
            b'\r' => {
                if at!(i + 1) == b'\n' {
                    if at!(i + 2) == b'.' {
                        i += 3;
                        check_end!(CRLFDT);
                        if at!(i) == b'\r' {
                            i += 1;
                            check_end!(CRLFDTCR);
                            if at!(i) == b'\n' {
                                stop!(CRLF, Stop::Article);
                            }
                            i -= 1;
                        } else if at!(i) == b'=' {
                            i += 1;
                            check_end!(CRLFEQ);
                            if at!(i) == b'y' {
                                stop!(NONE, Stop::Control);
                            }
                            let c = at!(i);
                            put!(c.wrapping_sub(42 + 64));
                            i -= (c == b'\r') as isize;
                        } else {
                            i -= 1;
                        }
                    } else if at!(i + 2) == b'=' {
                        i += 3;
                        check_end!(CRLFEQ);
                        if at!(i) == b'y' {
                            stop!(NONE, Stop::Control);
                        }
                        let c = at!(i);
                        put!(c.wrapping_sub(42 + 64));
                        i -= (c == b'\r') as isize;
                    }
                }
            }
            b'\n' => {}
            b'=' => {
                // An escaped `\r` is read again as a line end.
                let c = at!(i + 1);
                put!(c.wrapping_sub(42 + 64));
                i += (c != b'\r') as isize;
            }
            _ => put!(c.wrapping_sub(42)),
        }
        i += 1;
    }
    *state = NONE;

    if i == -2 {
        let c = at!(i);
        match c {
            b'\r' => {
                if at!(i + 1) == b'\n' {
                    *state = CRLF;
                    *src = es;
                    *dst = p;
                    return Stop::More;
                }
            }
            b'\n' => {}
            b'=' => {
                let c = at!(i + 1);
                put!(c.wrapping_sub(42 + 64));
                i += (c != b'\r') as isize;
            }
            _ => put!(c.wrapping_sub(42)),
        }
        i += 1;
    }
    if i == -1 {
        match at!(i) {
            b'\n' => {}
            b'\r' => *state = CR,
            b'=' => *state = EQ,
            c => put!(c.wrapping_sub(42)),
        }
    }
    *src = es;
    *dst = p;
    Stop::More
}

/// A SIMD kernel over whole blocks of `WIDTH` bytes.
pub(crate) trait Simd {
    const WIDTH: usize;

    /// Decodes the `len` bytes before `end`, a multiple of `WIDTH` starting aligned to it.
    /// On finding a terminator it stops before its block and sets `len` to the bytes read.
    unsafe fn run<S: Sink>(
        end: *const u8,
        len: &mut isize,
        p: &mut *mut u8,
        esc_first: &mut u8,
        next_mask: &mut u16,
        lut: *const Row,
        sink: &mut S,
    );
}

/// Takes decoded output as a kernel writes it, after each block.
pub(crate) trait Sink {
    /// The output written so far ends at `end`.
    unsafe fn pump(&mut self, end: *const u8);
}

pub(crate) struct NoSink;

impl Sink for NoSink {
    #[inline(always)]
    unsafe fn pump(&mut self, _: *const u8) {}
}

/// Scalar up to the first aligned block, the kernel over the blocks, scalar for the rest.
#[inline(always)]
pub(crate) unsafe fn simd<K: Simd, S: Sink>(
    src: &mut *const u8,
    dst: &mut *mut u8,
    mut len: usize,
    state: &mut u8,
    lut: *const Row,
    sink: &mut S,
) -> Stop {
    let width = K::WIDTH;
    if len <= width * 2 {
        return scalar(src, dst, len, state);
    }
    let misalign = *src as usize & (width - 1);
    if misalign != 0 {
        let head = width - misalign;
        len -= head;
        let stop = scalar(src, dst, head, state);
        if stop != Stop::More {
            return stop;
        }
    }
    // The kernel looks up to 4 bytes past its blocks.
    let tail = width + 3;
    if len > tail {
        let s = *src;
        let b = |k: usize| *s.add(k);
        let mut next_mask = 0u16;
        // Sequences begun in the bytes before.
        match *state {
            CRLF => {
                if b(0) == b'.' {
                    next_mask = 1;
                    if b(1) == b'\r' && b(2) == b'\n' {
                        *src = s.add(3);
                        *state = CRLF;
                        return Stop::Article;
                    }
                    if b(1) == b'=' && b(2) == b'y' {
                        *src = s.add(3);
                        *state = NONE;
                        return Stop::Control;
                    }
                } else if b(0) == b'=' && b(1) == b'y' {
                    *src = s.add(2);
                    *state = NONE;
                    return Stop::Control;
                }
            }
            CR => {
                if b(0) == b'\n' && b(1) == b'.' {
                    next_mask = 2;
                    if b(2) == b'\r' && b(3) == b'\n' {
                        *src = s.add(4);
                        *state = CRLF;
                        return Stop::Article;
                    }
                    if b(2) == b'=' && b(3) == b'y' {
                        *src = s.add(4);
                        *state = NONE;
                        return Stop::Control;
                    }
                } else if b(0) == b'\n' && b(1) == b'=' && b(2) == b'y' {
                    *src = s.add(3);
                    *state = NONE;
                    return Stop::Control;
                }
            }
            CRLFDT => {
                if b(0) == b'\r' && b(1) == b'\n' {
                    *src = s.add(2);
                    *state = CRLF;
                    return Stop::Article;
                }
                if b(0) == b'=' && b(1) == b'y' {
                    *src = s.add(2);
                    *state = NONE;
                    return Stop::Control;
                }
            }
            CRLFDTCR if b(0) == b'\n' => {
                *src = s.add(1);
                *state = CRLF;
                return Stop::Article;
            }
            CRLFEQ if b(0) == b'y' => {
                *src = s.add(1);
                *state = NONE;
                return Stop::Control;
            }
            _ => {}
        }
        let mut esc_first = (*state == EQ || *state == CRLFEQ) as u8;
        let mut n = (len - tail) as isize;
        n = (n + width as isize - 1) & !(width as isize - 1);
        let mut p = *dst;
        K::run(s.offset(n), &mut n, &mut p, &mut esc_first, &mut next_mask, lut, sink);
        *state = if esc_first != 0 {
            EQ
        } else if next_mask == 1 {
            CRLF
        } else if next_mask == 2 {
            CR
        } else {
            NONE
        };
        *src = s.offset(n);
        len -= n as usize;
        *dst = p;
    }
    if len != 0 {
        return scalar(src, dst, len, state);
    }
    Stop::More
}

/// Where the kernel's blocks end: 1 when the next byte is a line's leading `.`, 2 when the
/// one after is.
#[inline(always)]
unsafe fn next_mask_tail(end: *const u8, len: isize, next_mask: &mut u16) {
    if len != 0 {
        let b = |k: isize| *end.offset(k);
        *next_mask = if b(-2) == b'\r' && b(-1) == b'\n' && b(0) == b'.' {
            1
        } else if b(-1) == b'\r' && b(0) == b'\n' && b(1) == b'.' {
            2
        } else {
            0
        };
    }
}

/// The same for a block the kernel stopped before, from its mask of bytes to drop.
#[inline(always)]
unsafe fn next_mask_at(block: *const u8, mask: u64) -> u16 {
    if *block == b'.' {
        return (mask & 1) as u16;
    }
    if *block.add(1) == b'.' {
        return (mask & 2) as u16;
    }
    0
}

/// Resolves runs of `=`: in each run every other one escapes the next byte.
#[inline(always)]
fn fix_eq_mask<T>(mask: T, mask_shift1: T) -> T
where
    T: Copy
        + std::ops::BitAnd<Output = T>
        + std::ops::Not<Output = T>
        + std::ops::BitXor<Output = T>
        + WrappingAdd
        + Even,
{
    let start = mask & !mask_shift1;
    let odd_groups = mask.wrapping_add(start & T::EVEN);
    (odd_groups ^ T::EVEN) & mask
}

trait WrappingAdd {
    fn wrapping_add(self, other: Self) -> Self;
}

trait Even {
    const EVEN: Self;
}

macro_rules! mask_int {
    ($($t:ty),*) => {$(
        impl WrappingAdd for $t {
            #[inline(always)]
            fn wrapping_add(self, other: $t) -> $t {
                <$t>::wrapping_add(self, other)
            }
        }
        impl Even for $t {
            const EVEN: $t = 0x5555_5555_5555_5555u64 as $t;
        }
    )*};
}
mask_int!(u32, u64);
