//! yEnc: decoding with NNTP dot-unstuffing as bytes arrive, CRC32, and the `=ybegin`,
//! `=ypart` and `=yend` lines around the data. Decoding and CRC run on the `yenc` crate,
//! or on rapidyenc after [`set_backend`].

mod lines;
mod rapidyenc;

pub use lines::{Begin, End, part_range};

use std::ffi::c_int;
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    Native,
    Rapidyenc,
}

static BACKEND: AtomicU8 = AtomicU8::new(Backend::Native as u8);

/// Decoders made before keep the backend they started on.
pub fn set_backend(backend: Backend) {
    BACKEND.store(backend as u8, Ordering::Relaxed);
}

pub fn backend() -> Backend {
    if BACKEND.load(Ordering::Relaxed) == Backend::Rapidyenc as u8 {
        Backend::Rapidyenc
    } else {
        Backend::Native
    }
}

/// The CRC32 of `data` continuing from `crc` (0 to start).
pub fn crc32(data: &[u8], crc: u32) -> u32 {
    match backend() {
        Backend::Native => ::yenc::crc32(data, crc),
        Backend::Rapidyenc => rapidyenc::crc32(data, crc),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// Input ran out.
    More,
    /// A line starting `=y` began; its `=y` was read.
    Control,
    /// The article's `.` line was read.
    Article,
}

/// Decodes an article's data lines, split anywhere, until a `=y` line or the article's end.
pub struct Decoder(Inner);

enum Inner {
    Native(::yenc::Decoder),
    Rapidyenc(c_int),
}

impl Decoder {
    /// Starts at the beginning of a line.
    pub fn new() -> Decoder {
        Decoder(match backend() {
            Backend::Native => Inner::Native(::yenc::Decoder::new()),
            Backend::Rapidyenc => {
                rapidyenc::init();
                Inner::Rapidyenc(0)
            }
        })
    }

    /// Decodes `src` into `dst`, which must be at least as long; returns the bytes read,
    /// the bytes written, and why it stopped.
    pub fn decode(&mut self, src: &[u8], dst: &mut [u8]) -> (usize, usize, Stop) {
        match &mut self.0 {
            Inner::Native(decoder) => {
                let (read, written, stop) = decoder.decode(src, dst);
                (read, written, native_stop(stop))
            }
            Inner::Rapidyenc(state) => rapidyenc::decode(state, src, dst),
        }
    }

    /// [`Decoder::decode`], also returning the CRC32 of the bytes written continuing from
    /// `crc`.
    pub fn decode_crc(&mut self, src: &[u8], dst: &mut [u8], crc: u32) -> (usize, usize, Stop, u32) {
        match &mut self.0 {
            Inner::Native(decoder) => {
                let (read, written, stop, crc) = decoder.decode_crc(src, dst, crc);
                (read, written, native_stop(stop), crc)
            }
            Inner::Rapidyenc(state) => {
                let (read, written, stop) = rapidyenc::decode(state, src, dst);
                (read, written, stop, rapidyenc::crc32(&dst[..written], crc))
            }
        }
    }
}

fn native_stop(stop: ::yenc::Stop) -> Stop {
    match stop {
        ::yenc::Stop::More => Stop::More,
        ::yenc::Stop::Control => Stop::Control,
        ::yenc::Stop::Article => Stop::Article,
    }
}

impl Default for Decoder {
    fn default() -> Decoder {
        Decoder::new()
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

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// Data lines as a poster writes them, dot-stuffed, with stray raw bytes, then a `=y`
    /// line or the article's end.
    fn article(rng: &mut Rng) -> Vec<u8> {
        let mut out = Vec::new();
        let mut column = 0;
        for _ in 0..rng.below(20_000) {
            if rng.below(200) == 0 {
                out.push(rng.next() as u8);
                continue;
            }
            let o = (rng.next() as u8).wrapping_add(42);
            let start = column == 0;
            if matches!(o, 0 | b'\n' | b'\r' | b'=') || (start && rng.below(2) == 0 && matches!(o, b'.' | b'\t' | b' ')) {
                out.extend([b'=', o.wrapping_add(64)]);
                column += 2;
            } else {
                if start && o == b'.' {
                    out.push(b'.');
                }
                out.push(o);
                column += 1;
            }
            if column >= 128 {
                out.extend(b"\r\n");
                column = 0;
            }
        }
        out.extend(if rng.below(2) == 0 { &b"\r\n=yend size=1\r\n"[..] } else { &b"\r\n.\r\n"[..] });
        out
    }

    #[test]
    fn backends_agree() {
        rapidyenc::init();
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for _ in 0..300 {
            let input = article(&mut rng);
            let mut native = Decoder(Inner::Native(::yenc::Decoder::new()));
            let mut theirs = Decoder(Inner::Rapidyenc(0));
            let (mut a, mut b) = (vec![0; input.len()], vec![0; input.len()]);
            let (mut at, mut wa, mut wb, mut ca, mut cb) = (0, 0, 0, 0, 0);
            while at < input.len() {
                let n = (1 + rng.below(3000) as usize).min(input.len() - at);
                let chunk = &input[at..at + n];
                let (ra, na, sa, crc) = native.decode_crc(chunk, &mut a[wa..wa + n], ca);
                ca = crc;
                let (rb, nb, sb, crc) = theirs.decode_crc(chunk, &mut b[wb..wb + n], cb);
                cb = crc;
                assert_eq!((ra, na, sa), (rb, nb, sb), "at {at} of {}", input.len());
                assert_eq!(a[wa..wa + na], b[wb..wb + nb]);
                (wa, wb) = (wa + na, wb + nb);
                at += ra;
                if sa != Stop::More {
                    break;
                }
            }
            assert_eq!(ca, cb);
        }
        for len in [0, 1, 7, 64, 1000, 4096, 16_001, 100_000] {
            let data: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
            let crc = rng.next() as u32;
            assert_eq!(::yenc::crc32(&data, crc), rapidyenc::crc32(&data, crc), "len {len}");
        }
    }
}
