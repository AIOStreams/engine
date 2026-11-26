//! yEnc decoding with NNTP dot-unstuffing as bytes arrive, and CRC32, with kernels picked
//! for the CPU at runtime.
//!
//! A Rust translation of rapidyenc by animetosho (public domain, or CC0 where that isn't
//! recognised): <https://github.com/animetosho/rapidyenc>. The x86 CRC folding derives from
//! Intel's zlib patch by way of zlib-ng and keeps its notice in `crc/x86.rs`.

#![allow(unsafe_op_in_unsafe_fn)]

mod crc;
mod decode;

pub use crc::{CrcKernel, crc32};
pub use decode::{Decoder, Kernel, Stop};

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

    /// Every kernel this CPU runs decodes as the scalar one does, split anywhere.
    #[test]
    fn kernels_agree() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for _ in 0..300 {
            let input = article(&mut rng);
            let splits: Vec<usize> = (0..input.len()).map(|_| 1 + rng.below(3000) as usize).collect();
            let run_split = |kernel: Kernel, fused: bool, splits: &[usize]| {
                let mut d = Decoder::with_kernel(kernel)?;
                let (mut out, mut at, mut written, mut crc, mut stops) = (vec![0; input.len()], 0, 0, 0, Vec::new());
                for &n in splits {
                    let chunk = &input[at..(at + n).min(input.len())];
                    let (read, n, stop) = match fused {
                        true => {
                            let (read, n, stop, c) = d.decode_crc(chunk, &mut out[written..written + chunk.len()], crc);
                            crc = c;
                            (read, n, stop)
                        }
                        false => d.decode(chunk, &mut out[written..written + chunk.len()]),
                    };
                    stops.push((read, n, stop));
                    (at, written) = (at + read, written + n);
                    if stop != Stop::More || at == input.len() {
                        break;
                    }
                }
                out.truncate(written);
                Some((out, stops, fused.then_some(crc)))
            };
            let run = |kernel: Kernel, fused: bool| run_split(kernel, fused, &splits);
            let (want, want_stops, _) = run(Kernel::Scalar, false).expect("scalar runs everywhere");
            let (whole, ..) = run_split(Kernel::Scalar, false, &[input.len()]).expect("scalar runs everywhere");
            assert!(whole == want, "scalar split");
            let want_crc = reference_crc(&want, 0);
            for kernel in Kernel::ALL {
                for fused in [false, true] {
                    let Some((out, stops, crc)) = run(kernel, fused) else { continue };
                    assert_eq!(stops, want_stops, "{kernel:?} fused {fused}");
                    assert!(out == want, "{kernel:?} fused {fused}");
                    assert!(crc.is_none_or(|c| c == want_crc), "{kernel:?} CRC");
                }
            }
        }
    }

    fn reference_crc(data: &[u8], crc: u32) -> u32 {
        let mut c = !crc;
        for &b in data {
            c ^= b as u32;
            for _ in 0..8 {
                c = (c >> 1) ^ (0xedb8_8320 & (c & 1).wrapping_neg());
            }
        }
        !c
    }

    #[test]
    fn crc_kernels_agree() {
        let mut rng = Rng(0x2545_f491_4f6c_dd1d);
        for len in [0, 1, 7, 15, 16, 17, 63, 64, 65, 255, 1000, 4096, 16_001, 100_000] {
            let data: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
            let crc = rng.next() as u32;
            let want = reference_crc(&data, crc);
            for kernel in CrcKernel::ALL.into_iter().filter(|k| k.supported()) {
                assert_eq!(kernel.crc32(&data, crc), want, "{kernel:?} len {len}");
                let split = len / 3;
                assert_eq!(kernel.crc32(&data[split..], kernel.crc32(&data[..split], crc)), want, "{kernel:?} chained {len}");
            }
        }
    }
}
