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
