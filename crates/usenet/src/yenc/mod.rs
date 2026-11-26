//! yEnc: decoding with NNTP dot-unstuffing as bytes arrive, CRC32, and the `=ybegin`,
//! `=ypart` and `=yend` lines around the data.

mod lines;

pub use ::yenc::{Decoder, Stop, crc32};
pub use lines::{Begin, End, part_range};
