//! yEnc through rapidyenc: decoding with NNTP dot-unstuffing as bytes arrive, CRC32, and
//! the `=ybegin`, `=ypart` and `=yend` lines around the data.

mod lines;

pub use lines::{Begin, End, part_range};

use std::ffi::{c_int, c_void};
use std::sync::Once;

unsafe extern "C" {
    fn rapidyenc_decode_init();
    fn rapidyenc_decode_incremental(
        src: *mut *const c_void,
        dest: *mut *mut c_void,
        len: usize,
        state: *mut c_int,
    ) -> c_int;
    fn rapidyenc_crc_init();
    fn rapidyenc_crc(src: *const c_void, len: usize, init: u32) -> u32;
}

/// rapidyenc picks its kernels for the CPU once.
fn init() {
    static ONCE: Once = Once::new();
    // SAFETY: the init functions only set rapidyenc's globals, and `Once` runs them once.
    ONCE.call_once(|| unsafe {
        rapidyenc_decode_init();
        rapidyenc_crc_init();
    });
}

/// The CRC32 of `data` continuing from `crc` (0 to start).
pub fn crc32(data: &[u8], crc: u32) -> u32 {
    init();
    // SAFETY: reads `data` only.
    unsafe { rapidyenc_crc(data.as_ptr().cast(), data.len(), crc) }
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
pub struct Decoder {
    state: c_int,
}

impl Decoder {
    /// Starts at the beginning of a line.
    pub fn new() -> Decoder {
        init();
        Decoder { state: 0 }
    }

    /// Decodes `src` into `dst`, which must be at least as long; returns the bytes read,
    /// the bytes written, and why it stopped.
    pub fn decode(&mut self, src: &[u8], dst: &mut [u8]) -> (usize, usize, Stop) {
        assert!(dst.len() >= src.len());
        let mut from = src.as_ptr().cast::<c_void>();
        let mut to = dst.as_mut_ptr().cast::<c_void>();
        // SAFETY: rapidyenc reads at most `src.len()` bytes and writes at most as many into
        // `dst`, which is at least that long; both pointers only move forward within them.
        let end = unsafe {
            rapidyenc_decode_incremental(&mut from, &mut to, src.len(), &mut self.state)
        };
        let read = from as usize - src.as_ptr() as usize;
        let written = to as usize - dst.as_ptr() as usize;
        let stop = match end {
            0 => Stop::More,
            1 => Stop::Control,
            _ => Stop::Article,
        };
        (read, written, stop)
    }
}

impl Default for Decoder {
    fn default() -> Decoder {
        Decoder::new()
    }
}
