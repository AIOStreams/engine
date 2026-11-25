use super::Stop;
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
pub(super) fn init() {
    static ONCE: Once = Once::new();
    // SAFETY: the init functions only set rapidyenc's globals, and `Once` runs them once.
    ONCE.call_once(|| unsafe {
        rapidyenc_decode_init();
        rapidyenc_crc_init();
    });
}

pub(super) fn crc32(data: &[u8], crc: u32) -> u32 {
    init();
    // SAFETY: reads `data` only.
    unsafe { rapidyenc_crc(data.as_ptr().cast(), data.len(), crc) }
}

pub(super) fn decode(state: &mut c_int, src: &[u8], dst: &mut [u8]) -> (usize, usize, Stop) {
    assert!(dst.len() >= src.len());
    let mut from = src.as_ptr().cast::<c_void>();
    let mut to = dst.as_mut_ptr().cast::<c_void>();
    // SAFETY: rapidyenc reads at most `src.len()` bytes and writes at most as many into
    // `dst`, which is at least that long; both pointers only move forward within them.
    let end = unsafe { rapidyenc_decode_incremental(&mut from, &mut to, src.len(), state) };
    let read = from as usize - src.as_ptr() as usize;
    let written = to as usize - dst.as_ptr() as usize;
    let stop = match end {
        0 => Stop::More,
        1 => Stop::Control,
        _ => Stop::Article,
    };
    (read, written, stop)
}
