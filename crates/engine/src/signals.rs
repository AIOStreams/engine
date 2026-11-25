use std::sync::atomic::{AtomicBool, Ordering};

static STOP: AtomicBool = AtomicBool::new(false);

/// Ctrl+C or a termination request: the command returns and the engine closes its
/// stores cleanly, so nothing is hashed again next run.
pub fn stopping() -> bool {
    STOP.load(Ordering::Relaxed)
}

#[cfg(unix)]
pub fn install() {
    extern "C" fn stop(_: libc::c_int) {
        STOP.store(true, Ordering::Relaxed);
    }
    let handler = stop as extern "C" fn(libc::c_int) as libc::sighandler_t;
    // SAFETY: the handler only stores to an atomic.
    unsafe {
        libc::signal(libc::SIGINT, handler);
        libc::signal(libc::SIGTERM, handler);
    }
}

#[cfg(windows)]
pub fn install() {
    unsafe extern "system" fn stop(_: u32) -> windows_sys::core::BOOL {
        STOP.store(true, Ordering::Relaxed);
        1
    }
    // SAFETY: the handler only stores to an atomic.
    unsafe {
        windows_sys::Win32::System::Console::SetConsoleCtrlHandler(Some(stop), 1);
    }
}
