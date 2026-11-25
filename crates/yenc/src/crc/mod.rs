//! CRC32 (the zlib/yEnc polynomial), chainable across calls.

#[cfg(target_arch = "aarch64")]
pub(crate) mod arm;
#[cfg(target_arch = "arm")]
mod arm32;
mod generic;
#[cfg(target_arch = "x86_64")]
mod x86;

use std::sync::OnceLock;
use std::sync::atomic::{AtomicPtr, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrcKernel {
    /// Slice-by-4 tables, four words in flight.
    Generic,
    /// PCLMULQDQ folding, 128 bits at a time.
    Clmul,
    /// VPCLMULQDQ folding, 256 bits at a time.
    Vpclmul,
    /// The ARMv8 CRC32 instructions.
    Arm,
    /// VPCLMULQDQ folding on AVX-512 registers, 512 bits at a time.
    Vpclmul512,
}

type CrcFn = unsafe fn(&[u8], u32) -> u32;

impl CrcKernel {
    pub const ALL: [CrcKernel; 5] =
        [CrcKernel::Generic, CrcKernel::Clmul, CrcKernel::Vpclmul, CrcKernel::Arm, CrcKernel::Vpclmul512];

    pub fn best() -> CrcKernel {
        static BEST: OnceLock<CrcKernel> = OnceLock::new();
        *BEST.get_or_init(|| {
            [CrcKernel::Vpclmul512, CrcKernel::Vpclmul, CrcKernel::Clmul, CrcKernel::Arm]
                .into_iter()
                .find(|k| k.supported())
                .unwrap_or(CrcKernel::Generic)
        })
    }

    pub fn supported(self) -> bool {
        static SUPPORTED: OnceLock<[bool; 5]> = OnceLock::new();
        SUPPORTED.get_or_init(|| CrcKernel::ALL.map(CrcKernel::detect))[self as usize]
    }

    fn detect(self) -> bool {
        match self {
            CrcKernel::Generic => true,
            #[cfg(target_arch = "x86_64")]
            CrcKernel::Clmul | CrcKernel::Vpclmul | CrcKernel::Vpclmul512 => x86::supported(self),
            #[cfg(target_arch = "aarch64")]
            CrcKernel::Arm => std::arch::is_aarch64_feature_detected!("crc"),
            #[cfg(target_arch = "arm")]
            CrcKernel::Arm => arm32::supported(),
            #[allow(unreachable_patterns)]
            _ => false,
        }
    }

    fn func(self) -> Option<CrcFn> {
        if !self.supported() {
            return None;
        }
        Some(match self {
            CrcKernel::Generic => generic::crc32,
            #[cfg(target_arch = "x86_64")]
            CrcKernel::Clmul => x86::fold128,
            #[cfg(target_arch = "x86_64")]
            CrcKernel::Vpclmul => x86::fold256,
            #[cfg(target_arch = "x86_64")]
            CrcKernel::Vpclmul512 => x86::fold512,
            #[cfg(target_arch = "aarch64")]
            CrcKernel::Arm => arm::crc32,
            #[cfg(target_arch = "arm")]
            CrcKernel::Arm => arm32::crc32,
            #[allow(unreachable_patterns)]
            _ => return None,
        })
    }

    /// [`crc32`] on this kernel; panics if the CPU can't run it.
    pub fn crc32(self, data: &[u8], crc: u32) -> u32 {
        let f = self.func().expect("CRC kernel unsupported on this CPU");
        // SAFETY: `func` only returns kernels the CPU runs.
        unsafe { f(data, crc) }
    }
}

static CRC: AtomicPtr<()> = AtomicPtr::new(first as *mut ());

unsafe fn first(data: &[u8], crc: u32) -> u32 {
    let f = CrcKernel::best().func().expect("the best kernel runs here");
    CRC.store(f as *mut (), Ordering::Relaxed);
    f(data, crc)
}

/// The CRC32 of `data` continuing from `crc` (0 to start).
pub fn crc32(data: &[u8], crc: u32) -> u32 {
    // SAFETY: CRC only ever holds `first` or a kernel `best` picked for this CPU.
    unsafe {
        let f = std::mem::transmute::<*mut (), CrcFn>(CRC.load(Ordering::Relaxed));
        f(data, crc)
    }
}
