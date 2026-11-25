mod avx2;
mod sse;

use super::tables::compact;
use super::{Kernel, NoSink, Stop, simd};
use avx2::Avx2;
use sse::Sse;
use std::arch::is_x86_feature_detected as has;
use std::arch::x86_64::__cpuid;

pub(super) fn supported(kernel: Kernel) -> bool {
    match kernel {
        Kernel::Sse2 => has!("sse2"),
        Kernel::Ssse3 => has!("ssse3"),
        Kernel::Avx => has!("avx") && has!("sse4.1") && has!("popcnt"),
        Kernel::Avx2 => has!("avx2") && has!("bmi1") && has!("bmi2") && has!("lzcnt") && has!("popcnt"),
        Kernel::Vbmi2 => {
            supported(Kernel::Avx2) && has!("avx512f") && has!("avx512bw") && has!("avx512vl") && has!("avx512vbmi2")
        }
        _ => false,
    }
}

pub(super) fn best() -> Kernel {
    #[allow(unused_unsafe)]
    let eax = unsafe { __cpuid(1) }.eax;
    let family = ((eax >> 8) & 0xf) + ((eax >> 16) & 0xff0);
    let model = ((eax >> 4) & 0xf) + ((eax >> 12) & 0xf0);
    // Bonnell, Silvermont and Bobcat have slow PSHUFB and PBLENDVB.
    if (family == 6 && matches!(model, 0x1c | 0x26 | 0x27 | 0x35 | 0x36 | 0x37 | 0x4a | 0x4c | 0x4d | 0x5a | 0x5d))
        || (family == 0x5f && model <= 2)
        || !has!("ssse3")
    {
        return Kernel::Sse2;
    }
    // Goldmont, Goldmont Plus and Tremont have a slow PBLENDVB.
    if family == 6 && matches!(model, 0x5c | 0x5f | 0x7a | 0x9c) {
        return Kernel::Ssse3;
    }
    [Kernel::Vbmi2, Kernel::Avx2, Kernel::Avx].into_iter().find(|&k| supported(k)).unwrap_or(Kernel::Ssse3)
}

#[target_feature(enable = "sse2")]
pub(super) unsafe fn sse2(src: &mut *const u8, dst: &mut *mut u8, len: usize, state: &mut u8) -> Stop {
    simd::<Sse<0>, _>(src, dst, len, state, std::ptr::null(), &mut NoSink)
}

#[target_feature(enable = "ssse3")]
pub(super) unsafe fn ssse3(src: &mut *const u8, dst: &mut *mut u8, len: usize, state: &mut u8) -> Stop {
    simd::<Sse<1>, _>(src, dst, len, state, compact(), &mut NoSink)
}

#[target_feature(enable = "avx,sse4.1,popcnt")]
pub(super) unsafe fn avx(src: &mut *const u8, dst: &mut *mut u8, len: usize, state: &mut u8) -> Stop {
    simd::<Sse<2>, _>(src, dst, len, state, compact(), &mut NoSink)
}

#[target_feature(enable = "avx2,bmi1,bmi2,lzcnt,popcnt")]
pub(super) unsafe fn avx2(src: &mut *const u8, dst: &mut *mut u8, len: usize, state: &mut u8) -> Stop {
    simd::<Avx2<false>, _>(src, dst, len, state, compact(), &mut NoSink)
}

#[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512vbmi2,avx2,bmi1,bmi2,lzcnt,popcnt")]
pub(super) unsafe fn vbmi2(src: &mut *const u8, dst: &mut *mut u8, len: usize, state: &mut u8) -> Stop {
    simd::<Avx2<true>, _>(src, dst, len, state, std::ptr::null(), &mut NoSink)
}
