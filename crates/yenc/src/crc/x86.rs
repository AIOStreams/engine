// CRC32 by folding with carry-less multiplication. Altered from the original: translated to
// Rust, with 256-bit and 512-bit variants.
//
// The original notice follows.
//
// Compute the CRC32 using a parallelized folding approach with the PCLMULQDQ instruction.
//
// A white paper describing this algorithm can be found at:
// http://www.intel.com/content/dam/www/public/us/en/documents/white-papers/fast-crc-computation-generic-polynomials-pclmulqdq-paper.pdf
//
// Copyright (C) 2013 Intel Corporation. All rights reserved.
// Authors:
//     Wajdi Feghali   <wajdi.k.feghali@intel.com>
//     Jim Guilford    <james.guilford@intel.com>
//     Vinodh Gopal    <vinodh.gopal@intel.com>
//     Erdinc Ozturk   <erdinc.ozturk@intel.com>
//     Jim Kukunas     <james.t.kukunas@linux.intel.com>
//
// For conditions of distribution and use, see the zlib license:
//
//   This software is provided 'as-is', without any express or implied warranty. In no event
//   will the authors be held liable for any damages arising from the use of this software.
//
//   Permission is granted to anyone to use this software for any purpose, including
//   commercial applications, and to alter it and redistribute it freely, subject to the
//   following restrictions:
//
//   1. The origin of this software must not be misrepresented; you must not claim that you
//      wrote the original software. If you use this software in a product, an acknowledgment
//      in the product documentation would be appreciated but is not required.
//   2. Altered source versions must be plainly marked as such, and must not be
//      misrepresented as being the original software.
//   3. This notice may not be removed or altered from any source distribution.

use super::CrcKernel;
use std::arch::is_x86_feature_detected as has;
use std::arch::x86_64::*;

pub(super) fn supported(kernel: CrcKernel) -> bool {
    let fold = has!("pclmulqdq") && has!("sse4.1") && has!("ssse3");
    match kernel {
        CrcKernel::Clmul => fold,
        CrcKernel::Vpclmul => fold && has!("avx2") && has!("vpclmulqdq"),
        CrcKernel::Vpclmul512 => supported(CrcKernel::Vpclmul) && has!("avx512f") && has!("avx512vl"),
        _ => false,
    }
}

/// Folding constants for 512 bits ahead.
const FOLD4: [u32; 4] = [0xc6e4_1596, 0x0000_0001, 0x5444_2bd4, 0x0000_0001];
const K1: [u32; 4] = [0xccaa_009e, 0, 0x7519_97d0, 1];
const K5: [u32; 4] = [0xccaa_009e, 0, 0x63cd_6124, 1];
const K7: [u32; 4] = [0xf701_1641, 0, 0xdb71_0640, 1];
/// The initial CRC times x^-480, as it's about to be folded forward 512 bits.
const UNFOLD_INIT: i32 = 0xdfde_d7ec_u32 as i32;

/// Rows of shuffles: row `n - 1` moves bytes up by `16 - n`.
static SHIFT_TABLE: [u32; 60] = [
    0x84838281, 0x88878685, 0x8c8b8a89, 0x008f8e8d, 0x85848382, 0x89888786, 0x8d8c8b8a, 0x01008f8e, 0x86858483, 0x8a898887,
    0x8e8d8c8b, 0x0201008f, 0x87868584, 0x8b8a8988, 0x8f8e8d8c, 0x03020100, 0x88878685, 0x8c8b8a89, 0x008f8e8d, 0x04030201,
    0x89888786, 0x8d8c8b8a, 0x01008f8e, 0x05040302, 0x8a898887, 0x8e8d8c8b, 0x0201008f, 0x06050403, 0x8b8a8988, 0x8f8e8d8c,
    0x03020100, 0x07060504, 0x8c8b8a89, 0x008f8e8d, 0x04030201, 0x08070605, 0x8d8c8b8a, 0x01008f8e, 0x05040302, 0x09080706,
    0x8e8d8c8b, 0x0201008f, 0x06050403, 0x0a090807, 0x8f8e8d8c, 0x03020100, 0x07060504, 0x0b0a0908, 0x008f8e8d, 0x04030201,
    0x08070605, 0x0c0b0a09, 0x01008f8e, 0x05040302, 0x09080706, 0x0d0c0b0a, 0x0201008f, 0x06050403, 0x0a090807, 0x0e0d0c0b,
];

#[inline(always)]
unsafe fn v128(x: [u32; 4]) -> __m128i {
    std::mem::transmute(x)
}

#[inline(always)]
unsafe fn ld(p: *const u8) -> __m128i {
    _mm_loadu_si128(p.cast())
}

/// The last `len` (< 16) bytes, zero-padded, without reading past them.
#[inline(always)]
unsafe fn ld_part<const N: usize>(p: *const u8, len: usize) -> [u8; N] {
    let mut buf = [0u8; N];
    std::ptr::copy_nonoverlapping(p, buf.as_mut_ptr(), len);
    buf
}

#[inline(always)]
unsafe fn fold(x: __m128i) -> __m128i {
    let k = v128(FOLD4);
    _mm_xor_si128(_mm_clmulepi64_si128::<0x01>(x, k), _mm_clmulepi64_si128::<0x10>(x, k))
}

#[inline(always)]
unsafe fn partial_fold(len: usize, c: &mut [__m128i; 4], part: __m128i) {
    let shl = ld(SHIFT_TABLE.as_ptr().add((len - 1) * 4).cast());
    let shr = _mm_xor_si128(shl, _mm_set1_epi32(0x8080_8080u32 as i32));
    let out = _mm_shuffle_epi8(c[0], shl);
    c[0] = _mm_or_si128(_mm_shuffle_epi8(c[0], shr), _mm_shuffle_epi8(c[1], shl));
    c[1] = _mm_or_si128(_mm_shuffle_epi8(c[1], shr), _mm_shuffle_epi8(c[2], shl));
    c[2] = _mm_or_si128(_mm_shuffle_epi8(c[2], shr), _mm_shuffle_epi8(c[3], shl));
    c[3] = _mm_or_si128(_mm_shuffle_epi8(c[3], shr), _mm_shuffle_epi8(part, shl));
    c[3] = _mm_xor_si128(fold(out), c[3]);
}

/// Folds four lanes into one and reduces it to the CRC.
#[inline(always)]
unsafe fn reduce(mut c: [__m128i; 4]) -> u32 {
    let mask = v128([0, !0, !0, !0]);
    let k = v128(K1);
    for n in 0..3 {
        let t = _mm_clmulepi64_si128::<0x10>(c[n], k);
        let h = _mm_clmulepi64_si128::<0x01>(c[n], k);
        c[n + 1] = _mm_xor_si128(_mm_xor_si128(c[n + 1], t), h);
    }
    let k = v128(K5);
    let x = c[3];
    let mut r = _mm_xor_si128(_mm_clmulepi64_si128::<0>(x, k), _mm_srli_si128::<8>(x));
    let x = r;
    r = _mm_clmulepi64_si128::<0x10>(_mm_slli_si128::<4>(r), k);
    r = _mm_xor_si128(r, _mm_and_si128(x, mask));
    let k = v128(K7);
    let x = r;
    r = _mm_clmulepi64_si128::<0x10>(_mm_clmulepi64_si128::<0>(r, k), k);
    r = _mm_xor_si128(r, _mm_xor_si128(x, mask));
    _mm_extract_epi32::<2>(r) as u32
}

#[target_feature(enable = "pclmulqdq,sse4.1,ssse3")]
pub(super) unsafe fn fold128(data: &[u8], initial: u32) -> u32 {
    let mut src = data.as_ptr();
    let mut len = data.len();
    let mut c = [
        _mm_clmulepi64_si128::<0>(_mm_cvtsi32_si128(!initial as i32), _mm_cvtsi32_si128(UNFOLD_INIT)),
        _mm_setzero_si128(),
        _mm_setzero_si128(),
        _mm_setzero_si128(),
    ];
    if len < 16 {
        if len == 0 {
            return initial;
        }
        partial_fold(len, &mut c, ld(ld_part::<16>(src, len).as_ptr()));
        return reduce(c);
    }
    let misalign = src.align_offset(16);
    if misalign != 0 {
        let part = ld(src);
        src = src.add(misalign);
        len -= misalign;
        partial_fold(misalign, &mut c, part);
    }
    finish(c, src, len)
}

/// Folds the rest into four lanes that cover the 64 bytes before `src`, then reduces.
#[inline(always)]
unsafe fn finish(mut c: [__m128i; 4], mut src: *const u8, mut len: usize) -> u32 {
    while len >= 64 {
        for (n, lane) in c.iter_mut().enumerate() {
            *lane = _mm_xor_si128(fold(*lane), ld(src.add(n * 16)));
        }
        src = src.add(64);
        len -= 64;
    }
    // The 16-byte blocks left, then any bytes past them.
    let blocks = len / 16;
    for _ in 0..blocks {
        let t = _mm_xor_si128(fold(c[0]), ld(src));
        c = [c[1], c[2], c[3], t];
        src = src.add(16);
    }
    len -= blocks * 16;
    if len != 0 {
        partial_fold(len, &mut c, ld(ld_part::<16>(src, len).as_ptr()));
    }
    reduce(c)
}

/// Per 128-bit lane, the multipliers for its low and high halves that move it `bits`
/// ahead: x^(bits+32) and x^(bits-32) mod P, bit-reflected.
const fn ahead_k(bits: u32) -> (i64, i64) {
    match bits {
        512 => (0x1_5444_2bd4, 0x1_c6e4_1596),
        1024 => (0x1_e88e_f372, 0x1_4a7f_e880),
        _ => (0x1_1542_778a, 0x1_322d_1430),
    }
}

#[inline(always)]
unsafe fn ahead(bits: u32) -> __m512i {
    let (lo, hi) = ahead_k(bits);
    _mm512_set_epi64(hi, lo, hi, lo, hi, lo, hi, lo)
}

#[inline(always)]
unsafe fn fold_zmm(x: __m512i, data: __m512i, k: __m512i) -> __m512i {
    // data ^ lo*k_lo ^ hi*k_hi
    _mm512_ternarylogic_epi64::<0x96>(data, _mm512_clmulepi64_epi128::<0x00>(x, k), _mm512_clmulepi64_epi128::<0x11>(x, k))
}

/// Sixteen 128-bit lanes in four 512-bit registers, 256 bytes a step.
#[target_feature(enable = "avx512f,avx512vl,vpclmulqdq,pclmulqdq,avx2,sse4.1,ssse3")]
pub(super) unsafe fn fold512(data: &[u8], initial: u32) -> u32 {
    if data.len() < 1024 {
        return fold256(data, initial);
    }
    let mut src = data.as_ptr();
    let mut len = data.len();
    let ld = |p: *const u8| _mm512_loadu_si512(p.cast());
    let mut v = [ld(src), ld(src.add(64)), ld(src.add(128)), ld(src.add(192))];
    v[0] = _mm512_xor_si512(v[0], _mm512_zextsi128_si512(_mm_cvtsi32_si128(!initial as i32)));
    src = src.add(256);
    len -= 256;
    let k = ahead(2048);
    while len >= 256 {
        for (n, lane) in v.iter_mut().enumerate() {
            *lane = fold_zmm(*lane, ld(src.add(n * 64)), k);
        }
        src = src.add(256);
        len -= 256;
    }
    finish(collapse(v), src, len)
}

/// Sixteen lanes over 256 bytes down to the four over the last 64.
#[inline(always)]
unsafe fn collapse(v: [__m512i; 4]) -> [__m128i; 4] {
    let k = ahead(1024);
    let w = [fold_zmm(v[0], v[2], k), fold_zmm(v[1], v[3], k)];
    let u = fold_zmm(w[0], w[1], ahead(512));
    [
        _mm512_castsi512_si128(u),
        _mm512_extracti32x4_epi32::<1>(u),
        _mm512_extracti32x4_epi32::<2>(u),
        _mm512_extracti32x4_epi32::<3>(u),
    ]
}

#[inline(always)]
unsafe fn fold_wide(x: __m256i, data: __m256i) -> __m256i {
    let k = _mm256_broadcastsi128_si256(v128(FOLD4));
    _mm256_xor_si256(
        _mm256_xor_si256(data, _mm256_clmulepi64_epi128::<0x01>(x, k)),
        _mm256_clmulepi64_epi128::<0x10>(x, k),
    )
}

static ROTATE: [u8; 32] = [
    0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
];

#[inline(always)]
unsafe fn partial_fold256(len: usize, c0: &mut __m256i, c1: &mut __m256i, part: __m256i) {
    let shuf = _mm256_broadcastsi128_si256(ld(ROTATE.as_ptr().add(len & 15)));
    let mask = _mm256_cmpgt_epi8(shuf, _mm256_set1_epi8(15));
    *c0 = _mm256_shuffle_epi8(*c0, shuf);
    *c1 = _mm256_shuffle_epi8(*c1, shuf);
    let part = _mm256_shuffle_epi8(part, shuf);
    let mut out = _mm256_permute2x128_si256::<0x08>(*c0, *c0);
    let (c01, c1p);
    if len >= 16 {
        out = _mm256_blendv_epi8(out, *c0, mask);
        c01 = *c1;
        c1p = part;
        *c0 = _mm256_permute2x128_si256::<0x21>(*c0, *c1);
        *c1 = _mm256_permute2x128_si256::<0x21>(*c1, part);
    } else {
        out = _mm256_and_si256(out, mask);
        c01 = _mm256_permute2x128_si256::<0x21>(*c0, *c1);
        c1p = _mm256_permute2x128_si256::<0x21>(*c1, part);
    }
    *c0 = _mm256_blendv_epi8(*c0, c01, mask);
    *c1 = _mm256_blendv_epi8(*c1, c1p, mask);
    *c1 = fold_wide(out, *c1);
}

#[target_feature(enable = "vpclmulqdq,pclmulqdq,avx2,sse4.1,ssse3")]
pub(super) unsafe fn fold256(data: &[u8], initial: u32) -> u32 {
    let mut src = data.as_ptr();
    let mut len = data.len();
    let mut c0 = _mm256_zextsi128_si256(_mm_clmulepi64_si128::<0>(
        _mm_cvtsi32_si128(!initial as i32),
        _mm_cvtsi32_si128(UNFOLD_INIT),
    ));
    let mut c1 = _mm256_setzero_si256();
    if len < 32 {
        if len == 0 {
            return initial;
        }
        partial_fold256(len, &mut c0, &mut c1, _mm256_loadu_si256(ld_part::<32>(src, len).as_ptr().cast()));
    } else {
        let misalign = src.align_offset(32);
        if misalign != 0 {
            partial_fold256(misalign, &mut c0, &mut c1, _mm256_loadu_si256(src.cast()));
            src = src.add(misalign);
            len -= misalign;
        }
        while len >= 64 {
            c0 = fold_wide(c0, _mm256_load_si256(src.cast()));
            c1 = fold_wide(c1, _mm256_load_si256(src.add(32).cast()));
            src = src.add(64);
            len -= 64;
        }
        if len >= 32 {
            let old = c1;
            c1 = fold_wide(c0, _mm256_load_si256(src.cast()));
            c0 = old;
            src = src.add(32);
            len -= 32;
        }
        if len != 0 {
            partial_fold256(len, &mut c0, &mut c1, _mm256_loadu_si256(ld_part::<32>(src, len).as_ptr().cast()));
        }
    }
    reduce([
        _mm256_castsi256_si128(c0),
        _mm256_extracti128_si256::<1>(c0),
        _mm256_castsi256_si128(c1),
        _mm256_extracti128_si256::<1>(c1),
    ])
}
