// Builds rapidyenc's decoder and CRC32 with cc, one build per instruction-set group since
// each kernel file needs its own flags; runtime CPU detection picks among them.
use std::path::Path;

fn main() {
    let root = Path::new("rapidyenc");
    let src = root.join("src");
    let arch = std::env::var("CARGO_CFG_TARGET_ARCH").unwrap();
    let msvc = std::env::var("CARGO_CFG_TARGET_ENV").unwrap() == "msvc";
    let base = || {
        let mut b = cc::Build::new();
        b.cpp(true).opt_level(3).include(root).warnings(false);
        // crcutil is only the generic fallback; the folding and ARM kernels don't use it.
        b.define("YENC_DISABLE_CRCUTIL", "1");
        b.define("RAPIDYENC_DISABLE_ENCODE", "1");
        if !msvc {
            b.flag("-std=c++11");
        }
        b
    };
    let mut b = base();
    b.file(root.join("rapidyenc.cc"));
    for f in ["platform.cc", "decoder.cc", "crc.cc"] {
        b.file(src.join(f));
    }
    b.compile("rapidyenc");

    // Files for other architectures compile to stubs the dispatcher still links against.
    let groups: Vec<(&str, Vec<&str>, Vec<&str>)> = match (arch.as_str(), msvc) {
        ("x86_64" | "x86", true) => vec![
            ("ry_sse", vec!["decoder_sse2.cc", "decoder_ssse3.cc", "crc_folding.cc"], vec![]),
            ("ry_avx", vec!["decoder_avx.cc"], vec!["/arch:AVX"]),
            ("ry_avx2", vec!["decoder_avx2.cc", "crc_folding_256.cc"], vec!["/arch:AVX2"]),
            ("ry_vbmi2", vec!["decoder_vbmi2.cc"], vec!["/arch:AVX512"]),
            ("ry_other", vec!["decoder_neon.cc", "decoder_rvv.cc", "crc_arm.cc", "crc_arm_pmull.cc", "crc_riscv.cc"], vec![]),
        ],
        ("x86_64" | "x86", false) => vec![
            ("ry_sse2", vec!["decoder_sse2.cc"], vec!["-msse2"]),
            ("ry_ssse3", vec!["decoder_ssse3.cc"], vec!["-mssse3"]),
            ("ry_fold", vec!["crc_folding.cc"], vec!["-mssse3", "-msse4.1", "-mpclmul"]),
            ("ry_avx", vec!["decoder_avx.cc"], vec!["-mavx", "-mpopcnt"]),
            ("ry_avx2", vec!["decoder_avx2.cc"], vec!["-mavx2", "-mpopcnt", "-mbmi", "-mbmi2", "-mlzcnt"]),
            ("ry_fold256", vec!["crc_folding_256.cc"], vec!["-mavx2", "-mvpclmulqdq", "-mpclmul"]),
            ("ry_vbmi2", vec!["decoder_vbmi2.cc"], vec!["-mavx512vbmi2", "-mavx512vl", "-mavx512bw", "-mpopcnt", "-mbmi", "-mbmi2", "-mlzcnt"]),
            ("ry_other", vec!["decoder_neon.cc", "decoder_rvv.cc", "crc_arm.cc", "crc_arm_pmull.cc", "crc_riscv.cc"], vec![]),
        ],
        ("aarch64", _) => vec![
            ("ry_neon", vec!["decoder_neon64.cc"], vec![]),
            ("ry_crc", vec!["crc_arm.cc"], vec!["-march=armv8-a+crc"]),
            ("ry_pmull", vec!["crc_arm_pmull.cc"], vec!["-march=armv8-a+crypto"]),
            ("ry_other", vec!["decoder_sse2.cc", "decoder_ssse3.cc", "decoder_avx.cc", "decoder_avx2.cc", "decoder_vbmi2.cc", "crc_folding.cc", "crc_folding_256.cc", "decoder_rvv.cc", "crc_riscv.cc"], vec![]),
        ],
        _ => vec![(
            "ry_other",
            vec!["decoder_sse2.cc", "decoder_ssse3.cc", "decoder_avx.cc", "decoder_avx2.cc", "decoder_vbmi2.cc", "decoder_neon.cc", "decoder_rvv.cc", "crc_folding.cc", "crc_folding_256.cc", "crc_arm.cc", "crc_arm_pmull.cc", "crc_riscv.cc"],
            vec![],
        )],
    };
    for (name, files, flags) in groups {
        let mut b = base();
        for f in files {
            b.file(src.join(f));
        }
        for f in flags {
            b.flag(f);
        }
        b.compile(name);
    }
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-changed=rapidyenc");
}
