//! Whether a file name is probably a random one hiding the title: SABnzbd's (GPL)
//! `is_probably_obfuscated` from `deobfuscate_filenames.py`.

use regex::Regex;
use std::sync::LazyLock;

static DIRECTORY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[^\n\r\x{2028}\x{2029}]*[\\/]").unwrap());
static EXTENSION: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\.[^.]*$").unwrap());
static HEX32: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[a-f0-9]{32}$").unwrap());
static HEX_DOTS40: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[a-f0-9.]{40,}$").unwrap());
static HEX30: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[a-f0-9]{30}").unwrap());
static BRACKETED: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\[[A-Za-z0-9_]+\]").unwrap());

pub fn is_probably_obfuscated(filename: &str) -> bool {
    let base = DIRECTORY.replace(filename, "");
    let base = EXTENSION.replace(&base, "");
    let base = base.as_ref();

    // Certainly obfuscated.
    if HEX32.is_match(base) || HEX_DOTS40.is_match(base) || base.starts_with("abc.xyz") {
        return true;
    }
    if HEX30.is_match(base) && BRACKETED.find_iter(base).count() >= 2 {
        return true;
    }

    // Signs of a clear name.
    let decimals = base.chars().filter(|&c| is_decimal(c)).count();
    let upper = base.chars().filter(|c| is_upper(*c)).count();
    let lower = base.chars().filter(|c| is_lower(*c)).count();
    let spaces = base.chars().filter(|c| matches!(c, ' ' | '.' | '_')).count();
    if upper >= 2 && lower >= 2 && spaces >= 1 {
        return false; // "Great Distro"
    }
    if spaces >= 3 {
        return false; // "this is a download"
    }
    if upper + lower >= 4 && decimals >= 4 && spaces >= 1 {
        return false; // "Beast 2020"
    }
    let first_upper = base.chars().next().is_some_and(is_upper);
    if first_upper && lower > 2 && upper as f64 / lower as f64 <= 0.25 {
        return false; // "Catullus"
    }
    true
}

static DECIMAL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\p{Nd}$").unwrap());
static UPPER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\p{Lu}$").unwrap());
static LOWER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\p{Ll}$").unwrap());

fn is_decimal(c: char) -> bool {
    c.is_ascii_digit() || (!c.is_ascii() && DECIMAL.is_match(c.encode_utf8(&mut [0; 4])))
}

fn is_upper(c: char) -> bool {
    c.is_ascii_uppercase() || (!c.is_ascii() && UPPER.is_match(c.encode_utf8(&mut [0; 4])))
}

fn is_lower(c: char) -> bool {
    c.is_ascii_lowercase() || (!c.is_ascii() && LOWER.is_match(c.encode_utf8(&mut [0; 4])))
}
