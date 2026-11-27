//! A file's name from its NZB subject line, which no standard governs:
//! `[1/8] - "My.File.mkv" yEnc (1/120)`, `file.nfo (1/1)`,
//! `[PRiVATE]-[WtFnZb]-[real.name.r16]-[20/22] - "" yEnc 74688367 (1/105)`.
//! JavaScript's `\w`, `\b`, `\d` and `\s` are spelled out, as stored names were made with them.

use super::is_js_space;
use regex::Regex;
use std::sync::LazyLock;

/// ASCII `\b`, as in JavaScript.
macro_rules! b {
    () => {
        r"(?-u:\b)"
    };
}

/// JavaScript's `\s`, for use inside a class.
macro_rules! s {
    () => {
        r"\t\n\x0B\x0C\r \xA0\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}\x{FEFF}"
    };
}

/// `(n/m)` or `[n/m]`, with `n` captured.
macro_rules! counter {
    () => {
        concat!(r"[(\[][", s!(), r"]*([0-9]+)[", s!(), r"]*/[", s!(), r"]*[0-9]+[", s!(), r"]*[)\]]")
    };
}

static QUOTED: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#""([^"]+)""#).unwrap());
static YENC_MARKER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(concat!(b!(), "(?i:yenc)", b!())).unwrap());
static COUNTER: LazyLock<Regex> = LazyLock::new(|| Regex::new(counter!()).unwrap());
static TRAILING_SIZE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(concat!(b!(), "[0-9]{4,}", b!(), "[", s!(), "]*$")).unwrap());
static SABNZBD_LIKE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        b!(),
        r"([A-Za-z0-9_\-+()' .,]+(?:\[[A-Za-z0-9_\-/+()' .,]*\][A-Za-z0-9_\-+()' .,]*)*\.[A-Za-z0-9]{2,4})",
        b!()
    ))
    .unwrap()
});
static FILENAME_LIKE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r#"(?i)([^"#,
        s!(),
        r#""/\\]+\.(?:mkv|mp4|avi|wmv|mov|m4v|ts|m2ts|flv|webm|mpg|mpeg|iso|img|rar|r[0-9]{2}|zip|7z|tar|gz|nfo|sfv|par2|nzb|srt|sub|idx|ass|mka|mp3|flac|ogg|wav|epub|pdf|cbz|cbr))"#,
        b!()
    ))
    .unwrap()
});

/// The quoted token, else SABnzbd's filename shape, else a token ending in a known
/// extension once the yEnc marker, counters and a trailing size are gone.
pub fn filename(subject: &str) -> Option<String> {
    if subject.is_empty() {
        return None;
    }
    if let Some(quoted) = QUOTED.captures(subject) {
        let candidate = quoted[1].trim_matches(is_js_space);
        if !candidate.is_empty() {
            return Some(candidate.to_string());
        }
    }
    if let Some(like) = SABNZBD_LIKE.captures(subject) {
        return Some(like[1].trim_matches(is_js_space).to_string());
    }
    let cleaned = YENC_MARKER.replace(subject, " ");
    let cleaned = COUNTER.replace_all(&cleaned, " ");
    let cleaned = TRAILING_SIZE.replace(&cleaned, " ");
    FILENAME_LIKE
        .captures(cleaned.trim_matches(is_js_space))
        .map(|m| m[1].trim_matches(is_js_space).to_string())
}

static YENC_SIZE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\byenc\s+(?:[(\[]\s*[0-9]+\s*/\s*[0-9]+\s*[)\]]\s*)?([0-9]{4,})\b").unwrap()
});

/// The file's size, as uploaders put it after the yEnc marker: `yEnc 74688367 (1/105)` or
/// `yEnc (1/120) 74688367`.
pub fn size(subject: &str) -> Option<u64> {
    YENC_SIZE.captures(subject)?.get(1)?.as_str().parse().ok()
}

/// The `n` of the first `(n/m)` or `[n/m]` counter.
pub fn part_number(subject: &str) -> Option<i64> {
    let digits = COUNTER.captures(subject)?.get(1)?.as_str();
    Some(digits.bytes().fold(0i64, |n, c| {
        n.saturating_mul(10).saturating_add((c - b'0') as i64)
    }))
}
