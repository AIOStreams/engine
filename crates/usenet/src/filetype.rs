//! What a posted or archived file is, from its first bytes and then its name.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Category {
    Video,
    Audio,
    Archive,
    Par2,
    Subtitle,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileType {
    pub category: Category,
    /// The container or format, such as `matroska`, `mp4`, `flac`, `rar` or `par2`.
    pub format: Option<String>,
    /// A media container a player can read straight through.
    pub streamable: bool,
}

impl FileType {
    fn new(category: Category, format: &str, streamable: bool) -> FileType {
        FileType {
            category,
            format: Some(format.to_string()),
            streamable,
        }
    }

    fn audio(format: &str) -> FileType {
        FileType::new(Category::Audio, format, true)
    }

    pub fn is_media(&self) -> bool {
        matches!(self.category, Category::Video | Category::Audio)
    }
}

const VIDEO: &[&str] = &[
    "mkv", "mp4", "m4v", "avi", "wmv", "mov", "ts", "m2ts", "flv", "webm", "mpg", "mpeg", "vob", "ogv", "mka",
];
const AUDIO: &[&str] = &["mp3", "m4a", "m4b", "flac", "ogg", "oga", "opus", "aac", "wma", "wav", "aiff", "aif"];
const ARCHIVE: &[&str] = &["rar", "zip", "7z", "tar", "gz"];
const SUBTITLE: &[&str] = &["srt", "sub", "idx", "ass", "ssa", "vtt"];

/// By magic first; then continuation volumes, which have none, by their names; then
/// by extension.
pub fn detect(sample: &[u8], name: Option<&str>) -> FileType {
    let ext = name.and_then(extension);
    if let Some(found) = by_magic(sample, ext.as_deref()) {
        return found;
    }
    if let Some(name) = name {
        let lower = name.to_ascii_lowercase();
        if numbered_suffix(&lower, ".7z.") {
            return FileType::new(Category::Archive, "7z", false);
        }
        if lower.ends_with(".rar")
            && let Some(stem) = lower.strip_suffix(".rar")
            && let Some(at) = stem.rfind(".part")
            && stem[at + 5..].bytes().all(|b| b.is_ascii_digit())
            && stem.len() > at + 5
        {
            return FileType::new(Category::Archive, "rar", false);
        }
    }
    let Some(ext) = ext else {
        return other();
    };
    let ext = ext.as_str();
    if VIDEO.contains(&ext) {
        // As magic names it.
        let format = if matches!(ext, "mkv" | "mka" | "webm") { "matroska" } else { ext };
        return FileType::new(Category::Video, format, true);
    }
    if AUDIO.contains(&ext) {
        return FileType::audio(ext);
    }
    // Disc images are stored video, which players mount directly.
    if ext == "iso" || ext == "img" {
        return FileType::new(Category::Video, "iso", true);
    }
    if ext == "par2" {
        return FileType::new(Category::Par2, "par2", false);
    }
    let old_volume = ext.len() >= 3 && ext.len() <= 4 && ext.starts_with('r') && ext[1..].bytes().all(|b| b.is_ascii_digit());
    if old_volume || ARCHIVE.contains(&ext) {
        return FileType::new(Category::Archive, ext, false);
    }
    if SUBTITLE.contains(&ext) {
        return FileType::new(Category::Subtitle, ext, false);
    }
    other()
}

fn other() -> FileType {
    FileType {
        category: Category::Other,
        format: None,
        streamable: false,
    }
}

/// Whether `name` ends in `marker` and then only digits, at least one.
fn numbered_suffix(name: &str, marker: &str) -> bool {
    name.rfind(marker).is_some_and(|at| {
        let digits = &name[at + marker.len()..];
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
    })
}

/// Lowercased, after the last dot.
fn extension(name: &str) -> Option<String> {
    let at = name.rfind('.')?;
    (at + 1 < name.len()).then(|| name[at + 1..].to_lowercase())
}

pub fn extension_for(format: &str) -> Option<&str> {
    match format {
        "matroska" => Some("mkv"),
        "mpegts" => Some("ts"),
        "iso" => Some("iso"),
        f if VIDEO.contains(&f) || AUDIO.contains(&f) => Some(f),
        _ => None,
    }
}

fn by_magic(b: &[u8], ext: Option<&str>) -> Option<FileType> {
    if b.len() < 4 {
        return None;
    }
    let audio_ext = ext.filter(|e| AUDIO.contains(e));
    let at = |from: usize, len: usize| b.get(from..from + len).unwrap_or(&[]);
    if b.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]) {
        return Some(FileType::new(Category::Video, "matroska", true));
    }
    // The major brand names the audio-only variants; a generic one is video unless
    // the extension says otherwise.
    if b.len() >= 12 && at(4, 4) == b"ftyp" {
        let brand = String::from_utf8_lossy(at(8, 4)).trim().to_lowercase();
        return Some(match brand.as_str() {
            "m4b" => FileType::audio("m4b"),
            "m4a" | "m4p" => FileType::audio("m4a"),
            _ => match audio_ext {
                Some(ext) => FileType::audio(ext),
                None => FileType::new(Category::Video, "mp4", true),
            },
        });
    }
    if b.len() >= 12 && at(0, 4) == b"RIFF" {
        match at(8, 4) {
            b"AVI " => return Some(FileType::new(Category::Video, "avi", true)),
            b"WAVE" => return Some(FileType::audio("wav")),
            _ => {}
        }
    }
    if b[0] == 0x47 && (b.len() < 189 || b[188] == 0x47) {
        return Some(FileType::new(Category::Video, "mpegts", true));
    }
    if at(0, 3) == b"ID3" {
        return Some(FileType::audio(audio_ext.unwrap_or("mp3")));
    }
    if at(0, 4) == b"fLaC" {
        return Some(FileType::audio("flac"));
    }
    // Theora video or Vorbis, Opus or FLAC audio, told apart by the first stream's
    // header packet inside the first page.
    if at(0, 4) == b"OggS" {
        let page = &b[..b.len().min(128)];
        if memchr::memmem::find(page, b"theora").is_some() {
            return Some(FileType::new(Category::Video, "ogv", true));
        }
        let opus = memchr::memmem::find(page, b"OpusHead").is_some();
        return Some(FileType::audio(audio_ext.unwrap_or(if opus { "opus" } else { "ogg" })));
    }
    if b.len() >= 12 && at(0, 4) == b"FORM" && matches!(at(8, 4), b"AIFF" | b"AIFC") {
        return Some(FileType::audio("aiff"));
    }
    if at(0, 8) == b"PAR2\0PKT" {
        return Some(FileType::new(Category::Par2, "par2", false));
    }
    if at(0, 4) == b"Rar!" {
        return Some(FileType::new(Category::Archive, "rar", false));
    }
    if b.starts_with(&[0x37, 0x7a, 0xbc, 0xaf]) {
        return Some(FileType::new(Category::Archive, "7z", false));
    }
    if b.starts_with(&[0x50, 0x4b, 0x03, 0x04]) {
        return Some(FileType::new(Category::Archive, "zip", false));
    }
    // ISO 9660's `CD001` in the volume descriptor at sector 16, for 2048-, 2336- and
    // 2352-byte sectors.
    for offset in [0x8001, 0x8801, 0x9001] {
        if at(offset, 5) == b"CD001" {
            return Some(FileType::new(Category::Video, "iso", true));
        }
    }
    None
}
