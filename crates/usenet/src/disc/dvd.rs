//! DVD-Video: the title sets' video objects in `VIDEO_TS`, `VTS_nn_m.VOB`.

/// A title set's video object: its set and part, or `None` for menus and other files.
pub(crate) fn vob(name: &str) -> Option<(u32, u32)> {
    let upper = name.to_ascii_uppercase();
    let (set, part) = upper.strip_prefix("VTS_")?.strip_suffix(".VOB")?.split_once('_')?;
    let (set, part) = (set.parse().ok()?, part.parse().ok()?);
    (part > 0).then_some((set, part))
}

/// Smaller title sets are menus and logos rather than extras: about a minute of video.
const EXTRA: u64 = 32 << 20;

/// The title sets that are titles, those at least half the size of the largest, and the
/// ones that are extras.
pub(crate) fn titles(sets: &[(u32, u64)]) -> (Vec<u32>, Vec<u32>) {
    let largest = sets.iter().map(|s| s.1).max().unwrap_or(0);
    let (main, rest): (Vec<&(u32, u64)>, Vec<_>) = sets.iter().partition(|s| s.1 * 2 >= largest);
    (main.iter().map(|s| s.0).collect(), rest.iter().filter(|s| s.1 >= EXTRA).map(|s| s.0).collect())
}
