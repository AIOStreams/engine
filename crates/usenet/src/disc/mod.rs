//! Blu-ray and DVD discs, posted as images or as their folders: the titles they play, as
//! runs of the image or of the disc's files.

mod bluray;
mod dvd;
mod udf;

use crate::archive::{Need, Run, Source, Stop};
use udf::{Node, Volume};

/// What of an image is read before anything else: its file system's descriptors and
/// directories are nearly always all in it.
pub(crate) const IMAGE_HEAD: u64 = 2 << 20;
const MAX_PLAYLIST: u64 = 1 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Title {
    pub name: String,
    pub size: u64,
    pub runs: Vec<Run>,
}

fn gather<T>(needs: &mut Vec<Need>, read: Result<T, Stop>) -> Result<Option<T>, Stop> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(Stop::Need(need)) => {
            needs.push(need);
            Ok(None)
        }
        Err(stop) => Err(stop),
    }
}

fn first(needs: &[Need]) -> Result<(), Stop> {
    match needs.first() {
        Some(&need) => Err(Stop::Need(need)),
        None => Ok(()),
    }
}

/// An extra's size, runs and, where known, seconds.
type Extra = (u64, Vec<Run>, Option<u64>);

/// Titles named after `stem`, numbered when there are several, then the extras in an
/// `Extras` folder with how long they play. Extras take `stem` too when `shared`, as
/// other discs' extras go in the same folder.
fn named(stem: &str, shared: bool, ext: &str, parts: Vec<(u64, Vec<Run>)>, extras: Vec<Extra>) -> Vec<Title> {
    let n = parts.len();
    let titles = parts.into_iter().enumerate().map(|(i, (size, runs))| Title {
        name: match n {
            1 => format!("{stem}.{ext}"),
            _ => format!("{stem} - {}.{ext}", i + 1),
        },
        size,
        runs,
    });
    let prefix = if shared { format!("{stem} - ") } else { String::new() };
    let extras = extras.into_iter().enumerate().map(|(i, (size, runs, secs))| Title {
        name: match secs {
            Some(secs) => format!("Extras/{prefix}Extra {:02} ({}).{ext}", i + 1, length(secs)),
            None => format!("Extras/{prefix}Extra {:02}.{ext}", i + 1),
        },
        size,
        runs,
    });
    titles.chain(extras).collect()
}

/// To the minute: `12m`, `1h 05m`.
fn length(secs: u64) -> String {
    match ((secs + 30) / 60).max(1) {
        m if m < 60 => format!("{m}m"),
        m => format!("{}h {:02}m", m / 60, m % 60),
    }
}

/// Runs of `member` for a file's extents, end to end.
fn runs(member: u32, extents: &[(u64, u64)], out: &mut Vec<Run>) {
    for &(offset, len) in extents {
        match out.last_mut() {
            Some(r) if r.member == member && r.offset + r.len == offset => r.len += len,
            _ => out.push(Run {
                member,
                offset,
                len,
                inferred: false,
            }),
        }
    }
}

/// An image's titles, or `None` when it holds no Blu-ray or DVD; its runs are of member 0.
/// `needs` takes every range found missing once a read can go on without it, so all of
/// them are fetched together.
pub(crate) fn image(src: &dyn Source, stem: &str, shared: bool, needs: &mut Vec<Need>) -> Result<Option<Vec<Title>>, Stop> {
    let Some(volume) = Volume::open(src)? else { return Ok(None) };
    let root = volume.root()?;
    if let Some(bdmv) = volume.find(&root, "BDMV")? {
        return image_bluray(&volume, &bdmv, stem, shared, needs);
    }
    if let Some(dir) = volume.find(&root, "VIDEO_TS")? {
        return image_dvd(&volume, &dir, stem, shared, needs);
    }
    Ok(None)
}

fn image_bluray(volume: &Volume, bdmv: &Node, stem: &str, shared: bool, needs: &mut Vec<Need>) -> Result<Option<Vec<Title>>, Stop> {
    let (Some(lists), Some(stream)) = (volume.find(bdmv, "PLAYLIST")?, volume.find(bdmv, "STREAM")?) else {
        return Ok(None);
    };
    let mut playlists = Vec::new();
    for e in volume.list(&lists)?.into_iter().filter(|e| !e.dir && e.name.to_ascii_lowercase().ends_with(".mpls")) {
        let Some(node) = gather(needs, volume.node(&e))? else { continue };
        if let Some(bytes) = gather(needs, volume.data(&node, MAX_PLAYLIST))? {
            playlists.extend(bluray::parse(&bytes));
        }
    }
    first(needs)?;
    let titles = bluray::titles(&playlists);
    let entries = volume.list(&stream)?;
    let mut clips = Vec::new();
    for clip in titles.main.iter().chain(titles.extras.iter().map(|(clips, _)| clips)).flatten() {
        if clips.iter().any(|(c, _)| c == clip) {
            continue;
        }
        let want = format!("{clip}.m2ts");
        let Some(e) = entries.iter().find(|e| e.name.eq_ignore_ascii_case(&want)) else {
            // An extra without its clip is left out; a title without one isn't a disc.
            match titles.main.iter().flatten().any(|c| c == clip) {
                true => return Ok(None),
                false => continue,
            }
        };
        if let Some(node) = gather(needs, volume.node(e))? {
            clips.push((clip.clone(), node));
        }
    }
    first(needs)?;
    let part = |title: &Vec<String>| {
        let mut out = Vec::new();
        let mut size = 0;
        for clip in title {
            let node = &clips.iter().find(|(c, _)| c == clip)?.1;
            runs(0, &node.extents, &mut out);
            size += node.size;
        }
        Some((size, out))
    };
    let main = titles.main.iter().map(|t| part(t).expect("each title's clip read")).collect();
    let extras = titles.extras.iter().filter_map(|(clips, ticks)| bluray_extra(part(clips), *ticks)).collect();
    Ok(Some(named(stem, shared, "m2ts", main, extras)))
}

/// Playlists count 45 kHz ticks.
fn bluray_extra(part: Option<(u64, Vec<Run>)>, ticks: u64) -> Option<Extra> {
    part.map(|(size, runs)| (size, runs, Some(ticks / 45_000)))
}

fn dvd_extra((size, runs): (u64, Vec<Run>)) -> Extra {
    (size, runs, None)
}

fn image_dvd(volume: &Volume, dir: &Node, stem: &str, shared: bool, needs: &mut Vec<Need>) -> Result<Option<Vec<Title>>, Stop> {
    let mut vobs = Vec::new();
    for e in volume.list(dir)? {
        let Some((set, part)) = dvd::vob(&e.name) else { continue };
        if let Some(node) = gather(needs, volume.node(&e))? {
            vobs.push((set, part, node));
        }
    }
    first(needs)?;
    vobs.sort_by_key(|v| (v.0, v.1));
    let mut sets: Vec<(u32, u64)> = Vec::new();
    for (set, _, node) in &vobs {
        match sets.last_mut() {
            Some(last) if last.0 == *set => last.1 += node.size,
            _ => sets.push((*set, node.size)),
        }
    }
    let part = |set: u32| {
        let mut out = Vec::new();
        let mut size = 0;
        for (_, _, node) in vobs.iter().filter(|v| v.0 == set) {
            runs(0, &node.extents, &mut out);
            size += node.size;
        }
        (size, out)
    };
    let (main, extras) = dvd::titles(&sets);
    let main: Vec<_> = main.into_iter().map(part).collect();
    let extras = extras.into_iter().map(|set| dvd_extra(part(set))).collect();
    Ok((!main.is_empty()).then(|| named(stem, shared, "vob", main, extras)))
}

/// A disc posted as its folders: its files among an archive's, by their index there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Folder {
    /// The path its `BDMV` or `VIDEO_TS` folder is in, with the trailing `/`.
    pub root: String,
    pub kind: FolderKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FolderKind {
    /// Playlists and clips, with the clips' names.
    Bluray { playlists: Vec<usize>, clips: Vec<(String, usize)> },
    /// Video objects with their set and part.
    Dvd { vobs: Vec<(u32, u32, usize)> },
}

/// The discs among an archive's file paths.
pub(crate) fn folders<'a>(paths: impl Iterator<Item = &'a str>) -> Vec<Folder> {
    let mut out: Vec<Folder> = Vec::new();
    for (i, path) in paths.enumerate() {
        let path = path.replace('\\', "/");
        let upper = path.to_ascii_uppercase();
        let (cut, kind) = if let Some(at) = upper.rfind("BDMV/PLAYLIST/").filter(|_| upper.ends_with(".MPLS")) {
            (at, 0)
        } else if let Some(at) = upper.rfind("BDMV/STREAM/").filter(|_| upper.ends_with(".M2TS")) {
            (at, 1)
        } else if let Some(at) = upper.rfind("VIDEO_TS/") {
            (at, 2)
        } else {
            continue;
        };
        if cut > 0 && !upper[..cut].ends_with('/') {
            continue;
        }
        let root = path[..cut].to_string();
        let name = &path[path.rfind('/').map_or(0, |s| s + 1)..];
        let at = match out.iter().position(|f| f.root.eq_ignore_ascii_case(&root) && matches!(f.kind, FolderKind::Dvd { .. }) == (kind == 2)) {
            Some(at) => at,
            None => {
                out.push(Folder {
                    root,
                    kind: match kind {
                        2 => FolderKind::Dvd { vobs: Vec::new() },
                        _ => FolderKind::Bluray {
                            playlists: Vec::new(),
                            clips: Vec::new(),
                        },
                    },
                });
                out.len() - 1
            }
        };
        match &mut out[at].kind {
            FolderKind::Bluray { playlists, .. } if kind == 0 => playlists.push(i),
            FolderKind::Bluray { clips, .. } => clips.push((name[..name.len() - 5].to_string(), i)),
            FolderKind::Dvd { vobs } => {
                if let Some((set, part)) = dvd::vob(name) {
                    vobs.push((set, part, i));
                }
            }
        }
    }
    out.retain(|f| match &f.kind {
        FolderKind::Bluray { playlists, clips } => !playlists.is_empty() && !clips.is_empty(),
        FolderKind::Dvd { vobs } => !vobs.is_empty(),
    });
    out
}

impl Folder {
    /// The paths of the disc's own folders, which its titles stand in for.
    pub fn dirs(&self) -> [String; 2] {
        let [a, b] = match self.kind {
            FolderKind::Bluray { .. } => ["BDMV/", "CERTIFICATE/"],
            FolderKind::Dvd { .. } => ["VIDEO_TS/", "AUDIO_TS/"],
        };
        [format!("{}{a}", self.root), format!("{}{b}", self.root)]
    }

    /// The files that are read, by their index in the archive: all a title could use.
    pub fn files(&self) -> Vec<usize> {
        match &self.kind {
            FolderKind::Bluray { playlists, clips } => playlists.iter().copied().chain(clips.iter().map(|c| c.1)).collect(),
            FolderKind::Dvd { vobs } => vobs.iter().map(|v| v.2).collect(),
        }
    }

    /// Its titles, as runs of the archive's files: `read` gives a playlist's bytes and
    /// `size` a file's size, both by index there; `needs` as for [`image`].
    pub fn titles(&self, stem: &str, read: impl Fn(usize) -> Result<Vec<u8>, Stop>, size: impl Fn(usize) -> u64, needs: &mut Vec<Need>) -> Result<Vec<Title>, Stop> {
        let whole = |i: usize, out: &mut Vec<Run>| {
            out.push(Run {
                member: i as u32,
                offset: 0,
                len: size(i),
                inferred: false,
            })
        };
        match &self.kind {
            FolderKind::Bluray { playlists, clips } => {
                let mut lists = Vec::new();
                for &p in playlists {
                    if let Some(bytes) = gather(needs, read(p))? {
                        lists.extend(bluray::parse(&bytes));
                    }
                }
                first(needs)?;
                let part = |title: &Vec<String>| {
                    let mut out = Vec::new();
                    for clip in title {
                        let &(_, i) = clips.iter().find(|(c, _)| c.eq_ignore_ascii_case(clip))?;
                        whole(i, &mut out);
                    }
                    Some((out.iter().map(|r| r.len).sum(), out))
                };
                let titles = bluray::titles(&lists);
                let Some(main) = titles.main.iter().map(part).collect::<Option<Vec<_>>>() else { return Ok(Vec::new()) };
                let extras = titles.extras.iter().filter_map(|(clips, ticks)| bluray_extra(part(clips), *ticks)).collect();
                Ok(named(stem, false, "m2ts", main, extras))
            }
            FolderKind::Dvd { vobs } => {
                let mut vobs = vobs.clone();
                vobs.sort_by_key(|v| (v.0, v.1));
                let mut sets: Vec<(u32, u64)> = Vec::new();
                for &(set, _, i) in &vobs {
                    match sets.last_mut() {
                        Some(last) if last.0 == set => last.1 += size(i),
                        _ => sets.push((set, size(i))),
                    }
                }
                let part = |set: u32| {
                    let mut out = Vec::new();
                    for &(_, _, i) in vobs.iter().filter(|v| v.0 == set) {
                        whole(i, &mut out);
                    }
                    (out.iter().map(|r| r.len).sum(), out)
                };
                let (main, extras) = dvd::titles(&sets);
                let extras = extras.into_iter().map(|set| dvd_extra(part(set))).collect();
                Ok(named(stem, false, "vob", main.into_iter().map(part).collect(), extras))
            }
        }
    }
}

