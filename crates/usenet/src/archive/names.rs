//! Archive volume sets from file names: which posted files are volumes of one archive,
//! in what order.

use regex::Regex;
use std::sync::LazyLock;

static RAR_PART: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\.part(\d+)\.rar$").unwrap());
static RAR_RNN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\.r(\d+)$").unwrap());
/// Past `.r99` the old scheme rolls over to `.s00..s99` and on to `.z99`.
static RAR_ROLL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\.([s-z])(\d{2})$").unwrap());
static RAR_FIRST: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\.rar$").unwrap());
static SEVEN_PART: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\.7z\.(\d+)$").unwrap());
static SEVEN_FIRST: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\.7z$").unwrap());
static NUMERIC_SPLIT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(.+)\.(\d{2,4})$").unwrap());

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Rar,
    SevenZip,
}

/// A volume's ordinal in its RAR set: `.rar` is 0, `.r00` 1, `.partNN.rar` NN.
pub fn rar_volume(name: &str) -> Option<u32> {
    if let Some(c) = RAR_PART.captures(name) {
        return c[1].parse().ok();
    }
    if let Some(c) = RAR_RNN.captures(name) {
        return c[1].parse::<u32>().ok().map(|n| n + 1);
    }
    if let Some(c) = RAR_ROLL.captures(name) {
        let letter = c[1].to_ascii_lowercase().as_bytes()[0];
        return c[2].parse::<u32>().ok().map(|n| 1 + (letter - b'r') as u32 * 100 + n);
    }
    RAR_FIRST.is_match(name).then_some(0)
}

/// A volume's ordinal in its 7z set: `.7z` is 0, `.7z.NNN` NNN.
pub fn sevenzip_volume(name: &str) -> Option<u32> {
    if let Some(c) = SEVEN_PART.captures(name) {
        return c[1].parse().ok();
    }
    SEVEN_FIRST.is_match(name).then_some(0)
}

pub fn kind_of(name: &str) -> Option<Kind> {
    if rar_volume(name).is_some() {
        Some(Kind::Rar)
    } else if sevenzip_volume(name).is_some() {
        Some(Kind::SevenZip)
    } else {
        None
    }
}

/// The name without its volume suffix, and the archive kind. Different bases are
/// different archives, even of one kind.
pub fn base_name(name: &str) -> Option<(&str, Kind)> {
    let cut = |re: &Regex, kind| re.find(name).map(|m| (&name[..m.start()], kind));
    cut(&RAR_PART, Kind::Rar)
        .or_else(|| cut(&RAR_RNN, Kind::Rar))
        .or_else(|| cut(&RAR_ROLL, Kind::Rar))
        .or_else(|| cut(&RAR_FIRST, Kind::Rar))
        .or_else(|| cut(&SEVEN_PART, Kind::SevenZip))
        .or_else(|| cut(&SEVEN_FIRST, Kind::SevenZip))
}

#[derive(Debug, Clone)]
pub struct Candidate<'a> {
    pub index: u32,
    pub name: &'a str,
    pub segments: u32,
    /// The first segment's number: 1 for a complete post.
    pub first_segment: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub index: u32,
    pub name: String,
    pub volume: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeSet {
    pub kind: Kind,
    pub base: String,
    pub members: Vec<Member>,
}

/// One set per archive base name, members in volume order. Reposted or fill copies of
/// a volume collapse to the most complete; single volumes of one naming scheme whose
/// ordinals run gaplessly from the first merge into one set (each volume posted under a
/// random stem).
pub fn volume_sets(files: &[Candidate]) -> Vec<VolumeSet> {
    let mut sets: Vec<(VolumeSet, Vec<(u32, u32)>)> = Vec::new();
    for f in files {
        let Some((base, kind)) = base_name(f.name) else { continue };
        let volume = match kind {
            Kind::Rar => rar_volume(f.name),
            Kind::SevenZip => sevenzip_volume(f.name),
        };
        let Some(volume) = volume else { continue };
        let at = match sets.iter().position(|(s, _)| s.kind == kind && s.base == base) {
            Some(at) => at,
            None => {
                sets.push((
                    VolumeSet {
                        kind,
                        base: base.to_string(),
                        members: Vec::new(),
                    },
                    Vec::new(),
                ));
                sets.len() - 1
            }
        };
        let (set, shapes) = &mut sets[at];
        set.members.push(Member {
            index: f.index,
            name: f.name.to_string(),
            volume,
        });
        shapes.push((f.segments, f.first_segment));
    }
    let mut out: Vec<VolumeSet> = sets
        .into_iter()
        .map(|(mut set, shapes)| {
            let mut members: Vec<(Member, (u32, u32))> = set.members.drain(..).zip(shapes).collect();
            members.sort_by(|a, b| a.0.volume.cmp(&b.0.volume).then_with(|| a.0.name.cmp(&b.0.name)));
            let mut kept: Vec<(Member, (u32, u32))> = Vec::with_capacity(members.len());
            for m in members {
                match kept.last_mut() {
                    Some(prev) if prev.0.volume == m.0.volume => {
                        if more_complete(m.1, prev.1) {
                            *prev = m;
                        }
                    }
                    _ => kept.push(m),
                }
            }
            set.members = kept.into_iter().map(|(m, _)| m).collect();
            set
        })
        .collect();
    merge_random_stems(&mut out);
    out
}

/// A copy with its first segment beats one without; then more segments win.
fn more_complete((segments, first): (u32, u32), (other_segments, other_first): (u32, u32)) -> bool {
    match ((first == 1) as u8).cmp(&((other_first == 1) as u8)) {
        std::cmp::Ordering::Equal => segments > other_segments,
        order => order.is_gt(),
    }
}

fn merge_random_stems(sets: &mut Vec<VolumeSet>) {
    type Scheme = (Kind, fn(&str) -> bool, u32);
    let schemes: [Scheme; 3] = [
        (Kind::Rar, |n| RAR_PART.is_match(n), 1),
        (
            Kind::Rar,
            |n| !RAR_PART.is_match(n) && (RAR_FIRST.is_match(n) || RAR_RNN.is_match(n) || RAR_ROLL.is_match(n)),
            0,
        ),
        (Kind::SevenZip, |n| SEVEN_PART.is_match(n), 1),
    ];
    for (kind, matches, first) in schemes {
        let mut singles: Vec<usize> = (0..sets.len())
            .filter(|&i| sets[i].kind == kind && sets[i].members.len() == 1 && matches(&sets[i].members[0].name))
            .collect();
        if singles.len() < 2 {
            continue;
        }
        singles.sort_by_key(|&i| sets[i].members[0].volume);
        if !singles.iter().enumerate().all(|(k, &i)| sets[i].members[0].volume == first + k as u32) {
            continue;
        }
        let members: Vec<Member> = singles.iter().map(|&i| sets[i].members[0].clone()).collect();
        let base = base_name(&members[0].name).map_or_else(|| members[0].name.clone(), |(b, _)| b.to_string());
        let mut drop = singles;
        drop.sort_unstable();
        for i in drop.into_iter().rev() {
            sets.remove(i);
        }
        sets.push(VolumeSet { kind, base, members });
    }
}

/// `x.001..x.NNN`: raw splits of one byte stream (not archive volumes), when at least
/// three run gaplessly from 0 or 1 under one base.
pub fn numeric_splits(files: &[(u32, &str)]) -> Vec<(String, Vec<Member>)> {
    let mut groups: Vec<(String, Vec<Member>)> = Vec::new();
    for &(index, name) in files {
        if base_name(name).is_some() || name.to_ascii_lowercase().ends_with(".par2") {
            continue;
        }
        let Some(c) = NUMERIC_SPLIT.captures(name) else { continue };
        let Ok(volume) = c[2].parse::<u32>() else { continue };
        let member = Member {
            index,
            name: name.to_string(),
            volume,
        };
        match groups.iter_mut().find(|(b, _)| b == &c[1]) {
            Some((_, members)) => members.push(member),
            None => groups.push((c[1].to_string(), vec![member])),
        }
    }
    groups.retain_mut(|(_, members)| {
        members.sort_by_key(|m| m.volume);
        let start = members[0].volume;
        members.len() >= 3 && start <= 1 && members.iter().enumerate().all(|(i, m)| m.volume == start + i as u32)
    });
    groups
}
