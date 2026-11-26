//! Blu-ray: the playlists in `BDMV/PLAYLIST`, and which of the clips in `BDMV/STREAM`
//! they play make the disc's titles.

use std::collections::HashSet;

/// Clips this long are episodes when several carry the main playlist: 10 minutes in the
/// playlists' 45 kHz ticks.
const EPISODE: u64 = 10 * 60 * 45_000;

#[derive(Debug, Clone)]
pub(crate) struct Item {
    /// The clip's five-digit name, without `.m2ts`.
    pub clip: String,
    pub ticks: u64,
}

/// A playlist's play items, or `None` when it isn't one.
pub(crate) fn parse(b: &[u8]) -> Option<Vec<Item>> {
    let u16_at = |at: usize| b.get(at..at + 2).map(|x| u16::from_be_bytes([x[0], x[1]]));
    let u32_at = |at: usize| b.get(at..at + 4).map(|x| u32::from_be_bytes(x.try_into().expect("4 bytes")));
    if !b.starts_with(b"MPLS") {
        return None;
    }
    let list = u32_at(8)? as usize;
    let count = u16_at(list + 6)?;
    let mut at = list + 10;
    let mut items = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let len = u16_at(at)? as usize;
        let clip = std::str::from_utf8(b.get(at + 2..at + 7)?).ok()?.to_string();
        let (start, end) = (u32_at(at + 14)?, u32_at(at + 18)?);
        items.push(Item {
            clip,
            ticks: end.saturating_sub(start) as u64,
        });
        at += 2 + len;
    }
    Some(items)
}

/// The least an extra runs: a minute.
const EXTRA: u64 = 60 * 45_000;

/// Clips by title: the disc's titles, then its extras with the ticks they play.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Titles {
    pub main: Vec<Vec<String>>,
    pub extras: Vec<(Vec<String>, u64)>,
}

/// The titles come from the longest playlist that plays no clip twice (one that does
/// loops a menu): its one clip when that carries it, its episodes when clips of episode
/// length do, else all of its clips in order. Each other such playlist adds an extra of
/// the clips nothing before it plays, when they run a minute or more; shorter playlists
/// go first, so one playing every extra adds none. Extras keep the disc's order.
pub(crate) fn titles(playlists: &[Vec<Item>]) -> Titles {
    let total = |p: &[Item]| p.iter().map(|i| i.ticks).sum::<u64>();
    let once = |p: &[Item]| p.iter().enumerate().all(|(n, i)| p[..n].iter().all(|j| j.clip != i.clip));
    let usable: Vec<(usize, &Vec<Item>)> = playlists.iter().enumerate().filter(|(_, p)| !p.is_empty() && once(p)).collect();
    let Some(&(m, main)) = usable.iter().max_by_key(|(_, p)| total(p)) else {
        return Titles::default();
    };
    let mut covered: HashSet<&str> = main.iter().map(|i| i.clip.as_str()).collect();
    let mut others: Vec<(usize, &Vec<Item>)> = usable.into_iter().filter(|&(n, _)| n != m).collect();
    others.sort_by_key(|&(n, p)| (p.len(), total(p), n));
    let mut extras = Vec::new();
    for (n, p) in others {
        let new: Vec<&Item> = p.iter().filter(|i| !covered.contains(i.clip.as_str())).collect();
        let ticks = new.iter().map(|i| i.ticks).sum::<u64>();
        if ticks >= EXTRA {
            covered.extend(new.iter().map(|i| i.clip.as_str()));
            extras.push((n, new.iter().map(|i| i.clip.clone()).collect(), ticks));
        }
    }
    extras.sort_by_key(|&(n, ..)| n);
    Titles {
        main: main_titles(main),
        extras: extras.into_iter().map(|(_, clips, ticks)| (clips, ticks)).collect(),
    }
}

fn main_titles(main: &[Item]) -> Vec<Vec<String>> {
    let ticks: u64 = main.iter().map(|i| i.ticks).sum();
    if let Some(one) = main.iter().find(|i| i.ticks * 10 >= ticks * 9) {
        return vec![vec![one.clip.clone()]];
    }
    let episodes: Vec<&Item> = main.iter().filter(|i| i.ticks >= EPISODE).collect();
    if episodes.len() > 1 && episodes.iter().map(|i| i.ticks).sum::<u64>() * 10 >= ticks * 9 {
        return episodes.iter().map(|i| vec![i.clip.clone()]).collect();
    }
    vec![main.iter().map(|i| i.clip.clone()).collect()]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(clips: &[(&str, u64)]) -> Vec<Item> {
        clips
            .iter()
            .map(|&(clip, minutes)| Item {
                clip: clip.into(),
                ticks: minutes * 60 * 45_000,
            })
            .collect()
    }

    #[test]
    fn extras_are_the_other_playlists_that_play_something_new() {
        let playlists = [
            list(&[("00001", 0), ("00014", 129)]),
            list(&[("00014", 129)]),
            list(&[("00055", 21)]),
            list(&[("00055", 21), ("00059", 3), ("00060", 3)]),
            list(&[("00059", 3)]),
            list(&[("00070", 2), ("00070", 2)]),
            list(&[("00080", 0)]),
            list(&[("00014", 20)]),
        ];
        assert_eq!(
            titles(&playlists),
            Titles {
                main: vec![vec!["00014".into()]],
                extras: vec![
                    (vec!["00055".into()], 21 * 60 * 45_000),
                    (vec!["00060".into()], 3 * 60 * 45_000),
                    (vec!["00059".into()], 3 * 60 * 45_000),
                ],
            }
        );
    }
}
