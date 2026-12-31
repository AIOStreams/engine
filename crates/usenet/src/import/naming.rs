//! What each posted file is called: its subject's name when that says what the file is,
//! else the yEnc name every article repeats, an exact PAR2 length, or the PAR2 hash of its
//! first bytes; and the PAR2 index those come from.

use crate::store::PostedView;
use super::{Import, Want};
use crate::archive::names;
use crate::archive::rar::{self, Version};
use crate::filetype::{self, Category};
use crate::nzb::is_probably_obfuscated;
use crate::par2::{self, Index};

/// Unnamed files whose yEnc names show whether those names are real, when there are
/// more unnamed files than `SAMPLE_ABOVE`; `FIRST_WAVE` go out while those answer, to keep
/// the connections busy.
const NAME_SAMPLE: usize = 8;
const SAMPLE_ABOVE: usize = 24;
const FIRST_WAVE: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Probe {
    Last,
    /// The first this many unnamed files only, until their yEnc names show.
    Sample(usize),
    Head,
    HeadAndLast,
}

pub(super) fn is_par2(name: &str) -> bool {
    name.to_ascii_lowercase().ends_with(".par2")
}

/// Extensions of files that are never played and need no better name.
const EXTRAS: &[&str] = &[
    "nfo", "sfv", "txt", "jpg", "jpeg", "png", "gif", "bmp", "nzb", "srr", "srs", "url", "md5", "sha1", "sha256", "exe", "db", "ico",
    "log", "pdf", "htm", "html", "xml", "json", "cue", "ini", "lnk",
];

/// Disc structure files, numbered by design.
const DISC: &[&str] = &["m2ts", "mts", "mpls", "clpi", "bdmv", "bdjo", "jar", "ifo", "bup", "vob", "crt", "inf"];

/// A name that says what the file is: an archive volume, a PAR2 file, a disc's or an
/// extra's file, or media under a clear name (players and episode matching go by it).
fn usable(name: &str) -> bool {
    if is_par2(name) || names::base_name(name).is_some() {
        return true;
    }
    let ext = name.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase()).unwrap_or_default();
    if EXTRAS.contains(&ext.as_str()) || DISC.contains(&ext.as_str()) {
        return true;
    }
    filetype::detect(&[], Some(name)).category != Category::Other && !random_stem(name)
}

/// A stem that is one unbroken run of letters and digits mixing both, or long hex: a
/// posting tool's random name rather than a title, however short a real title may be.
fn random_stem(name: &str) -> bool {
    let file = name.rsplit(['/', '\\']).next().unwrap_or(name);
    let stem = file.rsplit_once('.').map_or(file, |(s, _)| s);
    let alnum = stem.chars().all(|c| c.is_ascii_alphanumeric());
    let hex = stem.len() >= 16 && stem.chars().all(|c| c.is_ascii_hexdigit());
    let mixed = stem.chars().any(|c| c.is_ascii_digit()) && stem.chars().any(|c| c.is_ascii_alphabetic());
    hex || (alnum && mixed && stem.len() >= 10)
}

/// A PAR2 index rather than a recovery volume (`.vol00+01.par2`).
fn is_par2_index(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let stem = lower.trim_end_matches(".par2");
    !stem.rsplit_once(".vol").is_some_and(|(_, v)| v.contains(['+', '-']) && v.bytes().all(|b| b.is_ascii_digit() || b == b'+' || b == b'-'))
}

/// The subject's name or the yEnc header's: obfuscated names lose, names of known types
/// win, the subject's wins a tie.
fn pick_name<'a>(subject: Option<&'a str>, yenc: Option<&'a str>) -> Option<&'a str> {
    let Some(y) = yenc.filter(|y| Some(*y) != subject) else {
        return subject.or(yenc);
    };
    let score = |name: Option<&str>, base: i32| -> i32 {
        let Some(name) = name else { return base - 5000 };
        let mut score = base;
        if is_probably_obfuscated(name) {
            score -= 1000;
        }
        if filetype::detect(&[], Some(name)).category != Category::Other {
            score += 50;
        }
        let ext = name.rsplit_once('.').map(|(_, e)| e);
        if ext.is_some_and(|e| (2..=4).contains(&e.len()) && e.bytes().all(|b| b.is_ascii_alphanumeric())) {
            score += 10;
        }
        score
    };
    if score(subject, 2) >= score(Some(y), 1) { subject } else { Some(y) }
}

/// The one PAR2 description of this exact length.
fn unique_by_length(index: &Index, length: u64) -> Option<&par2::Description> {
    let mut found = index.files.iter().filter(|d| d.length == length);
    let first = found.next()?;
    found.next().is_none().then_some(first)
}

impl Import {
    /// Whether a subject ends in another volume suffix than the yEnc header of an article
    /// fetched from it: the subjects were rewritten, and their order can't be trusted. The
    /// same number spelled another way (`.part031.rar` for `.part31.rar`) shows it too, as
    /// the volumes numbered wrongly may be ones the import doesn't read.
    pub(super) fn subjects_rewritten(&self) -> bool {
        let suffix = |name: &str| names::base_name(name).map(|(base, _)| name[base.len()..].to_ascii_lowercase());
        (0..self.names.len()).any(|i| {
            let (Some(subject), Some(yenc)) = (self.nzb.files[i].name.as_deref(), self.store.files[i].yenc_name.as_deref()) else {
                return false;
            };
            matches!((suffix(subject), suffix(yenc)), (Some(a), Some(b)) if a != b)
        })
    }

    /// Names everything again from what the posts themselves say, and groups again.
    pub(super) fn distrust_subjects(&mut self) {
        self.distrust = true;
        self.settled = vec![false; self.names.len()];
        self.names = self.nzb.files.iter().map(|_| None).collect();
        self.grouped = false;
        self.sets.clear();
        self.plain.clear();
        self.joined_media.clear();
        self.magic.clear();
    }

    /// Whether names still wait on the PAR2 index.
    pub(super) fn par2_settled(&self) -> bool {
        self.par2.is_some() || self.par2_file.is_none()
    }

    /// Names files their subjects don't: from the yEnc name every article repeats, an
    /// exact PAR2 length, or the PAR2 hash of the file's first bytes.
    pub(super) fn step_names(&mut self, wants: &mut Vec<Want>) {
        let probe = self.name_probe();
        if !self.grouped && let Some(w) = self.speculative_target() {
            wants.push(w);
        }
        for i in 0..self.names.len() {
            if self.settled[i] {
                continue;
            }
            let file = i as u32;
            let posted = &self.store.files[i];
            if posted.segments == 0 {
                self.settled[i] = true;
                continue;
            }
            let subject = self.subject(i);
            if subject.is_some_and(usable) {
                self.settled[i] = true;
                continue;
            }
            let last = posted.segments - 1;
            let have_last = posted.articles.contains_key(&last) || posted.failed.contains_key(&last);
            let have_head = posted.head().is_some() || posted.failed.contains_key(&0);
            if have_last || have_head {
                // A name that places the file beats a better-looking one that doesn't.
                let yenc = posted.yenc_name.as_deref();
                let picked = match (subject.filter(|s| usable(s)), yenc.filter(|y| usable(y))) {
                    (Some(_), None) => subject,
                    (None, Some(_)) => yenc,
                    _ => pick_name(subject, yenc),
                }
                .map(str::to_string);
                self.names[i] = picked.clone().or_else(|| self.names[i].clone());
                if picked.as_deref().is_some_and(usable) {
                    self.settled[i] = true;
                    continue;
                }
            }
            if !have_last && !have_head {
                // The last article is the cheaper probe while yEnc names prove real.
                match probe {
                    Probe::Last => wants.push(Want::Last(file)),
                    Probe::Sample(n) if self.unnamed().take(n).any(|u| u == i) => wants.push(Want::Last(file)),
                    Probe::Sample(_) => {}
                    Probe::Head => wants.push(Want::Head(file)),
                    Probe::HeadAndLast => wants.extend([Want::Head(file), Want::Last(file)]),
                }
                continue;
            }
            match &self.par2 {
                None if self.par2_file.is_some() => continue,
                Some(Some(index)) => {
                    if let Some(d) = posted.size().and_then(|size| unique_by_length(index, size)) {
                        self.names[i] = Some(d.name.clone());
                        self.settled[i] = true;
                        continue;
                    }
                }
                _ => {}
            }
            // Its first bytes: a PAR2 hash match, or at least what it is.
            if !have_head {
                wants.push(Want::Head(file));
                continue;
            }
            if let (Some(Some(index)), Some(head)) = (&self.par2, posted.head())
                && let Some(d) = index.by_head(head)
            {
                self.names[i] = Some(d.name.clone());
            }
            self.settled[i] = true;
        }
    }

    /// The subject's name, unless subjects proved unreliable (PAR2 files' names still do).
    fn subject(&self, i: usize) -> Option<&str> {
        self.nzb.files[i].name.as_deref().filter(|s| !self.distrust || is_par2(s))
    }

    /// Files their subjects don't name, in order.
    fn unnamed(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.names.len()).filter(|&i| self.store.files[i].segments > 0 && !self.subject(i).is_some_and(usable))
    }

    /// How to probe unnamed files: a sample's yEnc names show whether the posts' names are
    /// real; when they aren't, first articles (hashes for PAR2, magic, archive
    /// headers) serve better.
    fn name_probe(&self) -> Probe {
        let unnamed: Vec<usize> = self.unnamed().collect();
        if unnamed.len() <= SAMPLE_ABOVE {
            return Probe::Last;
        }
        let sample = &unnamed[..NAME_SAMPLE];
        // A head answers too: a file named from it is never asked for its last article.
        let answered: Vec<usize> = sample
            .iter()
            .copied()
            .filter(|&i| {
                let p = &self.store.files[i];
                let last = p.segments - 1;
                p.articles.contains_key(&last) || p.failed.contains_key(&last) || p.head().is_some() || p.failed.contains_key(&0)
            })
            .collect();
        if answered.len() < NAME_SAMPLE {
            return Probe::Sample(FIRST_WAVE);
        }
        let real = answered.iter().filter(|&&i| self.store.files[i].yenc_name.as_deref().is_some_and(usable)).count();
        if real * 2 >= NAME_SAMPLE {
            return Probe::Last;
        }
        // RAR 4 volumes order by the ordinals in their end blocks: fetch those too.
        let rar4 = answered.iter().any(|&i| {
            let p = &self.store.files[i];
            p.articles.get(&(p.segments - 1)).filter(|a| a.has_end()).is_some_and(|a| {
                rar::tail(&PostedView { store: &self.store, file: i as u32 }, a.data.len() as u64, None).is_ok_and(|t| t.version == Version::Four)
            })
        });
        if rar4 { Probe::HeadAndLast } else { Probe::Head }
    }

    /// The largest file's first article, when it looks like the file to play (no run of
    /// equal posts, as archive volumes are) and the subjects don't name it.
    fn speculative_target(&self) -> Option<Want> {
        let files = &self.nzb.files;
        let largest = (0..files.len()).filter(|&i| !self.subject(i).is_some_and(is_par2)).max_by_key(|&i| files[i].encoded_size)?;
        let segments = files[largest].segments.len();
        let alike = files.iter().filter(|f| f.segments.len() == segments).count();
        let named = self.subject(largest).is_some_and(usable);
        (!named && segments > 1 && alike < 3).then_some(Want::Head(largest as u32))
    }

    /// The PAR2 index, when it can tell something: names a file lacks, or the exact sizes
    /// of archive volumes. A named plain file's size is exact from its own yEnc header.
    pub(super) fn step_par2(&mut self, wants: &mut Vec<Want>) {
        if self.par2.is_some() {
            return;
        }
        let nameless = (0..self.names.len()).any(|i| !self.settled[i] && !self.subject(i).is_some_and(usable));
        if !nameless && !(self.grouped && !self.sets.is_empty()) {
            if self.grouped {
                self.par2 = Some(None);
            }
            return;
        }
        if self.par2_file.is_none() {
            // The index; a recovery volume repeats it among much else, so only when there
            // is no index and no file is left to name.
            let par2s: Vec<usize> = (0..self.names.len())
                .filter(|&i| self.names[i].as_deref().is_some_and(is_par2) && self.store.files[i].segments > 0)
                .collect();
            let index = par2s.iter().copied().filter(|&i| self.names[i].as_deref().is_some_and(is_par2_index));
            let pick = match index.min_by_key(|&i| self.nzb.files[i].encoded_size) {
                Some(i) => Some(i),
                None if self.settled.iter().all(|&s| s) => par2s.into_iter().min_by_key(|&i| self.nzb.files[i].encoded_size),
                None => None,
            };
            self.par2_file = pick.map(|i| i as u32);
        }
        let Some(file) = self.par2_file else { return };
        let posted = &self.store.files[file as usize];
        let done = (0..posted.segments).all(|s| posted.articles.get(&s).is_some_and(|a| a.is_whole()) || posted.failed.contains_key(&s));
        if !done {
            wants.push(Want::All(file));
            return;
        }
        let bytes: Vec<u8> = posted.articles.values().flat_map(|a| a.data.iter().copied()).collect();
        let index = Index::parse(&bytes);
        let index = (!index.files.is_empty()).then_some(index);
        if let Some(index) = &index {
            for (i, posted) in self.store.files.iter_mut().enumerate() {
                if posted.size.is_none()
                    && let Some(d) = self.names[i].as_deref().and_then(|n| index.by_name(n))
                {
                    posted.size = Some(d.length);
                }
            }
        }
        self.par2 = Some(index);
    }
}
