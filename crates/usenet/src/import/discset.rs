//! A disc in a release, posted as an image or as its folders: solved into its titles,
//! which the listing shows in its place.

use super::Want;
use super::rarset::{Failure, Solved, Volume};
use crate::archive::crypto::Keys;
use crate::archive::{Entry, Stop};
use crate::disc::{self, Folder, IMAGE_HEAD, Title};
use crate::layout::Layout;
use crate::store::{Store, View};
use std::borrow::Cow;

pub(crate) struct DiscSet {
    pub volumes: Vec<Volume>,
    pub solved: Option<Solved>,
    /// Where the titles go in the listing, and what they are named after.
    folder_path: String,
    stem: String,
    /// Other images' titles go in the same folder.
    shared: bool,
    /// The disc's folders in an archive, by the archive's indexes, with the archive index
    /// of each volume; an image, the one volume, when `None`.
    folders: Option<(Folder, Vec<usize>)>,
}

impl DiscSet {
    /// An image called `path`, one of `images` in its release or archive.
    pub fn image(volume: Volume, path: &str, images: &[&str]) -> DiscSet {
        let (folder_path, name) = path.rsplit_once('/').map_or(("", path), |(f, n)| (f, n));
        DiscSet {
            volumes: vec![volume],
            solved: None,
            folder_path: format!("{folder_path}/").trim_start_matches('/').to_string(),
            stem: name.rsplit_once('.').map_or(name, |(stem, _)| stem).to_string(),
            shared: images.iter().filter(|p| p.rsplit_once('/').map_or("", |(f, _)| f) == folder_path).count() > 1,
            folders: None,
        }
    }

    /// A disc's folders, whose files `volumes` are, in `files` order; `fallback` names it
    /// when its folders are at the archive's top.
    pub fn folders(folder: Folder, files: Vec<usize>, volumes: Vec<Volume>, fallback: &str) -> DiscSet {
        let root = folder.root.trim_end_matches('/');
        let stem = root.rsplit('/').next().filter(|s| !s.is_empty()).unwrap_or(fallback).to_string();
        DiscSet {
            volumes,
            solved: None,
            folder_path: folder.root.clone(),
            stem,
            shared: false,
            folders: Some((folder, files)),
        }
    }

    /// A disc posted as folders: their paths.
    pub fn dirs(&self) -> Option<[String; 2]> {
        self.folders.as_ref().map(|(folder, _)| folder.dirs())
    }

    /// The volumes its titles play, once solved.
    pub fn played(&self) -> Vec<usize> {
        let mut out: Vec<usize> = self.solved.iter().flat_map(|s| &s.entries).flat_map(|e| &e.runs).map(|r| r.member as usize).collect();
        out.sort_unstable();
        out.dedup();
        out
    }

    /// `sizes`: each volume's size where known.
    pub fn step(&mut self, store: &Store, keys: &Keys, sizes: &[Option<u64>]) -> Vec<Want> {
        if self.solved.is_some() {
            return Vec::new();
        }
        let mut needs = Vec::new();
        let titles = match &self.folders {
            None => {
                let layout = match (self.volumes[0].posted, sizes[0]) {
                    (Some(file), Some(size)) => Layout::posted(file, size),
                    (Some(file), None) => return vec![Want::Last(file)],
                    (None, _) => self.volumes[0].layout.clone(),
                };
                // The file system's start in one round rather than a read at a time.
                if let Err(Stop::Need(need)) = store.read(&layout, 0, IMAGE_HEAD.min(layout.size()), keys) {
                    return vec![Want::Bytes(need)];
                }
                let view = View { store, layout: &layout, keys };
                disc::image(&view, &self.stem, self.shared, &mut needs).map(Option::unwrap_or_default)
            }
            Some((folder, files)) => {
                let volume = |i: usize| &self.volumes[files.iter().position(|&f| f == i).expect("a file of the disc")].layout;
                let read = |i: usize| store.read(volume(i), 0, volume(i).size(), keys).map(Cow::into_owned);
                folder.titles(&self.stem, read, |i| volume(i).size(), &mut needs).map(|titles| {
                    titles
                        .into_iter()
                        .map(|mut t| {
                            for r in &mut t.runs {
                                r.member = files.iter().position(|&f| f == r.member as usize).expect("a file of the disc") as u32;
                            }
                            t
                        })
                        .collect()
                })
            }
        };
        match titles {
            Err(Stop::Need(need)) if needs.is_empty() => vec![Want::Bytes(need)],
            Err(Stop::Need(_)) => needs.into_iter().map(Want::Bytes).collect(),
            Ok(titles) if !titles.is_empty() => {
                self.solved = Some(Solved {
                    entries: titles.into_iter().map(|t| self.entry(t)).collect(),
                    failure: None,
                    missing: Vec::new(),
                });
                Vec::new()
            }
            // Not a disc, or not one it can read: it stays as it was posted.
            _ => {
                self.solved = Some(Solved {
                    entries: Vec::new(),
                    failure: Some(Failure::Parse),
                    missing: Vec::new(),
                });
                Vec::new()
            }
        }
    }

    fn entry(&self, title: Title) -> Entry {
        Entry {
            name: format!("{}{}", self.folder_path, title.name),
            size: title.size,
            runs: title.runs,
            stored: true,
            solid: false,
            encrypted: false,
            crypt: None,
            locked: None,
            incomplete: false,
        }
    }
}
