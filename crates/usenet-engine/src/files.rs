//! The files of a release a player can be served, and which one plays when none is named.

use crate::{Error, Opened};
use usenet::filetype::FileType;
use usenet::import::{Listed, Listing};
use usenet::layout::Layout;
use usenet::read::Check;

/// A file of a release, as a stream of it needs.
pub struct File {
    pub name: String,
    pub layout: Layout,
    pub checks: Vec<Check>,
    pub matroska: bool,
}

/// A posted file served as it is: not an archive's.
pub fn servable(f: &Listed) -> bool {
    f.inner.is_empty() && f.error.is_none()
}

pub struct Playable<'a> {
    pub selector: String,
    pub name: &'a str,
    pub size: u64,
    exact: bool,
}

pub fn playable(listing: &Listing) -> impl Iterator<Item = Playable<'_>> {
    let plain = listing
        .files
        .iter()
        .filter(|f| servable(f) && f.kind.is_media() && f.kind.streamable)
        .map(|f| Playable {
            selector: f.index.to_string(),
            name: f.name.as_deref().unwrap_or(""),
            size: f.size,
            exact: f.exact,
        });
    let inner = listing
        .files
        .iter()
        .flat_map(|f| &f.inner)
        .filter(|i| i.streamable() && i.kind.is_media() && i.layout.is_some())
        .map(|i| Playable {
            selector: i.path.clone(),
            name: &i.path,
            size: i.size,
            exact: true,
        });
    plain.chain(inner)
}

/// The file a player will ask for when there is no choosing, by its selector: the one
/// playable file of a known size that isn't dwarfed by another, as a sample is. Finding it
/// fetches nothing.
pub fn best(listing: &Listing) -> Option<String> {
    alone(playable(listing).filter(|p| p.exact).collect())
}

/// The one playable file not dwarfed by another, counting files whose size only the NZB
/// estimates: a pack's unread episodes still rival it.
pub fn sole(listing: &Listing) -> Option<String> {
    alone(playable(listing).collect())
}

fn alone(files: Vec<Playable>) -> Option<String> {
    let largest = files.iter().map(|p| p.size).max()?;
    let mut rivals = files.into_iter().filter(|p| p.size * 4 >= largest);
    match (rivals.next(), rivals.next()) {
        (Some(only), None) => Some(only.selector),
        _ => None,
    }
}

/// A posted file by its index, or a file inside an archive by its path; `None` when there
/// is no such file. A posted file no fetched article has shown the size of costs one.
pub fn file(listing: &Listing, release: &Opened, selector: &str) -> Result<Option<File>, Error> {
    let matroska = |kind: &FileType| kind.format.as_deref() == Some("matroska");
    if let Ok(index) = selector.parse::<u32>()
        && let Some(f) = listing.files.iter().find(|f| f.index == index && servable(f))
    {
        let size = match f.exact {
            true => f.size,
            false => release.posted_size(index)?.ok_or(Error::NoSize)?,
        };
        return Ok(Some(File {
            name: f.name.as_deref().map_or_else(|| format!("file{index}"), short),
            layout: Layout::posted(f.index, size),
            checks: Vec::new(),
            matroska: matroska(&f.kind),
        }));
    }
    let inner = listing.files.iter().flat_map(|f| &f.inner).find(|i| i.path == selector && i.streamable());
    Ok(inner.and_then(|i| {
        Some(File {
            name: short(&i.path),
            layout: i.layout.clone()?,
            checks: i.checks.clone(),
            matroska: matroska(&i.kind),
        })
    }))
}

/// The playable file called `name` in any folder, else the `best`, else the largest.
pub fn named(listing: &Listing, release: &Opened, name: Option<&str>) -> Result<Option<File>, Error> {
    let want = name.map(|n| short(n).to_lowercase());
    let selector = want
        .and_then(|want| playable(listing).find(|p| short(p.name).to_lowercase() == want))
        .map(|p| p.selector)
        .or_else(|| best(listing))
        .or_else(|| playable(listing).max_by_key(|p| p.size).map(|p| p.selector));
    match selector {
        Some(selector) => file(listing, release, &selector),
        None => Ok(None),
    }
}

fn short(path: &str) -> String {
    path.rsplit(['/', '\\']).next().unwrap_or(path).to_string()
}
