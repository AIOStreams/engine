//! A release's files: the ones it serves, and how it is described.

use super::*;

impl Held {
    /// The file a player will ask for when there is no choosing: the one playable file
    /// that isn't dwarfed by it, as a sample is. A season pack's episode is warmed when its
    /// stream is minted instead.
    pub(super) fn best(&self) -> Option<Layout> {
        let files = &self.listing.files;
        let plain = files
            .iter()
            .filter(|f| servable(f) && f.exact && f.kind.is_media() && f.kind.streamable)
            .map(|f| (f.size, Some(Layout::posted(f.index, f.size))));
        let inner = files
            .iter()
            .flat_map(|f| &f.inner)
            .filter(|i| i.streamable() && i.kind.is_media())
            .map(|i| (i.size, i.layout.clone()));
        let playable: Vec<(u64, Option<Layout>)> = plain.chain(inner).collect();
        let largest = playable.iter().map(|(size, _)| *size).max()?;
        let mut rivals = playable.into_iter().filter(|(size, _)| size * 4 >= largest);
        match (rivals.next(), rivals.next()) {
            (Some((_, only)), None) => only,
            _ => None,
        }
    }

    /// A posted file by its index, or a file inside an archive by its path.
    pub(super) fn file(&self, selector: &str) -> Result<File, Failure> {
        let matroska = |kind: &FileType| kind.format.as_deref() == Some("matroska");
        if let Ok(index) = selector.parse::<u32>()
            && let Some(f) = self.listing.files.iter().find(|f| f.index == index && servable(f))
        {
            let size = match f.exact {
                true => f.size,
                false => match self.release.posted_size(index).map_err(failure)? {
                    Some(size) => size,
                    None => return Err(Failure(409, "no article shows the file's size".into())),
                },
            };
            return Ok(File {
                name: f.name.as_deref().map_or_else(|| format!("file{index}"), short),
                layout: Layout::posted(f.index, size),
                checks: Vec::new(),
                matroska: matroska(&f.kind),
            });
        }
        let inner = self
            .listing
            .files
            .iter()
            .flat_map(|f| &f.inner)
            .find(|i| i.path == selector && i.streamable());
        let file = inner.and_then(|i| {
            Some(File {
                name: short(&i.path),
                layout: i.layout.clone()?,
                checks: i.checks.clone(),
                matroska: matroska(&i.kind),
            })
        });
        file.ok_or(Failure(404, "no such file".into()))
    }
}

/// A file of a release, as a stream of it needs.
pub(super) struct File {
    pub(super) name: String,
    pub(super) layout: Layout,
    pub(super) checks: Vec<Check>,
    pub(super) matroska: bool,
}

/// A posted file served as it is: not an archive's.
pub(super) fn servable(f: &Listed) -> bool {
    f.inner.is_empty() && f.error.is_none()
}

/// `progress` is the running census's articles checked and its total.
pub(super) fn describe(hash: ContentHash, held: &Held, health: Option<&Health>, progress: Option<(u32, u32)>) -> Value {
    let listing = &held.listing;
    let files: Vec<Value> = listing
        .files
        .iter()
        .map(|f| {
            let inner: Vec<Value> = f
                .inner
                .iter()
                .map(|i| {
                    let streamable = i.streamable() && i.layout.is_some();
                    json!({
                        "path": i.path,
                        "size": i.size,
                        "category": format!("{:?}", i.kind.category).to_lowercase(),
                        "format": i.kind.format,
                        "streamable": streamable,
                        "reason": i.reason.map(|r| r.as_str()),
                        "selector": streamable.then_some(&i.path),
                    })
                })
                .collect();
            json!({
                "index": f.index,
                "name": f.name,
                "size": f.size,
                "exact": f.exact,
                "category": format!("{:?}", f.kind.category).to_lowercase(),
                "format": f.kind.format,
                "streamable": servable(f) && f.kind.streamable,
                "error": f.error,
                "selector": servable(f).then(|| f.index.to_string()),
                "inner": inner,
            })
        })
        .collect();
    json!({
        "hash": hash.to_string(),
        "importMs": held.took.as_millis() as u64,
        "kept": held.kept,
        "streamable": listing.streamable,
        "dead": listing.dead,
        "unavailable": listing.unavailable,
        "damage": health.map(|h| damage(h, progress)),
        "files": files,
    })
}

pub(super) fn damage(h: &Health, progress: Option<(u32, u32)>) -> Value {
    json!({
        "progress": progress.map(|(sampled, total)| json!({ "sampled": sampled, "total": total })),
        "verdict": h.verdict,
        "why": h.why,
        "holes": h.missing.runs().iter().map(|r| [r.file, r.start, r.count]).collect::<Vec<_>>(),
        "lost": h.lost,
        "unplayable": h.unplayable,
        "suspect": h.suspect(),
        "zeroed": h.zeroed.total(),
        "checking": h.census.is_some(),
        "checked": h.checked.as_ref().map(|c| json!({
            "sampled": c.sampled,
            "total": c.total,
            "missing": c.missing,
            "complete": c.complete,
            "fallback": c.fallback,
        })),
    })
}
