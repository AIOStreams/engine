//! A release's files: the ones it serves, and how it is described.

use super::*;
use usenet_engine::files::{self, File, servable};

impl Held {
    /// A posted file by its index, or a file inside an archive by its path.
    pub(super) fn file(&self, selector: &str) -> Result<File, Failure> {
        files::file(&self.listing, &self.release, selector)
            .map_err(failure)?
            .ok_or(Failure(404, "no such file".into()))
    }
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
        "par2": has_par2(listing),
        "files": files,
    })
}

pub(super) fn has_par2(listing: &Listing) -> bool {
    listing.files.iter().any(|f| f.name.as_deref().is_some_and(|n| n.to_ascii_lowercase().ends_with(".par2")))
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
        "repair": h.repair.as_ref().map(|r| json!({
            "stage": format!("{:?}", r.progress.stage).to_lowercase(),
            "done": r.progress.done,
            "total": r.progress.total,
            "running": r.result.is_none(),
            "queued": r.queued,
            "rebuilt": r.result.as_ref().and_then(|r| r.as_ref().ok()).map(|r| r.articles),
            "error": r.result.as_ref().and_then(|r| r.as_ref().err()),
        })),
        "checked": h.checked.as_ref().map(|c| json!({
            "sampled": c.sampled,
            "total": c.total,
            "missing": c.missing,
            "complete": c.complete,
            "fallback": c.fallback,
        })),
    })
}
