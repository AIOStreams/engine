//! What playing and checking each release have found, from the engine's events.

use super::*;

/// All-zero articles in a row that make a release suspect.
const SUSPECT_RUN: u32 = 2;

/// What playing and checking a release have found missing.
#[derive(Default)]
pub(super) struct Health {
    pub(super) verdict: Option<Verdict>,
    pub(super) why: Option<&'static str>,
    /// Articles gone on every provider, kept with the release.
    pub(super) missing: Runs,
    /// Articles lost another way, which a later provider may have.
    pub(super) lost: u32,
    /// Playback met damage, which a clean census doesn't undo.
    pub(super) played: bool,
    /// The census running, and whether it is a spot check.
    pub(super) census: Option<(u64, bool)>,
    /// What the last census to end found.
    pub(super) checked: Option<Snapshot>,
    /// Files damaged past what padding covers.
    pub(super) unplayable: Vec<String>,
    /// Articles read as all zeros; runs of them make the release suspect.
    pub(super) zeroed: Runs,
}

impl Health {
    /// Runs of all-zero articles: what a post of a torrent's missing pieces holds.
    pub(super) fn suspect(&self) -> bool {
        self.zeroed.longest() >= SUSPECT_RUN
    }
}

/// Gathers what the engine reports about each release, keeping missing articles with it.
pub(super) fn watch(events: Receiver<Event>, releases: &Releases, health: &Healths, engine: &Weak<Engine>) {
    for event in events {
        let mut all = health.lock().unwrap();
        let (release, found) = match event {
            Event::Zeroed { release, file, segment } => {
                all.entry(release).or_default().zeroed.add(file, segment, 1);
                continue;
            }
            Event::Hole { release, file, segment, kind, failed } => {
                let h = all.entry(release).or_default();
                h.played = true;
                h.verdict = match failed {
                    Some(_) => Some(Verdict::Failed),
                    None => h.verdict.or(Some(Verdict::Degraded)),
                };
                h.why = h.why.or(failed);
                if kind != Kind::Missing {
                    h.lost += 1;
                    continue;
                }
                (release, vec![Run { file, start: segment, count: 1 }])
            }
            Event::Census { id, release, snapshot, judgement } => {
                let h = all.entry(release).or_default();
                let spot = match h.census {
                    Some((running, spot)) if running == id => spot,
                    // Superseded by another census of the release.
                    _ => continue,
                };
                h.census = None;
                // A spot check that finds damage asks for a full census before any verdict.
                if spot && snapshot.missing > 0 {
                    let held = releases.lock().unwrap().get(&release).cloned();
                    if let (Some(held), Some(engine)) = (held, engine.upgrade()) {
                        h.census = Some((engine.census(&held.release, held.listing.targets(), None), false));
                    }
                    continue;
                }
                if judgement.verdict.is_some() {
                    h.unplayable = judgement.failed;
                }
                match judgement.verdict {
                    Some(Verdict::Failed) => {
                        h.verdict = Some(Verdict::Failed);
                        h.why = h.why.or(Some("missing on every provider"));
                    }
                    Some(Verdict::Degraded) => h.verdict = h.verdict.max(Some(Verdict::Degraded)),
                    Some(Verdict::Clean) if !h.played && h.verdict == Some(Verdict::Degraded) => h.verdict = Some(Verdict::Clean),
                    Some(Verdict::Clean) => h.verdict = h.verdict.or(Some(Verdict::Clean)),
                    None => {}
                }
                let found = snapshot.holes.clone();
                h.checked = Some(snapshot);
                (release, found)
            }
        };
        let h = all.entry(release).or_default();
        let before = h.missing.total();
        for r in &found {
            h.missing.add(r.file, r.start, r.count);
        }
        if h.missing.total() != before {
            let runs = h.missing.runs().to_vec();
            drop(all);
            if let Some(engine) = engine.upgrade() {
                engine.keep_holes(release, &runs);
            }
        }
    }
}
