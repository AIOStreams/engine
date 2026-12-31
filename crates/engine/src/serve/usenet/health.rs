//! What playing and checking each release have found, from the engine's events.

use super::files::{self, damage};
use super::*;

/// All-zero articles in a row that make a release suspect.
const SUSPECT_RUN: u32 = 2;

/// Where a release's standing goes when it changes: the parent, over its IPC channel.
pub type Notify = Arc<dyn Fn(Value) + Send + Sync>;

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
    /// The last repair, or the one running.
    pub(super) repair: Option<Repairing>,
}

pub(super) struct Repairing {
    pub(super) progress: Progress,
    pub(super) queued: bool,
    pub(super) result: Option<Result<Repaired, String>>,
    pub(super) stop: Arc<AtomicBool>,
}

type Standing = (Option<Verdict>, Option<&'static str>, Vec<String>, bool, bool);

impl Health {
    /// Runs of all-zero articles: what a post of a torrent's missing pieces holds.
    pub(super) fn suspect(&self) -> bool {
        self.zeroed.longest() >= SUSPECT_RUN
    }

    fn wants_repair(&self) -> bool {
        self.census.is_none()
            && matches!(self.verdict, Some(Verdict::Degraded | Verdict::Failed))
            && self.repair.as_ref().is_none_or(|r| matches!(r.result, Some(Ok(_))))
    }

    /// What the parent decides on: whether to offer the release, and why not.
    fn standing(&self) -> Standing {
        (self.verdict, self.why, self.unplayable.clone(), self.suspect(), self.census.is_some())
    }

    /// Takes in what an event found, giving back the articles it found missing.
    fn take(&mut self, event: Event, releases: &Releases, engine: &Weak<Engine>) -> Vec<Run> {
        match event {
            Event::Zeroed { file, segment, .. } => {
                self.zeroed.add(file, segment, 1);
                Vec::new()
            }
            Event::Moved { .. } => Vec::new(),
            Event::Hole { file, segment, kind, failed, .. } => {
                self.played = true;
                self.verdict = match failed {
                    Some(_) => Some(Verdict::Failed),
                    None => self.verdict.or(Some(Verdict::Degraded)),
                };
                self.why = self.why.or(failed);
                if kind != Kind::Missing {
                    self.lost += 1;
                    return Vec::new();
                }
                vec![Run { file, start: segment, count: 1 }]
            }
            Event::Census { id, release, snapshot, judgement } => {
                let spot = match self.census {
                    Some((running, spot)) if running == id => spot,
                    // Superseded by another census of the release.
                    _ => return Vec::new(),
                };
                self.census = None;
                // A spot check that finds damage asks for a full census before any verdict.
                if spot && snapshot.missing > 0 {
                    let held = releases.lock().unwrap().get(&release).cloned();
                    if let (Some(held), Some(engine)) = (held, engine.upgrade()) {
                        self.census = Some((engine.census(&held.release, held.listing.targets(), None), false));
                    }
                    return Vec::new();
                }
                if judgement.verdict.is_some() {
                    self.unplayable = judgement.failed;
                }
                match judgement.verdict {
                    Some(Verdict::Failed) => {
                        self.verdict = Some(Verdict::Failed);
                        self.why = self.why.or(Some("missing on every provider"));
                    }
                    Some(Verdict::Degraded) => self.verdict = self.verdict.max(Some(Verdict::Degraded)),
                    Some(Verdict::Clean) if !self.played && self.verdict == Some(Verdict::Degraded) => {
                        self.verdict = Some(Verdict::Clean)
                    }
                    Some(Verdict::Clean) => self.verdict = self.verdict.or(Some(Verdict::Clean)),
                    None => {}
                }
                let found = snapshot.holes.clone();
                self.checked = Some(snapshot);
                found
            }
        }
    }
}

pub(super) fn standing(release: ContentHash, h: &Health) -> Value {
    json!({ "type": "usenet", "release": release.to_string(), "damage": damage(h, None) })
}

/// Gathers what the engine reports about each release, keeping missing articles and moved
/// volumes with it, queueing repairs, and telling the parent when a release's standing
/// changes.
pub(super) struct Watcher {
    pub(super) releases: Releases,
    pub(super) health: Healths,
    pub(super) engine: Weak<Engine>,
    pub(super) notify: Option<Notify>,
    pub(super) repairs: Repairs,
    pub(super) auto_repair: Arc<AtomicBool>,
}

impl Watcher {
    pub(super) fn watch(self, events: Receiver<Event>) {
        for event in events {
            let release = match &event {
                Event::Hole { release, .. } | Event::Census { release, .. } | Event::Zeroed { release, .. } => *release,
                Event::Moved { release, moves } => {
                    if let Some(engine) = self.engine.upgrade() {
                        engine.keep_moves(*release, moves);
                    }
                    continue;
                }
            };
            let mut all = self.health.lock().unwrap();
            let h = all.entry(release).or_default();
            let before = h.standing();
            let found = h.take(event, &self.releases, &self.engine);
            let total = h.missing.total();
            for r in &found {
                h.missing.add(r.file, r.start, r.count);
            }
            if (h.verdict, h.suspect()) != (before.0, before.3) {
                match h.verdict {
                    Some(Verdict::Failed) => log::warn!("release {release} unplayable: {}", h.why.unwrap_or("damaged")),
                    Some(Verdict::Degraded) => log::info!(
                        "release {release} damaged: {} articles missing everywhere, {} lost another way",
                        h.missing.total(),
                        h.lost
                    ),
                    _ if h.suspect() => log::warn!("release {release} suspect: runs of all-zero articles"),
                    _ => log::debug!("release {release} clean"),
                }
            }
            let runs = (h.missing.total() != total).then(|| h.missing.runs().to_vec());
            let repair = !found.is_empty()
                && self.auto_repair.load(Ordering::Relaxed)
                && h.wants_repair()
                && self.releases.lock().unwrap().get(&release).is_some_and(|held| files::has_par2(&held.listing))
                && self.repairs.queue(release, h);
            let message = (self.notify.is_some() && (repair || h.standing() != before)).then(|| standing(release, h));
            drop(all);
            if let (Some(runs), Some(engine)) = (runs, self.engine.upgrade()) {
                engine.keep_holes(release, &runs);
            }
            if let (Some(message), Some(notify)) = (message, &self.notify) {
                notify(message);
            }
        }
    }
}
