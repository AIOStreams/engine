//! Repairs from releases' PAR2 sets, run one at a time on their own thread: asked for,
//! or queued when a check or playback finds articles lost.

use super::health::standing;
use super::*;
use std::io;
use std::sync::mpsc::{Sender, channel};

const COUNT_POLL: Duration = Duration::from_millis(250);

#[derive(Clone)]
pub(super) struct Repairs {
    queue: Sender<ContentHash>,
}

struct Worker {
    engine: Weak<Engine>,
    health: Healths,
    releases: Releases,
    streams: Arc<Streams<(ContentHash, String)>>,
    notify: Option<Notify>,
}

impl Repairs {
    pub(super) fn start(
        engine: &Arc<Engine>,
        health: Healths,
        releases: Releases,
        streams: Arc<Streams<(ContentHash, String)>>,
        notify: Option<Notify>,
    ) -> io::Result<Repairs> {
        let (queue, queued) = channel();
        let worker = Worker {
            engine: Arc::downgrade(engine),
            health,
            releases,
            streams,
            notify,
        };
        thread::Builder::new().name("usenet-repair".into()).spawn(move || worker.run(queued))?;
        Ok(Repairs { queue })
    }

    /// False when one is waiting or running.
    pub(super) fn queue(&self, hash: ContentHash, h: &mut Health) -> bool {
        if h.repair.as_ref().is_some_and(|r| r.result.is_none()) {
            return false;
        }
        h.repair = Some(Repairing {
            progress: Progress {
                stage: Stage::Recovery,
                done: 0,
                total: 0,
            },
            queued: true,
            result: None,
            stop: Arc::new(AtomicBool::new(false)),
        });
        self.queue.send(hash).is_ok()
    }
}

impl Worker {
    fn run(self, queued: Receiver<ContentHash>) {
        for hash in queued {
            let Some(engine) = self.engine.upgrade() else { return };
            let started = self.health.lock().unwrap().get_mut(&hash).and_then(|h| {
                let counted = h.census.is_none() && h.checked.as_ref().is_some_and(|c| c.complete);
                let r = h.repair.as_mut().filter(|r| r.result.is_none())?;
                r.queued = false;
                Some((r.stop.clone(), counted))
            });
            // Removed while it waited.
            let Some((stop, counted)) = started else { continue };
            self.tell(hash);
            let report = |progress: Progress| {
                if let Some(r) = self.health.lock().unwrap().get_mut(&hash).and_then(|h| h.repair.as_mut()) {
                    r.progress = progress;
                }
            };
            if !counted && let Err(e) = self.count(&engine, hash, &report, &stop) {
                self.finish(hash, Err(e), &[]);
                continue;
            }
            let Some(mut added) = engine.kept_release(hash) else {
                self.finish(hash, Err("the release isn't kept".into()), &[]);
                continue;
            };
            let holes = self.health.lock().unwrap().get(&hash).map(|h| h.missing.runs().to_vec()).unwrap_or_default();
            log::debug!("release {hash}: repairing {} missing articles", holes.iter().map(|r| r.count as u64).sum::<u64>());
            // What was just found may not be kept with the release yet.
            added.release.holes = holes;
            let result = engine.repair(&added.release, &added.listing, &report, &stop);
            match &result {
                Ok(r) => log::debug!("release {hash}: {} articles rebuilt from {} bytes in {:?}", r.articles, r.read, r.took),
                Err(e) => log::debug!("release {hash} not repaired: {e}"),
            }
            self.finish(hash, result.map_err(|e| e.to_string()), &added.listing.targets());
        }
    }

    /// Checks every data article of the release, so the repair plans from all it has lost.
    /// The census's findings reach its health as any check's do.
    fn count(&self, engine: &Engine, hash: ContentHash, report: &dyn Fn(Progress), stop: &AtomicBool) -> Result<(), String> {
        let added = engine.kept_release(hash).ok_or("the release isn't kept")?;
        let targets = added.listing.targets();
        let opened = engine.open(added.release);
        let id = engine.census(&opened, targets, None);
        let ours = |h: &Health| h.census.is_some_and(|(running, _)| running == id);
        if let Some(h) = self.health.lock().unwrap().get_mut(&hash)
            && let Some((running, _)) = h.census.replace((id, false))
        {
            engine.cancel_census(running);
        }
        while self.health.lock().unwrap().get(&hash).is_some_and(ours) {
            if stop.load(Ordering::Relaxed) {
                engine.cancel_census(id);
                if let Some(h) = self.health.lock().unwrap().get_mut(&hash).filter(|h| ours(h)) {
                    h.census = None;
                }
                return Err("stopped".into());
            }
            if let Some((snapshot, _)) = engine.census_snapshot(id) {
                report(Progress { stage: Stage::Checking, done: snapshot.sampled as u64, total: snapshot.total as u64 });
            }
            thread::sleep(COUNT_POLL);
        }
        Ok(())
    }

    fn finish(&self, hash: ContentHash, result: Result<Repaired, String>, targets: &[(String, Vec<u32>)]) {
        if let Some(h) = self.health.lock().unwrap().get_mut(&hash) {
            if let Ok(repaired) = &result {
                h.missing = Runs::from(&repaired.holes);
                // Holes left only where no player reads, like the set's own volumes.
                if !repaired.holes.iter().any(|r| targets.iter().any(|(_, files)| files.contains(&r.file))) {
                    (h.verdict, h.why, h.played) = (Some(Verdict::Clean), None, false);
                    h.unplayable.clear();
                }
            }
            if let Some(r) = h.repair.as_mut() {
                r.result = Some(result);
            }
        }
        // Opened while the rebuilt articles were holes, which their damage remembers.
        self.streams.close(|(h, _)| *h == hash);
        self.releases.lock().unwrap().remove(&hash);
        self.tell(hash);
    }

    fn tell(&self, hash: ContentHash) {
        let message = self.health.lock().unwrap().get(&hash).map(|h| standing(hash, h));
        if let (Some(message), Some(notify)) = (message, &self.notify) {
            notify(message);
        }
    }
}
