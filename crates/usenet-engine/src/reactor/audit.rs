//! Censuses in the reactor: what each asks sent to the providers, the answers handed
//! back, and the done ones reported.

use super::*;

/// What a census reads its articles' ids from.
pub(crate) enum Audited {
    Nzb(Box<Nzb>),
    Release(u64),
}

/// A census the reactor drives.
pub(super) struct Auditing {
    pub(super) census: Census,
    pub(super) of: Audited,
    pub(super) priority: Priority,
    pub(super) probes: IdMap<FetchId, u64>,
    /// Told, with an error, if the post looks dead.
    pub(super) dead: Option<Reply>,
    /// The files it is judged for: each one's selector and the posted files it reads.
    pub(super) targets: Vec<(String, Vec<u32>)>,
    /// When it ends, finished or not.
    pub(super) until: Option<Time>,
    /// Misses it was last judged at.
    pub(super) judged: u32,
    /// Recovery blocks the PAR2 volumes' names declare, when repairs follow.
    pub(super) repairable: u32,
}

impl Reactor {
    /// Sends what each census asks, and reports those that are done; whether it asked any.
    pub(super) fn audit(&mut self, now: Time) -> bool {
        let mut asked = false;
        let mut done = Vec::new();
        for (&id, a) in &mut self.censuses {
            let nzb = match &a.of {
                Audited::Nzb(nzb) => &**nzb,
                Audited::Release(r) => match self.releases.get(r) {
                    Some(r) => &r.nzb,
                    None => {
                        done.push(id);
                        continue;
                    }
                },
            };
            for probe in a.census.poll(&mut self.trust) {
                let file = &nzb.files[probe.file as usize];
                let segment = nzb.segments.get(file.segments.start + probe.segment as usize);
                let fetch = self.session.probe(segment.id.to_string(), segment.number, probe.ask, probe.providers, a.priority, now);
                a.probes.insert(fetch, probe.tag);
                self.census_of.insert(fetch, id);
                asked = true;
            }
            if a.census.dead()
                && let Some(reply) = a.dead.take()
            {
                reply.send(Err(FetchError::Missing { everywhere: true }));
            }
            // Damage that already fails every target ends it, past what a repair could rebuild.
            let failed = a.census.missing() > a.judged.max(a.repairable) && {
                a.judged = a.census.missing();
                census::judge(&a.census.snapshot(), a.census.sampling(), &a.targets, nzb).verdict == Some(Verdict::Failed)
            };
            if failed || a.census.finished() || a.until.is_some_and(|until| now >= until) {
                done.push(id);
            }
        }
        for id in done {
            let Some(a) = self.censuses.remove(&id) else { continue };
            for fetch in a.probes.keys() {
                self.census_of.remove(fetch);
                self.session.cancel(*fetch);
            }
            let nzb = match &a.of {
                Audited::Nzb(nzb) => Some(&**nzb),
                Audited::Release(r) => self.releases.get(r).map(|r| &r.nzb),
            };
            if let Some(nzb) = nzb {
                let snapshot = a.census.snapshot();
                let judgement = census::judge(&snapshot, a.census.sampling(), &a.targets, nzb);
                let _ = self.events.send(Event::Census { id, release: nzb.hash, snapshot, judgement });
            }
        }
        asked
    }
}
