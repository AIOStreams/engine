//! Readers in the reactor: their reads answered, their fetches started and stopped,
//! what they lose padded, and posted files sized.

use super::*;

/// A posted file's exact size, or `None` when no article shows it.
pub(crate) type Sized = Result<Option<u64>, FetchError>;

/// A fetch for a posted file's size.
pub(super) struct Sizing {
    pub(super) release: u64,
    pub(super) part: Part,
    pub(super) reply: SyncSender<Sized>,
}

/// A reader and the read it has yet to answer.
pub(super) struct Open {
    pub(super) release: u64,
    pub(super) target: u64,
    pub(super) reader: Reader,
    pub(super) waiting: Option<Waiting>,
    pub(super) background: bool,
}

pub(super) struct Waiting {
    pub(super) offset: u64,
    pub(super) max: u64,
    pub(super) reply: SyncSender<Answer>,
    pub(super) since: Time,
}

impl Reactor {
    /// Pads or gives up on what a reader lost, answers its waiting read if it can, and
    /// starts and stops its fetches.
    pub(super) fn pump(&mut self, id: u64, now: Time) {
        loop {
            let Some(open) = self.readers.get_mut(&id) else { return };
            let Some(release) = self.releases.get_mut(&open.release) else { return };
            let damage = self.targets.get_mut(&open.target);
            let mut padded = false;
            if let Some(damage) = damage {
                while let Some(lost) = open.reader.poll_lost() {
                    padded |= judge(damage, &mut open.reader, release, &lost, &self.events);
                }
            }
            if let Some(waiting) = open.waiting.take() {
                match open.reader.read(waiting.offset, waiting.max, release.keys()) {
                    Read::Pending => open.waiting = Some(waiting),
                    read => {
                        if let (Read::Data(chunks), Some(flow)) = (&read, self.flows.get_mut(&open.target)) {
                            flow.delivered += chunks.iter().map(|c| c.bytes().len() as u64).sum::<u64>();
                        }
                        if waiting.offset == 0
                            && let Read::Data(chunks) = &read
                            && let Some(first) = chunks.first()
                            && let Some(damage) = self.targets.get_mut(&open.target)
                        {
                            damage.learn_head(first.bytes());
                        }
                        let padded = self.targets.get(&open.target).map(|d| d.padded().to_vec()).unwrap_or_default();
                        let _ = waiting.reply.try_send(Answer { read, padded });
                    }
                }
            }
            while let Some(part) = open.reader.poll_cancel() {
                if let Some(fetch) = self.parts.remove(&(id, part)) {
                    self.reads.remove(&fetch);
                    self.session.cancel(fetch);
                }
            }
            for part in open.reader.poll_fetch() {
                let mut request = release.request(part);
                if open.background {
                    request.priority = Priority::Low;
                }
                // Known missing: padded without asking the providers again, unless rebuilt.
                if let Some(damage) = self.targets.get_mut(&open.target)
                    && damage.known(part.file, part.segment)
                    && !self.session.is_local(&request.id)
                    && let Some(lost) = open.reader.lost_at(part, Kind::Missing)
                    && judge(damage, &mut open.reader, release, &lost, &self.events)
                {
                    padded = true;
                    continue;
                }
                let fetch = self.session.fetch(request, now);
                self.reads.insert(fetch, (id, part));
                self.parts.insert((id, part), fetch);
            }
            // A waiting read's article goes ahead of read-ahead queued before it.
            if open.waiting.is_some()
                && let Some(part) = open.reader.needed()
                && let Some(&fetch) = self.parts.get(&(id, part))
            {
                self.session.hurry(fetch);
            }
            if !padded || open.waiting.is_none() {
                break;
            }
        }
        if let Some(moves) = self.readers.get_mut(&id).and_then(|open| open.reader.take_moves()) {
            self.move_volumes(id, &moves, now);
        }
    }

    fn move_volumes(&mut self, id: u64, moves: &Moves, now: Time) {
        let Some(release) = self.readers.get(&id).map(|open| open.release) else { return };
        let Some(r) = self.releases.get_mut(&release) else { return };
        r.moves.then(moves);
        log::info!("release {}: {} volumes posted under other volumes' numbers", r.nzb.hash, moves.len());
        let _ = self.events.send(Event::Moved { release: r.nzb.hash, moves: r.moves.clone() });
        let others: Vec<u64> = self.readers.iter().filter(|&(&other, open)| other != id && open.release == release).map(|(&other, _)| other).collect();
        for other in others {
            if let Some(open) = self.readers.get_mut(&other) {
                open.reader.move_volumes(moves);
            }
            self.pump(other, now);
        }
    }

    /// Fetches the article of a posted file that may show its size: the first, whose
    /// yEnc header states it, then the last, which ends there.
    pub(super) fn size_from(&mut self, release: u64, part: Part, reply: SyncSender<Sized>, now: Time) {
        let Some(r) = self.releases.get(&release) else { return };
        let fetch = self.session.fetch(r.request(part), now);
        self.sizings.insert(fetch, Sizing { release, part, reply });
    }

    pub(super) fn sized(&mut self, sizing: Sizing, result: Fetched, now: Time) {
        let Some(release) = self.releases.get_mut(&sizing.release) else { return };
        let article = match result {
            Ok(article) => article,
            Err(e) => {
                let _ = sizing.reply.try_send(Err(e));
                return;
            }
        };
        release.learn(sizing.part, article);
        let last = release.segments(sizing.part.file).saturating_sub(1);
        match release.known_size(sizing.part.file) {
            None if sizing.part.segment < last => {
                let part = Part { segment: last, ..sizing.part };
                self.size_from(sizing.release, part, sizing.reply, now);
            }
            size => {
                let _ = sizing.reply.try_send(Ok(size));
            }
        }
    }

    /// Splits the memory budget among the open readers, keeping one share for the
    /// articles at their positions and other work.
    pub(super) fn share(&mut self) {
        let share = self.session.memory().budget() as u64 / (self.readers.len() as u64 + 1);
        for (&id, open) in self.readers.iter_mut() {
            open.reader.share(share);
            // Cancelled now, as a reader no one reads from may not be pumped again.
            while let Some(part) = open.reader.poll_cancel() {
                if let Some(fetch) = self.parts.remove(&(id, part)) {
                    self.reads.remove(&fetch);
                    self.session.cancel(fetch);
                }
            }
        }
    }

    /// The read-ahead is the reader's furthest past its last seek: the player's, not a
    /// look at the file's index.
    pub(super) fn stream_status(&self, target: u64, now: Time) -> StreamStatus {
        let flow = self.flows.get(&target).copied().unwrap_or_default();
        let damage = self.targets.get(&target);
        let reader = self
            .readers
            .values()
            .filter(|r| r.target == target && !r.background)
            .max_by_key(|r| r.reader.consumed())
            .map(|r| {
                let (in_flight, window) = r.reader.in_flight();
                ReaderStatus {
                    position: r.reader.position(),
                    buffered: r.reader.buffered(),
                    in_flight,
                    window,
                    waiting: r.waiting.as_ref().map(|w| now.since(w.since)),
                    ahead: r.reader.ahead(),
                }
            });
        StreamStatus {
            delivered: flow.delivered,
            articles: flow.articles,
            received: flow.received,
            padded: damage.map_or(0, |d| d.padded().iter().map(|(from, to)| to - from).sum()),
            failed: damage.and_then(Damage::failed),
            reader,
            providers: self.session.status(),
            caching: self.session.caching(),
        }
    }

    pub(super) fn drop_reader(&mut self, id: u64) {
        if let Some(open) = self.readers.remove(&id) {
            let passed = open.reader.passed();
            let verified = self.verified.entry(open.target).or_insert_with(|| vec![false; passed.len()]);
            for (known, &now) in verified.iter_mut().zip(passed) {
                *known |= now;
            }
            self.share();
        }
        let fetches: Vec<(Part, FetchId)> = self.parts.iter().filter(|((r, _), _)| *r == id).map(|(&(_, p), &f)| (p, f)).collect();
        for (part, fetch) in fetches {
            self.parts.remove(&(id, part));
            self.reads.remove(&fetch);
            self.session.cancel(fetch);
        }
    }
}

/// Pads a lost article if the file can take it, and reports it; whether it was padded.
pub(super) fn judge(damage: &mut Damage, reader: &mut Reader, release: &mut Release, lost: &Lost, events: &Sender<Event>) -> bool {
    let decided = damage.decide(lost);
    if decided.is_ok() {
        reader.pad(lost);
    }
    if lost.kind == Kind::Missing && !release.holes.iter().any(|r| r.file == lost.file && lost.segment >= r.start && lost.segment < r.start + r.count) {
        let mut runs = Runs::from(&release.holes);
        runs.add(lost.file, lost.segment, 1);
        release.holes = runs.runs().to_vec();
    }
    let _ = events.send(Event::Hole {
        release: release.nzb.hash,
        file: lost.file,
        segment: lost.segment,
        kind: lost.kind,
        failed: decided.err(),
    });
    decided.is_ok()
}
