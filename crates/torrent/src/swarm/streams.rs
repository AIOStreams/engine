//! Streams and their readers: choosing files, reads, waits and readiness.

use super::demand::{FileSpan, Opened, Reader, Stream, StreamOptions};
use super::{Torrent, schedule, wait};
use crate::action::{Candidate, Event, Failure, Read};
use crate::ctx::Ctx;
use crate::id::{ConnId, IdMap, ReaderId, StreamId};
use crate::peer::Peer;
use crate::store::Chunk;
use crate::wire::BLOCK;
use crate::{FileChoice, Time};
use std::time::Duration;

const WAIT_REPORT: Duration = Duration::from_secs(1);

impl Torrent {
    pub(super) fn resolve_streams(&mut self, ctx: &mut Ctx) {
        let Some(meta) = self.meta.clone() else {
            return;
        };
        for s in self
            .streams
            .iter_mut()
            .filter(|s| s.file.is_none() && !s.failed && !s.asked)
        {
            match meta.choose(&s.choice) {
                Some(index) => {
                    let f = &meta.files()[index];
                    s.file = Some(FileSpan {
                        index,
                        offset: f.offset(),
                        length: f.length(),
                    });
                    ctx.out.emit(Event::StreamReady {
                        stream: s.id,
                        file: index,
                        name: f.name().to_string(),
                        length: f.length(),
                    });
                }
                None if matches!(s.choice, FileChoice::Hint { .. }) => {
                    s.asked = true;
                    let files = meta
                        .main_videos()
                        .into_iter()
                        .map(|index| {
                            let f = &meta.files()[index];
                            Candidate {
                                index,
                                path: f.path().join("/"),
                                length: f.length(),
                            }
                        })
                        .collect();
                    ctx.out.emit(Event::StreamFiles {
                        stream: s.id,
                        files,
                    });
                }
                None => {
                    s.failed = true;
                    ctx.out.emit(Event::StreamFailed {
                        stream: s.id,
                        reason: Failure::NoFile,
                    });
                }
            }
        }
    }

    pub fn open(&mut self, id: StreamId, choice: FileChoice, opts: StreamOptions, ctx: &mut Ctx) {
        self.unpark(ctx);
        self.last_used = ctx.now;
        self.streamed = true;
        self.streams.push(Stream::new(id, choice, opts, ctx.now));
        self.resolve_streams(ctx);
        self.wants_dirty = true;
        self.dial(ctx);
        self.assign_due = true;
    }

    pub fn choose(&mut self, id: StreamId, index: usize, ctx: &mut Ctx) {
        let Some(s) = self.streams.iter_mut().find(|s| s.id == id && s.asked) else {
            return;
        };
        s.choice = FileChoice::Index(index);
        s.asked = false;
        self.resolve_streams(ctx);
        self.wants_dirty = true;
        self.assign_due = true;
    }

    pub fn close(&mut self, id: StreamId, now: Time) -> Vec<ReaderId> {
        self.last_used = now;
        let Some(i) = self.streams.iter().position(|s| s.id == id) else {
            return Vec::new();
        };
        let s = self.streams.remove(i);
        let readers: Vec<ReaderId> = s.readers.iter().map(|r| r.id).collect();
        self.waiters.retain(|w| !readers.contains(&w.reader));
        self.wants_dirty = true;
        self.release(self.memory);
        readers
    }

    /// Whether a verified piece is held in memory or the disk cache.
    pub(super) fn holds(&self, piece: u32) -> bool {
        self.store.has_whole(piece) || self.cached.contains(piece)
    }

    /// Whether a read at the start of the stream's file would get bytes now.
    fn head_ready(&self, s: &Stream) -> bool {
        let (Some(f), Some(meta)) = (s.file, self.meta.as_ref()) else {
            return false;
        };
        let piece = meta.piece_at(f.offset);
        let within = (f.offset - meta.piece_offset(piece)) as u32;
        if self.holds(piece) || self.store.get(piece).is_some_and(|h| h.contains(within)) {
            return true;
        }
        let block = ((f.offset - meta.piece_offset(piece)) / BLOCK as u64) as u32;
        let peers = &self.peers;
        let trusted = |c: ConnId| peers.get(&c).is_some_and(Peer::trusted);
        !s.opts.verified_only
            && self
                .pieces
                .as_ref()
                .is_some_and(|p| p.readable_run(piece, block, trusted) > 0)
    }

    /// Sends `Event::Readable` for streams whose opening bytes just became readable.
    pub(super) fn report_readable(&mut self, ctx: &mut Ctx) {
        if self.streams.iter().all(|s| s.readable) {
            return;
        }
        let ready: Vec<StreamId> = self
            .streams
            .iter()
            .filter(|s| !s.readable && self.head_ready(s))
            .map(|s| s.id)
            .collect();
        for s in self.streams.iter_mut().filter(|s| ready.contains(&s.id)) {
            s.readable = true;
            log::debug!("{}: stream {} readable", self.hash, s.id.0);
            ctx.out.emit(Event::Readable { stream: s.id });
        }
    }

    pub fn add_reader(&mut self, stream: StreamId, reader: ReaderId, background: bool, now: Time) {
        if let Some(s) = self.streams.iter_mut().find(|s| s.id == stream) {
            let pos = s.cursor;
            s.readers.push(Reader {
                id: reader,
                pos,
                last: now,
                background,
            });
            let opened = match (s.opened, background) {
                (Opened::Nobody | Opened::Background, true) => Opened::Background,
                _ => Opened::Players,
            };
            if opened != s.opened {
                s.opened = opened;
                self.wants_dirty = true;
            }
        }
    }

    pub fn drop_reader(&mut self, stream: StreamId, reader: ReaderId) {
        if let Some(s) = self.streams.iter_mut().find(|s| s.id == stream) {
            s.readers.retain(|r| r.id != reader);
        }
        self.waiters.retain(|w| w.reader != reader);
        self.wants_dirty = true;
    }

    pub fn read(
        &mut self,
        stream: StreamId,
        reader: ReaderId,
        offset: u64,
        max: usize,
        ctx: &mut Ctx,
    ) -> Read {
        self.last_used = ctx.now;
        self.time(stream);
        let Some(s) = self.streams.iter_mut().find(|s| s.id == stream) else {
            return Read::Failed(Failure::Closed);
        };
        if s.failed {
            return Read::Failed(Failure::NoFile);
        }
        if let Some(i) = s.corrupted.iter().position(|r| *r == reader) {
            s.corrupted.swap_remove(i);
            return Read::Failed(Failure::Corrupt);
        }
        let (Some(f), Some(meta)) = (s.file, self.meta.clone()) else {
            wait(&mut self.waiters, reader, None, ctx.now);
            return Read::Pending;
        };
        if offset >= f.length {
            return Read::End;
        }
        let at = f.offset + offset;
        let mut background = false;
        if let Some(r) = s.readers.iter_mut().find(|r| r.id == reader) {
            if meta.piece_at(f.offset + r.pos) != meta.piece_at(at) {
                self.wants_dirty = true;
            }
            r.pos = offset;
            r.last = ctx.now;
            background = r.background;
        }
        if !background {
            if meta.piece_at(f.offset + s.cursor) != meta.piece_at(at) {
                self.wants_dirty = true;
            }
            s.cursor = offset;
            s.last_read = ctx.now;
        }
        let end = at + (f.length - offset).min(max as u64);
        let early = !s.opts.verified_only;
        let mut chunks = Vec::new();
        let mut pos = at;
        let mut cached = None;
        while pos < end {
            let piece = meta.piece_at(pos);
            let base = meta.piece_offset(piece);
            let within = (pos - base) as usize;
            if let Some(h) = self.store.get(piece)
                && h.contains(within as u32)
            {
                let stop = (base + h.end() as u64).min(end);
                let from = within - h.start as usize;
                chunks.push(Chunk::new(
                    h.buf.clone(),
                    from..from + (stop - pos) as usize,
                ));
                pos = stop;
                continue;
            }
            if self.cached.contains(piece) {
                cached = Some(piece);
                break;
            }
            let Some(pieces) = self.pieces.as_mut().filter(|_| early) else {
                break;
            };
            let peers = &self.peers;
            let trusted = |c: ConnId| peers.get(&c).is_some_and(Peer::trusted);
            let block = within as u32 / BLOCK;
            let run = pieces.readable_run(piece, block, trusted);
            if run == 0 {
                break;
            }
            let run_end = ((block + run) * BLOCK).min(meta.piece_size(piece)) as u64;
            let stop = (base + run_end).min(end);
            chunks.push(Chunk::owned(pieces.serve(
                piece,
                within,
                (stop - base) as usize,
            )));
            pos = stop;
            if stop < base + meta.piece_size(piece) as u64 {
                break;
            }
        }
        s.delivered += pos - at;
        if let Some(piece) = cached {
            self.load(piece, ctx);
        }
        if chunks.is_empty() {
            wait(&mut self.waiters, reader, Some(at), ctx.now);
            self.assign_due = true;
            return Read::Pending;
        }
        self.assign_due = true;
        Read::Data(chunks)
    }

    /// Logs the state of pieces readers have waited on for a while.
    pub(super) fn report_waits(&mut self, now: Time) {
        if !log::log_enabled!(log::Level::Debug) {
            return;
        }
        let (Some(meta), Some(pieces)) = (self.meta.as_ref(), self.pieces.as_ref()) else {
            return;
        };
        for w in &mut self.waiters {
            let Some(at) = w.at else { continue };
            if now.since(w.reported) < WAIT_REPORT || now.since(w.since) < WAIT_REPORT {
                continue;
            }
            w.reported = now;
            let piece = meta.piece_at(at);
            let state = match pieces.partial(piece) {
                _ if pieces.have.get(piece) => format!("held: {}", self.store.has_whole(piece)),
                None => "not started".to_string(),
                Some(p) => {
                    let index = ((at - meta.piece_offset(piece)) / BLOCK as u64) as usize;
                    let here = p.blocks.get(index).map_or("?".into(), |b| {
                        format!(
                            "{}{}{}",
                            if b.received() { "received" } else { "open" },
                            if b.confirmed { " confirmed" } else { "" },
                            if b.confirming.is_some() {
                                " confirming"
                            } else {
                                ""
                            },
                        )
                    });
                    let open: Vec<String> = p
                        .blocks
                        .iter()
                        .enumerate()
                        .filter(|(_, b)| !b.received())
                        .take(4)
                        .map(|(i, b)| {
                            let askers: Vec<String> = b
                                .asked
                                .iter()
                                .flatten()
                                .chain(b.writer.iter())
                                .map(|c| describe_asker(&self.peers, *c, piece, i as u32, now))
                                .collect();
                            let busy = [b.asked[0], b.asked[1], b.writer];
                            let racer = schedule::racer(&self.peers, piece, &busy, &p.avoid, now)
                                .map_or("none".into(), |(c, eta)| format!("{} in {eta:.2}s", c.0));
                            format!(
                                "#{i} {}ms {askers:?} racer {racer}",
                                now.since(b.at).as_millis()
                            )
                        })
                        .collect();
                    format!(
                        "block {index} {here}, received {}/{} open {open:?}",
                        p.received,
                        p.blocks.len(),
                    )
                }
            };
            log::debug!(
                "{}: reader waited {} ms for piece {piece}: {state}",
                self.hash,
                now.since(w.since).as_millis()
            );
        }
    }
}

fn describe_asker(
    peers: &IdMap<ConnId, Peer>,
    conn: ConnId,
    piece: u32,
    block: u32,
    now: Time,
) -> String {
    let Some(p) = peers.get(&conn) else {
        return format!("{} gone", conn.0);
    };
    let place = p
        .queued(piece, block)
        .map_or("unqueued".into(), |q| format!("{q}/{}", p.inflight.len()));
    let eta = schedule::asked_eta(peers, conn, piece, block, now);
    format!(
        "{} {:.0}KiB/s at {place} eta {eta:.2}s quiet {}ms{}",
        conn.0,
        p.rate.get() / 1024.0,
        now.since(p.last_block).as_millis(),
        if p.writing == Some((piece, block)) {
            " writing"
        } else {
            ""
        },
    )
}
