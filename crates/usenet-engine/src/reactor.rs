use crate::disk::{Disk, Loaded, Job};
use mio::{Events, Poll, Token};
use net::Sockets;
use std::collections::HashMap;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, SyncSender, TryRecvError};
use std::time::{Duration, Instant};
use usenet::Time;
use usenet::article::Article;
use usenet::fetch::{Action, Event, FetchError, FetchId, Request, Session};

pub(crate) const WAKER: Token = Token(0);

pub(crate) type Fetched = Result<Arc<Article>, FetchError>;

/// Where a fetch's article goes: its own channel, or one shared by many fetches, tagged.
pub(crate) enum Reply {
    One(SyncSender<Fetched>),
    Tagged(u64, Sender<(u64, Fetched)>),
}

impl Reply {
    fn send(self, result: Fetched) {
        match self {
            Reply::One(tx) => {
                let _ = tx.try_send(result);
            }
            Reply::Tagged(tag, tx) => {
                let _ = tx.send((tag, result));
            }
        }
    }
}

pub(crate) enum Command {
    Fetch { ticket: u64, request: Request, reply: Reply },
    Cancel(u64),
    Call(Box<dyn FnOnce(&mut Session) + Send>),
    Stop,
}

/// The one thread that owns the session and its sockets.
pub(crate) struct Reactor {
    poll: Poll,
    session: Session,
    sockets: Sockets,
    commands: Receiver<Command>,
    disk: Option<Disk>,
    done: Receiver<Loaded>,
    clock: Instant,
    tickets: HashMap<u64, FetchId>,
    replies: HashMap<FetchId, (u64, Reply)>,
}

/// The session as the sockets see it.
struct Core<'a> {
    session: &'a mut Session,
    now: Time,
}

impl Reactor {
    pub fn new(
        poll: Poll,
        session: Session,
        sockets: Sockets,
        commands: Receiver<Command>,
        disk: Option<Disk>,
        done: Receiver<Loaded>,
    ) -> Reactor {
        Reactor {
            poll,
            session,
            sockets,
            commands,
            disk,
            done,
            clock: Instant::now(),
            tickets: HashMap::new(),
            replies: HashMap::new(),
        }
    }

    fn now(&self) -> Time {
        Time::from_micros(self.clock.elapsed().as_micros() as u64)
    }

    pub fn run(mut self) {
        let mut events = Events::with_capacity(1024);
        loop {
            let now = self.now();
            let timeout = if self.sockets.busy() {
                Duration::ZERO
            } else {
                self.session.deadline().since(now)
            };
            if let Err(e) = self.poll.poll(&mut events, Some(timeout))
                && e.kind() != ErrorKind::Interrupted
            {
                log::error!("poll failed: {e}");
                return;
            }
            let now = self.now();
            let mut core = Core {
                session: &mut self.session,
                now,
            };
            self.sockets.tick(&mut core);
            for event in events.iter() {
                self.sockets.ready(event, &mut core);
            }
            self.sockets.pump(&mut core);
            if !self.handle_commands(now) {
                return;
            }
            while let Ok(Loaded { load, article }) = self.done.try_recv() {
                self.session.loaded(load, article, now);
            }
            if now >= self.session.deadline() {
                self.session.tick(now);
            }
            self.perform(now);
            self.forward_events();
        }
    }

    fn handle_commands(&mut self, now: Time) -> bool {
        loop {
            match self.commands.try_recv() {
                Ok(Command::Fetch { ticket, request, reply }) => {
                    let fetch = self.session.fetch(request, now);
                    self.tickets.insert(ticket, fetch);
                    self.replies.insert(fetch, (ticket, reply));
                }
                Ok(Command::Cancel(ticket)) => {
                    if let Some(fetch) = self.tickets.remove(&ticket) {
                        self.replies.remove(&fetch);
                        self.session.cancel(fetch);
                    }
                }
                Ok(Command::Call(f)) => f(&mut self.session),
                Ok(Command::Stop) | Err(TryRecvError::Disconnected) => return false,
                Err(TryRecvError::Empty) => return true,
            }
        }
    }

    fn perform(&mut self, now: Time) {
        while let Some(action) = self.session.poll_action() {
            let mut core = Core {
                session: &mut self.session,
                now,
            };
            match action {
                Action::Resolve { id, host, port } => self.sockets.resolve(id, &host, port, &mut core),
                Action::Connect { conn, addr } => self.sockets.connect(conn, addr, &mut core),
                Action::Flush(conn) => self.sockets.flush(conn, &mut core),
                Action::Close(conn) => self.sockets.close(conn),
                Action::Load { load, key, id, part } => match &self.disk {
                    Some(disk) => disk.run(Job::Load { load, key, id, part }),
                    None => self.session.loaded(load, None, now),
                },
                Action::Store { key, id, article } => {
                    if let Some(disk) = &self.disk {
                        disk.run(Job::Store { key, id, article });
                    }
                }
                Action::Discard(keys) => {
                    if let Some(disk) = &self.disk {
                        disk.run(Job::Discard(keys));
                    }
                }
            }
        }
    }

    fn forward_events(&mut self) {
        while let Some(event) = self.session.poll_event() {
            match event {
                Event::Fetched { fetch, result } => {
                    if let Some((ticket, reply)) = self.replies.remove(&fetch) {
                        self.tickets.remove(&ticket);
                        reply.send(result);
                    }
                }
            }
        }
    }
}

impl net::Handler for Core<'_> {
    fn recv_bufs(&mut self, id: u64) -> Option<[&mut [u8]; 2]> {
        self.session.receive_buf(id).map(|buf| [buf, &mut []])
    }

    fn received(&mut self, id: u64, n: usize) {
        self.session.received(id, n, self.now);
    }

    fn send_buf(&mut self, id: u64) -> &[u8] {
        self.session.send_buf(id)
    }

    fn sent(&mut self, id: u64, n: usize) {
        self.session.sent(id, n);
    }

    fn connected(&mut self, id: u64) {
        self.session.connected(id, self.now);
    }

    fn closed(&mut self, id: u64) {
        self.session.closed(id, self.now);
    }

    fn incoming(&mut self, _: SocketAddr) -> Option<u64> {
        None
    }

    fn datagram(&mut self, _: SocketAddr, _: &[u8]) {}

    fn resolved(&mut self, id: u64, addrs: &[SocketAddr]) {
        self.session.resolved(id, addrs, self.now);
    }

    fn online(&mut self, _: bool) {}
}
