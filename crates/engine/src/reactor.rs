use crate::disk::{Disk, DiskJob};
use crate::dns;
use crate::net::{self, Net};
use crate::socks::{self, Route};
use crate::state::{self, Outcome, PEERS_KEPT, State};
use crate::workers::{Done, Job, Workers};
use aiostreams_torrent::{
    Action, ConnId, Counts, Event, Failure, InfoHash, LSD_GROUP, Phase, Read, ReaderId, Session,
    Source, StreamFile, StreamId, Time, Verdict,
};
use mio::net::{TcpListener, TcpStream, UdpSocket};
use mio::{Events, Interest, Poll, Token};
use std::collections::HashMap;
use std::io::{ErrorKind, IoSliceMut, Read as _, Write as _};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, SyncSender, TryRecvError};
use std::time::{Duration, Instant};

pub(crate) const WAKER: Token = Token(0);
pub(crate) const UDP: Token = Token(1);
pub(crate) const LISTEN: Token = Token(2);
const UDP6: Token = Token(3);
pub(crate) const LISTEN6: Token = Token(4);
pub(crate) const LSD: Token = Token(5);
const FIRST_CONN: usize = 6;
/// Reads from one socket before others get a turn.
const READS_PER_EVENT: usize = 64;
/// A stream socket hands over all it holds, so a short read drained it. Windows only
/// signals a socket again after a read that would block, so there it reads on.
const SHORT_READ_DRAINS: bool = !cfg!(windows);
const NET_CHECK: Duration = Duration::from_secs(2);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
const TOTALS_EVERY: Duration = Duration::from_secs(60);

type Call = Box<dyn FnOnce(&mut Session, Time) + Send>;

pub(crate) enum Command {
    Call(Call),
    Read {
        reader: ReaderId,
        offset: u64,
        max: usize,
        reply: SyncSender<Read>,
    },
    DropReader(ReaderId),
    Close(StreamId),
    /// Removes a torrent and deletes what it has on disk.
    Delete(InfoHash),
    File {
        stream: StreamId,
        reply: SyncSender<Option<StreamFile>>,
    },
    Scrape {
        sources: Vec<Source>,
        within: Duration,
        reply: SyncSender<ScrapeCounts>,
    },
    Stop,
}

pub(crate) type ScrapeCounts = Vec<(InfoHash, Option<Counts>)>;

struct Conn {
    id: ConnId,
    stream: TcpStream,
    connected: bool,
    /// The handshake with the proxy, while the proxy is connecting it.
    socks: Option<Box<socks::Handshake>>,
}

struct PendingRead {
    offset: u64,
    max: usize,
    reply: SyncSender<Read>,
}

/// The one thread that owns the session and every socket.
pub(crate) struct Reactor {
    pub poll: Poll,
    pub session: Session,
    pub clock: Instant,
    /// None while the bound network is gone.
    udp: Option<UdpSocket>,
    udp6: Option<UdpSocket>,
    /// The local network's announces.
    lsd: Option<UdpSocket>,
    net: Net,
    net_checked: Option<Instant>,
    proxy: Option<Route>,
    /// Name lookups sent through the proxy, by query id: the session's id, the port and when.
    lookups: HashMap<u16, (u64, u16, Instant)>,
    next_lookup: u16,
    pub commands: Receiver<Command>,
    pub done: Receiver<Done>,
    pub events: Sender<Event>,
    pub workers: Workers,
    disk: Option<Disk>,
    state: Option<Arc<State>>,
    /// IPv4 and IPv6.
    listeners: [Option<TcpListener>; 2],
    conns: HashMap<Token, Conn>,
    tokens: HashMap<ConnId, Token>,
    next_token: usize,
    reads: HashMap<ReaderId, PendingRead>,
    file_waits: HashMap<StreamId, Vec<SyncSender<Option<StreamFile>>>>,
    scrapes: HashMap<u64, SyncSender<ScrapeCounts>>,
    again: Vec<Token>,
    datagram: Vec<u8>,
    totals_at: Instant,
}

impl Reactor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        poll: Poll,
        session: Session,
        net: Net,
        proxy: Option<Route>,
        commands: Receiver<Command>,
        done: Receiver<Done>,
        events: Sender<Event>,
        workers: Workers,
        disk: Option<Disk>,
        state: Option<Arc<State>>,
        listeners: [Option<TcpListener>; 2],
        lsd: Option<UdpSocket>,
    ) -> Reactor {
        Reactor {
            poll,
            session,
            clock: Instant::now(),
            udp: None,
            udp6: None,
            lsd,
            net,
            net_checked: None,
            proxy,
            lookups: HashMap::new(),
            next_lookup: 0,
            commands,
            done,
            events,
            workers,
            disk,
            state,
            listeners,
            conns: HashMap::new(),
            tokens: HashMap::new(),
            next_token: FIRST_CONN,
            reads: HashMap::new(),
            file_waits: HashMap::new(),
            scrapes: HashMap::new(),
            again: Vec::new(),
            datagram: vec![0; 65536],
            totals_at: Instant::now(),
        }
    }

    fn now(&self) -> Time {
        Time::from_micros(self.clock.elapsed().as_micros() as u64)
    }

    pub fn run(mut self) {
        let mut events = Events::with_capacity(1024);
        loop {
            let now = self.now();
            let timeout = if self.again.is_empty() {
                self.session.deadline().since(now)
            } else {
                Duration::ZERO
            };
            if let Err(e) = self.poll.poll(&mut events, Some(timeout))
                && e.kind() != ErrorKind::Interrupted
            {
                log::error!("poll failed: {e}");
                return;
            }
            let now = self.now();
            self.check_network(now);
            self.expire_lookups(now);
            for event in events.iter() {
                match event.token() {
                    WAKER => {}
                    UDP => self.receive_datagrams(false, now),
                    UDP6 => self.receive_datagrams(true, now),
                    LISTEN => self.accept(0, now),
                    LISTEN6 => self.accept(1, now),
                    LSD => self.receive_local(now),
                    token => {
                        let readable =
                            event.is_readable() || event.is_read_closed() || event.is_error();
                        self.on_socket(token, readable, event.is_writable(), now);
                    }
                }
            }
            for token in std::mem::take(&mut self.again) {
                self.on_socket(token, true, false, now);
            }
            if !self.handle_commands(now) {
                return;
            }
            self.handle_done(now);
            if self.totals_at.elapsed() >= TOTALS_EVERY {
                self.keep_totals(false);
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
                Ok(Command::Call(f)) => {
                    f(&mut self.session, now);
                    self.answer_dead_reads();
                }
                Ok(Command::Read {
                    reader,
                    offset,
                    max,
                    reply,
                }) => self.read(reader, PendingRead { offset, max, reply }, now),
                Ok(Command::DropReader(reader)) => {
                    self.session.drop_reader(reader);
                    self.reads.remove(&reader);
                }
                Ok(Command::Close(stream)) => {
                    self.remember(stream, now);
                    for reader in self.session.close(stream) {
                        if let Some(read) = self.reads.remove(&reader) {
                            let _ = read.reply.send(Read::Failed(Failure::Closed));
                        }
                    }
                    if let Some(waits) = self.file_waits.remove(&stream) {
                        for reply in waits {
                            let _ = reply.send(None);
                        }
                    }
                }
                Ok(Command::Delete(torrent)) => {
                    let meta = self.session.metainfo(torrent);
                    if let Some(disk) = &self.disk {
                        disk.delete(torrent, meta.as_deref());
                    }
                    if let Some(state) = &self.state {
                        state.forget_totals(torrent);
                    }
                    self.session.remove(torrent, now);
                    self.answer_dead_reads();
                }
                Ok(Command::File { stream, reply }) => match self.session.file(stream) {
                    Some(StreamFile::Pending) => {
                        self.file_waits.entry(stream).or_default().push(reply)
                    }
                    other => {
                        let _ = reply.send(other);
                    }
                },
                Ok(Command::Scrape {
                    sources,
                    within,
                    reply,
                }) => {
                    let id = self.session.scrape(sources, within, now);
                    self.scrapes.insert(id, reply);
                }
                Ok(Command::Stop) | Err(TryRecvError::Disconnected) => {
                    if let Some(state) = self.state.clone() {
                        self.keep_dht_nodes(&state, true);
                    }
                    self.keep_totals(true);
                    return false;
                }
                Err(TryRecvError::Empty) => return true,
            }
        }
    }

    fn answer_dead_reads(&mut self) {
        let session = &self.session;
        self.reads.retain(|reader, read| {
            let alive = session.has_reader(*reader);
            if !alive {
                let _ = read.reply.send(Read::Failed(Failure::Closed));
            }
            alive
        });
    }

    fn read(&mut self, reader: ReaderId, pending: PendingRead, now: Time) {
        match self.session.read(reader, pending.offset, pending.max, now) {
            Read::Pending => {
                self.reads.insert(reader, pending);
            }
            done => {
                let _ = pending.reply.send(done);
            }
        }
    }

    fn handle_done(&mut self, now: Time) {
        while let Ok(done) = self.done.try_recv() {
            match done {
                Done::Resolved { id, addrs } => self.session.resolved(id, &addrs, now),
                Done::Fetched { id, result } => self.session.fetched(id, result, now),
                Done::Hashed { id, digest } => self.session.hashed(id, digest, now),
                Done::Restored {
                    torrent,
                    pieces,
                    trusted,
                } => self.session.restore_cache(torrent, &pieces, trusted, now),
                Done::Written { torrent, piece, ok } => self.session.written(torrent, piece, ok),
                Done::Loaded { id, result } => self.session.loaded(id, result, now),
            }
        }
    }

    fn perform(&mut self, now: Time) {
        while let Some(action) = self.session.poll_action() {
            match action {
                Action::Connect { conn, .. } if self.udp.is_none() => {
                    self.session.closed(conn, now)
                }
                Action::Connect { conn, addr } => self.connect(conn, addr, now),
                Action::Flush(conn) => {
                    if let Some(&token) = self.tokens.get(&conn) {
                        self.flush(token, now);
                    }
                }
                Action::Close(conn) => self.drop_conn(conn, false, now),
                Action::Send { to, data } if to == LSD_GROUP => self.send_local(to, &data),
                Action::Send { to, data } => {
                    let socket = if to.is_ipv6() { &self.udp6 } else { &self.udp };
                    let Some(udp) = socket else { continue };
                    let sent = match &self.proxy {
                        None => udp.send_to(&data, to),
                        Some(Route {
                            relay: Some((_, relay)),
                            ..
                        }) => udp.send_to(&socks::wrap(to, &data), *relay),
                        Some(_) => continue,
                    };
                    if let Err(e) = sent {
                        log::trace!("datagram to {to} not sent: {e}");
                    }
                }
                Action::Resolve { id, host, port } if self.proxy.is_some() => {
                    self.resolve_proxied(id, &host, port, now)
                }
                Action::Resolve { id, host, port } => {
                    self.workers.run(Job::Resolve { id, host, port })
                }
                Action::Get { id, url, range } => self.workers.run(Job::Get { id, url, range }),
                Action::Hash { id, data, tree } => self.workers.run(Job::Hash { id, data, tree }),
                Action::OpenCache { torrent, keep } => {
                    let meta = keep.then(|| self.session.metainfo(torrent)).flatten();
                    if let Some(disk) = &self.disk {
                        disk.open(torrent, meta.as_deref());
                    }
                }
                Action::Write {
                    torrent,
                    piece,
                    data,
                } => self.cache(DiskJob::Write {
                    torrent,
                    piece,
                    data,
                }),
                Action::Load { id, torrent, piece } => {
                    self.cache(DiskJob::Load { id, torrent, piece })
                }
                Action::Discard { torrent, pieces } => {
                    self.cache(DiskJob::Discard { torrent, pieces })
                }
                Action::CloseCache { torrent } => self.cache(DiskJob::Close(torrent)),
                Action::Wake(reader) => {
                    if let Some(pending) = self.reads.remove(&reader) {
                        self.read(reader, pending, now);
                    }
                }
            }
        }
    }

    /// The session only asks for the disk cache when the engine has one.
    fn cache(&self, job: DiskJob) {
        if let Some(disk) = &self.disk {
            disk.run(job);
        }
    }

    fn forward_events(&mut self) {
        while let Some(event) = self.session.poll_event() {
            if let Event::StreamReady { stream, .. } | Event::StreamFailed { stream, .. } = &event
                && let Some(waits) = self.file_waits.remove(stream)
            {
                let file = self.session.file(*stream);
                for reply in waits {
                    let _ = reply.send(file.clone());
                }
            }
            self.keep(&event);
            if let Event::Scraped { id, counts } = &event
                && let Some(reply) = self.scrapes.remove(id)
            {
                let _ = reply.send(counts.clone());
                continue;
            }
            let _ = self.events.send(event);
        }
    }

    /// Notes how a closing stream went and which peers served its torrent well.
    fn remember(&mut self, stream: StreamId, now: Time) {
        let Some(state) = self.state.clone() else {
            return;
        };
        let (Some(hash), Some(status)) = (
            self.session.torrent_of(stream),
            self.session.status(stream, now),
        ) else {
            return;
        };
        let rate = status.down_rate as u64;
        let outcome = match (status.started, status.phase, status.verdict) {
            (true, Some(Phase::Struggling), _) => Some(Outcome::Struggled { rate }),
            (true, _, _) => Some(Outcome::Played { rate }),
            (false, _, Some(Verdict::NoPeers)) => Some(Outcome::NoPeers),
            (false, _, Some(Verdict::NoMetadata)) => Some(Outcome::NoMetadata),
            (false, _, Some(Verdict::Unavailable)) => Some(Outcome::Unavailable),
            (false, _, None) => None,
        };
        if let Some(outcome) = outcome {
            let (path, bytes) = state.record(hash, outcome);
            self.workers.run(Job::Write { path, bytes });
        }
        self.keep_dht_nodes(&state, false);
        let peers = self.session.good_peers(hash, PEERS_KEPT);
        if !peers.is_empty() {
            let text: String = peers.iter().map(|p| format!("{p}\n")).collect();
            let path = state.peers_path(hash);
            self.workers.run(Job::Write {
                path,
                bytes: text.into_bytes(),
            });
        }
    }

    /// Saves the DHT nodes that answered; `now` writes them on this thread, as on the way out.
    fn keep_dht_nodes(&self, state: &State, now: bool) {
        let nodes = self.session.dht_nodes();
        if nodes.is_empty() {
            return;
        }
        let (path, bytes) = state.dht_file(&nodes);
        if now {
            let _ = state::write_file(&path, &bytes);
        } else {
            self.workers.run(Job::Write { path, bytes });
        }
    }

    /// Saves kept torrents' totals; `now` writes them on this thread, as on the way out.
    fn keep_totals(&mut self, now: bool) {
        self.totals_at = Instant::now();
        let Some(state) = self.state.clone() else {
            return;
        };
        let kept: Vec<InfoHash> = self.session.kept().collect();
        for hash in kept {
            let Some(totals) = self.session.totals(hash) else {
                continue;
            };
            let (path, bytes) = state.totals_file(hash, totals);
            if now {
                let _ = state::write_file(&path, &bytes);
            } else {
                self.workers.run(Job::Write { path, bytes });
            }
        }
    }

    /// Saves what an event says that is worth having next run.
    fn keep(&mut self, event: &Event) {
        let Some(state) = self.state.clone() else {
            return;
        };
        match event {
            Event::Metadata { torrent, .. } | Event::PieceLayers { torrent } => {
                let path = state.metainfo_path(*torrent);
                let fuller = matches!(event, Event::PieceLayers { .. });
                if let Some(meta) = self.session.metainfo(*torrent)
                    && (fuller || !path.exists())
                {
                    let bytes = meta.to_torrent();
                    self.workers.run(Job::Write { path, bytes });
                }
            }
            Event::Corrupt { stream } => {
                if let Some(hash) = self.session.torrent_of(*stream) {
                    let (path, bytes) = state.record(hash, Outcome::BadData);
                    self.workers.run(Job::Write { path, bytes });
                }
            }
            _ => {}
        }
    }

    /// Drops every connection when the bound network goes, and reopens UDP when it returns.
    fn check_network(&mut self, now: Time) {
        let due = self.net_checked.is_none_or(|at| at.elapsed() >= NET_CHECK);
        if !due || (self.net.bind().is_none() && self.udp.is_some()) {
            return;
        }
        self.net_checked = Some(Instant::now());
        match (self.net.available(), self.udp.is_some()) {
            (true, false) => match self.udp_socket() {
                Ok(mut udp) => {
                    if let Err(e) = self
                        .poll
                        .registry()
                        .register(&mut udp, UDP, Interest::READABLE)
                    {
                        log::warn!("could not watch the UDP socket: {e}");
                        return;
                    }
                    if self.net.bind().is_some() {
                        log::info!("{:?} is up", self.net.bind().unwrap());
                    }
                    self.udp = Some(udp);
                    self.open_udp6();
                    self.session.set_online(true, now);
                }
                Err(e) => log::warn!("could not open the UDP socket: {e}"),
            },
            (false, true) => {
                log::warn!(
                    "{:?} is gone; holding all traffic",
                    self.net.bind().unwrap()
                );
                self.session.set_online(false, now);
                if let Some(mut udp) = self.udp.take() {
                    let _ = self.poll.registry().deregister(&mut udp);
                }
                for (_, mut conn) in self.conns.drain() {
                    let _ = self.poll.registry().deregister(&mut conn.stream);
                    self.tokens.remove(&conn.id);
                    self.session.closed(conn.id, now);
                }
            }
            _ => {}
        }
    }

    /// Out of each of the host's networks, since a group has no route of its own.
    fn send_local(&self, group: SocketAddr, data: &[u8]) {
        let Some(lsd) = self.lsd.as_ref() else {
            return;
        };
        let socket = socket2::SockRef::from(lsd);
        for ip in net::local_v4() {
            if socket.set_multicast_if_v4(&ip).is_ok() {
                let _ = lsd.send_to(data, group);
            }
        }
    }

    fn receive_local(&mut self, now: Time) {
        let Some(lsd) = self.lsd.as_ref() else {
            return;
        };
        loop {
            match lsd.recv_from(&mut self.datagram) {
                Ok((n, from)) => self.session.datagram(from, &self.datagram[..n], now),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return,
            }
        }
    }

    /// On the listen port when there is one and it's free, else anywhere.
    fn udp_socket(&self) -> std::io::Result<UdpSocket> {
        let port = self.session.config().listen.unwrap_or(0);
        self.net.udp(port).or_else(|e| {
            log::debug!("UDP port {port} taken ({e}); using another");
            self.net.udp(0)
        })
    }

    fn open_udp6(&mut self) {
        if !self.session.config().ipv6 || self.udp6.is_some() {
            return;
        }
        let port = self.session.config().listen.unwrap_or(0);
        let opened = self
            .net
            .udp6(port)
            .or_else(|_| self.net.udp6(0))
            .and_then(|mut udp| {
                let registry = self.poll.registry();
                registry.register(&mut udp, UDP6, Interest::READABLE)?;
                Ok(udp)
            });
        match opened {
            Ok(udp) => self.udp6 = Some(udp),
            Err(e) => log::debug!("no IPv6 UDP socket: {e}"),
        }
    }

    /// Takes every connection waiting on a listen socket.
    fn accept(&mut self, which: usize, now: Time) {
        let Some(listener) = self.listeners[which].as_ref() else {
            return;
        };
        loop {
            let (mut stream, addr) = match listener.accept() {
                Ok(accepted) => accepted,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) => {
                    log::debug!("accept failed: {e}");
                    return;
                }
            };
            if !self.session.admits(addr) {
                continue;
            }
            let conn = self.session.accepted(addr, now);
            let token = Token(self.next_token);
            self.next_token += 1;
            if self
                .poll
                .registry()
                .register(&mut stream, token, Interest::READABLE | Interest::WRITABLE)
                .is_err()
            {
                self.session.closed(conn, now);
                continue;
            }
            let _ = stream.set_nodelay(true);
            self.conns.insert(
                token,
                Conn {
                    id: conn,
                    stream,
                    connected: true,
                    socks: None,
                },
            );
            self.tokens.insert(conn, token);
        }
    }

    fn connect(&mut self, conn: ConnId, addr: SocketAddr, now: Time) {
        let (to, socks) = match &self.proxy {
            Some(route) => {
                let h = socks::Handshake::connect(addr, route.auth.clone());
                (route.addr, Some(Box::new(h)))
            }
            None => (addr, None),
        };
        let mut stream = match self.net.connect(to) {
            Ok(stream) => stream,
            Err(_) => return self.session.closed(conn, now),
        };
        let token = Token(self.next_token);
        self.next_token += 1;
        if self
            .poll
            .registry()
            .register(&mut stream, token, Interest::READABLE | Interest::WRITABLE)
            .is_err()
        {
            return self.session.closed(conn, now);
        }
        let _ = stream.set_nodelay(true);
        self.conns.insert(
            token,
            Conn {
                id: conn,
                stream,
                connected: false,
                socks,
            },
        );
        self.tokens.insert(conn, token);
    }

    fn drop_conn(&mut self, conn: ConnId, tell_session: bool, now: Time) {
        if let Some(token) = self.tokens.remove(&conn)
            && let Some(mut c) = self.conns.remove(&token)
        {
            let _ = self.poll.registry().deregister(&mut c.stream);
        }
        if tell_session {
            self.session.closed(conn, now);
        }
    }

    fn on_socket(&mut self, token: Token, readable: bool, writable: bool, now: Time) {
        let Some(c) = self.conns.get_mut(&token) else {
            return;
        };
        if !c.connected {
            let id = c.id;
            if !matches!(c.stream.take_error(), Ok(None)) {
                return self.drop_conn(id, true, now);
            }
            match c.stream.peer_addr() {
                Ok(_) => {
                    c.connected = true;
                    match c.socks.as_mut() {
                        Some(h) => {
                            let greeting = h.take_output();
                            if c.stream.write_all(&greeting).is_err() {
                                return self.drop_conn(id, true, now);
                            }
                        }
                        None => self.session.connected(id, now),
                    }
                }
                Err(e) if e.kind() == ErrorKind::NotConnected => return,
                Err(_) => return self.drop_conn(id, true, now),
            }
        }
        if self.conns.get(&token).is_some_and(|c| c.socks.is_some()) {
            if readable {
                self.negotiate(token, now);
            }
            return;
        }
        if readable {
            self.receive(token, now);
        }
        if writable {
            self.flush(token, now);
        }
    }

    /// Looks a name up through the proxy's relay; with no relay there is no UDP to
    /// look it up for.
    fn resolve_proxied(&mut self, id: u64, host: &str, port: u16, now: Time) {
        if let Ok(ip) = host.parse::<std::net::IpAddr>() {
            return self.session.resolved(id, &[SocketAddr::new(ip, port)], now);
        }
        let relay = self
            .proxy
            .as_ref()
            .and_then(|r| r.relay.as_ref())
            .map(|(_, a)| *a);
        let query_id = self.next_lookup;
        self.next_lookup = self.next_lookup.wrapping_add(1);
        let (Some(relay), Some(udp), Some(query)) = (relay, &self.udp, dns::query(query_id, host))
        else {
            return self.session.resolved(id, &[], now);
        };
        if udp
            .send_to(&socks::wrap(dns::RESOLVER, &query), relay)
            .is_err()
        {
            return self.session.resolved(id, &[], now);
        }
        self.lookups.insert(query_id, (id, port, Instant::now()));
    }

    /// Gives up on lookups the resolver didn't answer.
    fn expire_lookups(&mut self, now: Time) {
        if self.lookups.is_empty() {
            return;
        }
        let late: Vec<u16> = self
            .lookups
            .iter()
            .filter(|(_, (_, _, at))| at.elapsed() > LOOKUP_TIMEOUT)
            .map(|(q, _)| *q)
            .collect();
        for q in late {
            if let Some((id, _, _)) = self.lookups.remove(&q) {
                self.session.resolved(id, &[], now);
            }
        }
    }

    /// Moves a connection's handshake with the proxy along; the session hears of the
    /// connection once the proxy has made it.
    fn negotiate(&mut self, token: Token, now: Time) {
        loop {
            let Some(c) = self.conns.get_mut(&token) else {
                return;
            };
            let id = c.id;
            let mut buf = [0u8; 512];
            let n = match c.stream.read(&mut buf) {
                Ok(0) => return self.drop_conn(id, true, now),
                Ok(n) => n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(_) => return self.drop_conn(id, true, now),
            };
            let Some(h) = c.socks.as_mut() else {
                return;
            };
            match h.received(&buf[..n]) {
                Ok(None) => {
                    let out = h.take_output();
                    if !out.is_empty() && c.stream.write_all(&out).is_err() {
                        return self.drop_conn(id, true, now);
                    }
                }
                Ok(Some(_)) => {
                    c.socks = None;
                    self.session.connected(id, now);
                    return self.again.push(token);
                }
                Err(e) => {
                    log::debug!("the proxy did not connect {id:?}: {e}");
                    return self.drop_conn(id, true, now);
                }
            }
        }
    }

    fn receive(&mut self, token: Token, now: Time) {
        for _ in 0..READS_PER_EVENT {
            let Some(c) = self.conns.get_mut(&token) else {
                return;
            };
            let id = c.id;
            let Some([first, then]) = self
                .session
                .recv_bufs(id)
                .filter(|[first, _]| !first.is_empty())
            else {
                return self.drop_conn(id, true, now);
            };
            let room = first.len() + then.len();
            match c
                .stream
                .read_vectored(&mut [IoSliceMut::new(first), IoSliceMut::new(then)])
            {
                Ok(0) => return self.drop_conn(id, true, now),
                Ok(n) if SHORT_READ_DRAINS && n < room => return self.session.received(id, n, now),
                Ok(n) => self.session.received(id, n, now),
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return self.drop_conn(id, true, now),
            }
        }
        self.again.push(token);
    }

    fn flush(&mut self, token: Token, now: Time) {
        loop {
            let Some(c) = self.conns.get_mut(&token) else {
                return;
            };
            if !c.connected {
                return;
            }
            let id = c.id;
            let buf = self.session.send_buf(id);
            if buf.is_empty() {
                return;
            }
            match c.stream.write(buf) {
                Ok(0) => return self.drop_conn(id, true, now),
                Ok(n) => self.session.sent(id, n, now),
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return self.drop_conn(id, true, now),
            }
        }
    }

    fn receive_datagrams(&mut self, six: bool, now: Time) {
        let socket = if six { &self.udp6 } else { &self.udp };
        let Some(udp) = socket.as_ref() else {
            return;
        };
        let relay = self
            .proxy
            .as_ref()
            .filter(|_| !six)
            .map(|route| route.relay.as_ref().map(|(_, relay)| *relay));
        loop {
            match udp.recv_from(&mut self.datagram) {
                Ok((n, from)) => match relay {
                    None => self.session.datagram(from, &self.datagram[..n], now),
                    Some(Some(relay)) if from == relay => {
                        let Some((from, data)) = socks::unwrap(&self.datagram[..n]) else {
                            continue;
                        };
                        if from == dns::RESOLVER
                            && let Some((query, addrs)) = dns::answer(data)
                            && let Some((id, port, _)) = self.lookups.remove(&query)
                        {
                            let addrs: Vec<SocketAddr> = addrs
                                .into_iter()
                                .map(|ip| SocketAddr::from((ip, port)))
                                .collect();
                            self.session.resolved(id, &addrs, now);
                        } else {
                            self.session.datagram(from, data, now);
                        }
                    }
                    Some(_) => {}
                },
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if e.kind() == ErrorKind::ConnectionReset => {}
                Err(e) => {
                    log::warn!("UDP receive failed: {e}");
                    return;
                }
            }
        }
    }
}
