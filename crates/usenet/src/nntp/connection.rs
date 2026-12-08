use super::{Refusal, code, text};
use crate::article::{Article, Body, DecodeError, Expected, Keep};
use crate::memory::Buffer;
use rustls::client::UnbufferedClientConnection;
use rustls::unbuffered::{
    ConnectionState, EncodeError, EncryptError, InsufficientSizeError, UnbufferedStatus,
};
use std::collections::VecDeque;

/// Room for several TLS records per read.
const RECEIVE: usize = 64 << 10;
/// Decoded bytes past what a command keeps land here.
const SCRATCH: usize = 16 << 10;
/// A reply line longer than this means the stream is out of step.
const LINE_CAP: usize = 4096;

/// A command to send once the connection is ready; `tag` comes back with its reply.
pub enum Command {
    /// The article decoded into `out`, keeping what `keep` asks for.
    Body {
        tag: u64,
        id: String,
        out: Buffer,
        keep: Keep,
        expected: Expected,
    },
    Stat {
        tag: u64,
        id: String,
    },
    /// The server's clock, which it answers without looking an article up.
    Date {
        tag: u64,
    },
}

#[derive(Debug)]
pub enum Event {
    /// Signed in; commands can be sent.
    Ready,
    /// Turned away while connecting; the connection is finished.
    Refused(Refusal),
    Reply { tag: u64, reply: Reply },
    /// The connection can't be used any more: a reply out of step, a TLS failure, or the
    /// server closing it. Commands without a reply have none coming.
    Broken(String),
}

#[derive(Debug)]
pub enum Reply {
    Article(Result<Article, DecodeError>),
    /// 430, 423 or 451.
    Missing,
    /// STAT found the article, or DATE was answered.
    Present,
    /// Any other status, with its line.
    Status(u16, String),
}

/// One NNTP connection, with no socket of its own: bytes from the socket go into
/// `receive_buf` and `received`, bytes for it come from `send_buf` and `sent`.
pub struct Connection {
    tls: Option<Box<UnbufferedClientConnection>>,
    incoming: Box<[u8]>,
    received: usize,
    outgoing: Vec<u8>,
    sent: usize,
    reader: Reader,
}

impl Connection {
    pub fn new(tls: Option<UnbufferedClientConnection>, credentials: Option<(String, String)>) -> Connection {
        Connection {
            tls: tls.map(Box::new),
            incoming: vec![0; RECEIVE].into_boxed_slice(),
            received: 0,
            outgoing: Vec::new(),
            sent: 0,
            reader: Reader {
                stage: Stage::Greeting,
                credentials,
                line: Vec::with_capacity(128),
                pending: VecDeque::new(),
                body: None,
                commands: Vec::new(),
                events: VecDeque::new(),
                broken: false,
                scratch: vec![0; SCRATCH].into_boxed_slice(),
            },
        }
    }

    /// The socket connected: TLS says hello, or the server's greeting is awaited.
    pub fn connected(&mut self) {
        self.pump();
    }

    pub fn receive_buf(&mut self) -> &mut [u8] {
        &mut self.incoming[self.received..]
    }

    pub fn received(&mut self, n: usize) {
        self.received += n;
        self.pump();
    }

    pub fn send_buf(&self) -> &[u8] {
        &self.outgoing[self.sent..]
    }

    pub fn sent(&mut self, n: usize) {
        self.sent += n;
        if self.sent == self.outgoing.len() {
            self.outgoing.clear();
            self.sent = 0;
        }
    }

    /// Queues a command behind any in flight; replies come back in order.
    pub fn send(&mut self, command: Command) {
        let (tag, id, kind) = match command {
            Command::Body {
                tag,
                id,
                out,
                keep,
                expected,
            } => (tag, id, Kind::Body(out, keep, expected)),
            Command::Stat { tag, id } => (tag, id, Kind::Stat),
            Command::Date { tag } => (tag, String::new(), Kind::Date),
        };
        let line = match kind {
            Kind::Body(..) => format!("BODY <{id}>"),
            Kind::Stat => format!("STAT <{id}>"),
            Kind::Date => "DATE".to_string(),
        };
        self.reader.write(&line);
        self.reader.pending.push_back(Pending { tag, id, kind });
        self.pump();
    }

    pub fn poll_event(&mut self) -> Option<Event> {
        self.reader.events.pop_front()
    }

    pub fn is_ready(&self) -> bool {
        self.reader.stage == Stage::Ready && !self.reader.broken
    }

    pub fn wants_send(&self) -> bool {
        self.sent < self.outgoing.len()
    }

    /// Reads what has arrived and writes what is queued, through TLS when there is one.
    fn pump(&mut self) {
        if self.reader.broken {
            return;
        }
        let Some(tls) = &mut self.tls else {
            self.reader.feed(&self.incoming[..self.received]);
            self.received = 0;
            self.outgoing.append(&mut self.reader.commands);
            return;
        };
        if let Err(e) = drive(tls, &mut self.incoming, &mut self.received, &mut self.outgoing, &mut self.reader) {
            self.reader.fail(e);
        }
    }
}

/// Runs the TLS state machine until it waits for the peer.
fn drive(
    tls: &mut UnbufferedClientConnection,
    incoming: &mut [u8],
    received: &mut usize,
    outgoing: &mut Vec<u8>,
    reader: &mut Reader,
) -> Result<(), String> {
    // rustls takes one record a call, so the rest moves to the front once, at the end.
    let mut start = 0;
    let result = run(tls, incoming, &mut start, *received, outgoing, reader);
    if start > 0 {
        incoming.copy_within(start..*received, 0);
        *received -= start;
    }
    result
}

fn run(
    tls: &mut UnbufferedClientConnection,
    incoming: &mut [u8],
    start: &mut usize,
    received: usize,
    outgoing: &mut Vec<u8>,
    reader: &mut Reader,
) -> Result<(), String> {
    loop {
        let UnbufferedStatus { mut discard, state } = tls.process_tls_records(&mut incoming[*start..received]);
        let state = state.map_err(|e| format!("TLS: {e}"))?;
        let waiting = match state {
            ConnectionState::ReadTraffic(mut traffic) => {
                while let Some(record) = traffic.next_record() {
                    let record = record.map_err(|e| format!("TLS: {e}"))?;
                    discard += record.discard;
                    reader.feed(record.payload);
                }
                false
            }
            ConnectionState::EncodeTlsData(mut handshake) => {
                append(outgoing, |buf| match handshake.encode(buf) {
                    Ok(n) => Ok(n),
                    Err(EncodeError::InsufficientSize(InsufficientSizeError { required_size })) => {
                        Err(Some(required_size))
                    }
                    Err(_) => Err(None),
                })?;
                false
            }
            // Encoded handshake bytes are already queued in `outgoing`, in order.
            ConnectionState::TransmitTlsData(transmit) => {
                transmit.done();
                false
            }
            ConnectionState::WriteTraffic(mut traffic) => {
                if !reader.commands.is_empty() {
                    let commands = std::mem::take(&mut reader.commands);
                    append(outgoing, |buf| match traffic.encrypt(&commands, buf) {
                        Ok(n) => Ok(n),
                        Err(EncryptError::InsufficientSize(InsufficientSizeError { required_size })) => {
                            Err(Some(required_size))
                        }
                        Err(_) => Err(None),
                    })?;
                }
                true
            }
            ConnectionState::BlockedHandshake => true,
            ConnectionState::PeerClosed | ConnectionState::Closed => {
                reader.fail("closed by the server".into());
                true
            }
            _ => return Err("unexpected TLS state".into()),
        };
        *start += discard;
        if waiting || reader.broken {
            return Ok(());
        }
    }
}

/// Appends what `write` puts into a buffer, growing it to the size `write` asks for.
fn append(out: &mut Vec<u8>, mut write: impl FnMut(&mut [u8]) -> Result<usize, Option<usize>>) -> Result<(), String> {
    let at = out.len();
    let mut room = 4096;
    loop {
        out.resize(at + room, 0);
        match write(&mut out[at..]) {
            Ok(n) => {
                out.truncate(at + n);
                return Ok(());
            }
            Err(Some(need)) if need > room => room = need,
            Err(_) => {
                out.truncate(at);
                return Err("TLS: could not encrypt".into());
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Greeting,
    User,
    Pass,
    Ready,
}

struct Pending {
    tag: u64,
    id: String,
    kind: Kind,
}

enum Kind {
    Body(Buffer, Keep, Expected),
    Stat,
    Date,
}

/// The plaintext side: reply lines and article bodies in, commands out.
struct Reader {
    stage: Stage,
    credentials: Option<(String, String)>,
    line: Vec<u8>,
    pending: VecDeque<Pending>,
    body: Option<(u64, Body, Expected)>,
    commands: Vec<u8>,
    events: VecDeque<Event>,
    broken: bool,
    scratch: Box<[u8]>,
}

impl Reader {
    fn write(&mut self, line: &str) {
        self.commands.extend_from_slice(line.as_bytes());
        self.commands.extend_from_slice(b"\r\n");
    }

    fn fail(&mut self, why: String) {
        if !self.broken {
            self.broken = true;
            self.events.push_back(Event::Broken(why));
        }
    }

    fn feed(&mut self, mut data: &[u8]) {
        while !data.is_empty() && !self.broken {
            if let Some((_, body, _)) = &mut self.body {
                let (used, done) = body.feed(data, &mut self.scratch);
                data = &data[used..];
                if done {
                    let (tag, body, expected) = self.body.take().expect("reading a body");
                    let reply = Reply::Article(body.finish(expected));
                    self.events.push_back(Event::Reply { tag, reply });
                }
                continue;
            }
            let (taken, complete) = match memchr::memchr(b'\n', data) {
                Some(i) => (i + 1, true),
                None => (data.len(), false),
            };
            if self.line.len() + taken > LINE_CAP {
                self.fail("reply line too long".into());
                return;
            }
            self.line.extend_from_slice(&data[..taken]);
            data = &data[taken..];
            if complete {
                let line = std::mem::take(&mut self.line);
                self.on_line(&line);
                self.line = line;
                self.line.clear();
            }
        }
    }

    fn on_line(&mut self, line: &[u8]) {
        let Some(code) = code(line) else {
            self.fail(format!("reply out of step: {}", text(line)));
            return;
        };
        let refused = |signing_in| Event::Refused(Refusal::classify(code, &text(line), signing_in));
        match self.stage {
            Stage::Greeting => match (code, &self.credentials) {
                (200 | 201, Some((user, _))) => {
                    let command = format!("AUTHINFO USER {user}");
                    self.write(&command);
                    self.stage = Stage::User;
                }
                (200 | 201, None) => self.ready(),
                _ => self.refuse(refused(false)),
            },
            Stage::User => match code {
                281 => self.ready(),
                381 => {
                    let pass = self.credentials.as_ref().map_or("", |(_, p)| p.as_str());
                    let command = format!("AUTHINFO PASS {pass}");
                    self.write(&command);
                    self.stage = Stage::Pass;
                }
                _ => self.refuse(refused(true)),
            },
            Stage::Pass => match code {
                281 => self.ready(),
                _ => self.refuse(refused(true)),
            },
            Stage::Ready => self.on_reply(code, line),
        }
    }

    fn ready(&mut self) {
        self.stage = Stage::Ready;
        self.events.push_back(Event::Ready);
    }

    fn refuse(&mut self, event: Event) {
        self.broken = true;
        self.events.push_back(event);
    }

    fn on_reply(&mut self, code: u16, line: &[u8]) {
        let Some(pending) = self.pending.pop_front() else {
            self.fail(format!("reply with no command: {}", text(line)));
            return;
        };
        // With commands pipelined, a reply naming another article means the replies
        // are out of step, and every later one would be misread.
        if !self.pending.is_empty() && matches!(code, 222 | 223) && !names(line, &pending.id) {
            self.fail(format!("reply for another article: {}", text(line)));
            return;
        }
        let tag = pending.tag;
        let reply = match (pending.kind, code) {
            (Kind::Body(out, keep, expected), 222) => {
                self.body = Some((tag, Body::new(out, keep), expected));
                return;
            }
            (_, 430 | 423 | 451) => Reply::Missing,
            (Kind::Stat, 223) | (Kind::Date, 111) => Reply::Present,
            (_, code) => Reply::Status(code, text(line)),
        };
        self.events.push_back(Event::Reply { tag, reply });
    }
}

/// Whether a reply line names `id`, or names none.
fn names(line: &[u8], id: &str) -> bool {
    let Some(open) = memchr::memchr(b'<', line) else {
        return true;
    };
    let rest = &line[open + 1..];
    memchr::memchr(b'>', rest).is_none_or(|close| &rest[..close] == id.as_bytes())
}
