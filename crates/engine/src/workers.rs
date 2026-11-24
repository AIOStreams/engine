use crate::net::Net;
use crate::socks::Proxy;
use crate::state;
use aiostreams_torrent::{Chunk, Digest, InfoHash};
use mio::Waker;
use std::io::{self, Read as _, Write as _};
use std::net::TcpStream;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use ureq::unversioned::resolver::DefaultResolver;
use ureq::unversioned::transport::{
    Buffers, ConnectionDetails, Connector, Either, LazyBuffers, NextTimeout, RustlsConnector,
    Transport,
};

const HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_BODY: u64 = 4 << 20;
/// Web seed fetches at once, across torrents.
const WEB_FETCHES: usize = 6;

pub(crate) enum Job {
    Resolve {
        id: u64,
        host: String,
        port: u16,
    },
    Get {
        id: u64,
        url: String,
        range: Option<(u64, u64)>,
    },
    Hash {
        id: u64,
        data: Chunk,
        tree: Option<u32>,
    },
    Write {
        path: PathBuf,
        bytes: Vec<u8>,
    },
}

pub(crate) enum Done {
    Resolved {
        id: u64,
        addrs: Vec<SocketAddr>,
    },
    Fetched {
        id: u64,
        result: Result<Vec<u8>, String>,
    },
    Hashed {
        id: u64,
        digest: Digest,
    },
    Restored {
        torrent: InfoHash,
        pieces: Vec<u32>,
        trusted: bool,
    },
    Written {
        torrent: InfoHash,
        piece: u32,
        ok: bool,
    },
    Loaded {
        id: u64,
        result: Result<Vec<u8>, String>,
    },
}

/// Threads for the work the reactor must not wait on. Hashing and web seeds have pools
/// of their own, so neither queues behind a slow name lookup or tracker.
pub(crate) struct Workers {
    hash: Sender<Job>,
    web: Sender<Job>,
    io: Sender<Job>,
}

impl Workers {
    pub fn start(
        hashers: usize,
        io: usize,
        user_agent: String,
        net: &Net,
        proxy: Option<&Proxy>,
        done: Sender<Done>,
        waker: Arc<Waker>,
    ) -> Workers {
        let proxy = proxy.and_then(|p| ureq::Proxy::new(&p.url()).ok());
        let routed = proxy.is_some();
        let config = ureq::Agent::config_builder()
            .timeout_global(Some(HTTP_TIMEOUT))
            .user_agent(user_agent)
            .proxy(proxy)
            .build();
        let agent = match net.bind() {
            _ if routed => config.into(),
            None => config.into(),
            Some(_) => {
                let connector = ().chain(BoundTcp(net.clone())).chain(RustlsConnector::default());
                ureq::Agent::with_parts(config, connector, DefaultResolver::default())
            }
        };
        Workers {
            hash: pool("hash", hashers, done.clone(), waker.clone(), agent.clone()),
            web: pool(
                "web",
                WEB_FETCHES,
                done.clone(),
                waker.clone(),
                agent.clone(),
            ),
            io: pool("io", io, done, waker, agent),
        }
    }

    pub fn run(&self, job: Job) {
        let queue = match job {
            Job::Hash { .. } => &self.hash,
            Job::Get { range: Some(_), .. } => &self.web,
            _ => &self.io,
        };
        let _ = queue.send(job);
    }
}

fn pool(
    name: &str,
    threads: usize,
    done: Sender<Done>,
    waker: Arc<Waker>,
    agent: ureq::Agent,
) -> Sender<Job> {
    let (tx, rx) = channel::<Job>();
    let rx = Arc::new(Mutex::new(rx));
    for i in 0..threads.max(1) {
        let (rx, done, waker, agent) = (rx.clone(), done.clone(), waker.clone(), agent.clone());
        thread::Builder::new()
            .name(format!("torrent-{name}-{i}"))
            .spawn(move || work(&rx, &done, &waker, &agent))
            .expect("spawn a worker thread");
    }
    tx
}

fn work(jobs: &Mutex<Receiver<Job>>, done: &Sender<Done>, waker: &Waker, agent: &ureq::Agent) {
    loop {
        let job = match jobs.lock().map(|rx| rx.recv()) {
            Ok(Ok(job)) => job,
            _ => return,
        };
        let result = match job {
            Job::Hash { id, data, tree } => Done::Hashed {
                id,
                digest: Digest::of(&data, tree),
            },
            Job::Resolve { id, host, port } => {
                let addrs = (host.as_str(), port)
                    .to_socket_addrs()
                    .map(Iterator::collect)
                    .unwrap_or_default();
                Done::Resolved { id, addrs }
            }
            Job::Get { id, url, range } => Done::Fetched {
                id,
                result: get(agent, &url, range),
            },
            Job::Write { path, bytes } => {
                if let Err(e) = state::write_file(&path, &bytes) {
                    log::debug!("could not write {}: {e}", path.display());
                }
                continue;
            }
        };
        if done.send(result).is_err() {
            return;
        }
        let _ = waker.wake();
    }
}

/// A server that ignores `range` fails, unless the range was its whole file.
fn get(agent: &ureq::Agent, url: &str, range: Option<(u64, u64)>) -> Result<Vec<u8>, String> {
    let mut request = agent.get(url);
    if let Some((first, last)) = range {
        request = request.header("Range", format!("bytes={first}-{last}"));
    }
    let mut response = request.call().map_err(|e| e.to_string())?;
    let status = response.status().as_u16();
    let wanted = range.map(|(first, last)| last + 1 - first);
    let whole = status == 200 && range.is_some_and(|(first, _)| first == 0);
    if wanted.is_some() && status != 206 && !whole {
        return Err(format!("answered {status} to a range"));
    }
    let mut body = Vec::new();
    response
        .body_mut()
        .as_reader()
        .take(wanted.map_or(MAX_BODY, |n| n + 1))
        .read_to_end(&mut body)
        .map_err(|e| e.to_string())?;
    if let Some(n) = wanted
        && body.len() as u64 != n
    {
        return Err(format!("sent {} bytes for a range of {n}", body.len()));
    }
    Ok(body)
}

/// Connects HTTP trackers through sockets bound like the engine's others.
#[derive(Debug)]
struct BoundTcp(Net);

impl<In: Transport> Connector<In> for BoundTcp {
    type Out = Either<In, BoundStream>;

    fn connect(
        &self,
        details: &ConnectionDetails,
        chained: Option<In>,
    ) -> Result<Option<Self::Out>, ureq::Error> {
        if let Some(chained) = chained {
            return Ok(Some(Either::A(chained)));
        }
        let timeout = details.timeout.not_zero().map_or(HTTP_TIMEOUT, |t| *t);
        let mut last = io::Error::new(io::ErrorKind::NotFound, "no address to connect to");
        for addr in details.addrs.iter() {
            match self.0.connect_blocking(*addr, timeout) {
                Ok(stream) => {
                    let c = details.config;
                    let buffers = LazyBuffers::new(c.input_buffer_size(), c.output_buffer_size());
                    return Ok(Some(Either::B(BoundStream { stream, buffers })));
                }
                Err(e) => last = e,
            }
        }
        Err(ureq::Error::Io(last))
    }
}

#[derive(Debug)]
struct BoundStream {
    stream: TcpStream,
    buffers: LazyBuffers,
}

impl Transport for BoundStream {
    fn buffers(&mut self) -> &mut dyn Buffers {
        &mut self.buffers
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), ureq::Error> {
        let timeout = timeout.for_write();
        self.stream
            .set_write_timeout(timeout.not_zero().map(|t| *t))?;
        let output = &self.buffers.output()[..amount];
        self.stream
            .write_all(output)
            .map_err(|e| timed_out(e, timeout))
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, ureq::Error> {
        let timeout = timeout.for_read();
        self.stream
            .set_read_timeout(timeout.not_zero().map(|t| *t))?;
        let n = self
            .stream
            .read(self.buffers.input_append_buf())
            .map_err(|e| timed_out(e, timeout))?;
        self.buffers.input_appended(n);
        Ok(n > 0)
    }

    fn is_open(&mut self) -> bool {
        false
    }
}

fn timed_out(e: io::Error, timeout: NextTimeout) -> ureq::Error {
    match e.kind() {
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => ureq::Error::Timeout(timeout.reason),
        _ => ureq::Error::Io(e),
    }
}
