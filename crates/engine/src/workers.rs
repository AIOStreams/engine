use crate::state;
use aiostreams_torrent::Chunk;
use mio::Waker;
use sha1::{Digest, Sha1};
use std::io::Read as _;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

const HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_BODY: u64 = 4 << 20;

pub(crate) enum Job {
    Resolve { id: u64, host: String, port: u16 },
    Get { id: u64, url: String },
    Hash { id: u64, data: Chunk },
    Write { path: PathBuf, bytes: Vec<u8> },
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
        digest: [u8; 20],
    },
}

/// Threads for the work the reactor must not wait on: hashing on its own pool,
/// so it never queues behind a slow name lookup or tracker.
pub(crate) struct Workers {
    hash: Sender<Job>,
    io: Sender<Job>,
}

impl Workers {
    pub fn start(
        hashers: usize,
        io: usize,
        user_agent: String,
        done: Sender<Done>,
        waker: Arc<Waker>,
    ) -> Workers {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(HTTP_TIMEOUT))
            .user_agent(user_agent)
            .build()
            .into();
        Workers {
            hash: pool("hash", hashers, done.clone(), waker.clone(), agent.clone()),
            io: pool("io", io, done, waker, agent),
        }
    }

    pub fn run(&self, job: Job) {
        let queue = match job {
            Job::Hash { .. } => &self.hash,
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
            Job::Hash { id, data } => Done::Hashed {
                id,
                digest: Sha1::digest(&*data).into(),
            },
            Job::Resolve { id, host, port } => {
                let addrs = (host.as_str(), port)
                    .to_socket_addrs()
                    .map(Iterator::collect)
                    .unwrap_or_default();
                Done::Resolved { id, addrs }
            }
            Job::Get { id, url } => Done::Fetched {
                id,
                result: get(agent, &url),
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

fn get(agent: &ureq::Agent, url: &str) -> Result<Vec<u8>, String> {
    let mut response = agent.get(url).call().map_err(|e| e.to_string())?;
    let mut body = Vec::new();
    response
        .body_mut()
        .as_reader()
        .take(MAX_BODY)
        .read_to_end(&mut body)
        .map_err(|e| e.to_string())?;
    Ok(body)
}
