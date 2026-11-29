use crate::state;
use mio::Waker;
use std::io::Read as _;
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread;
use torrent::{Chunk, Digest, InfoHash};
use ureq::config::AutoHeaderValue;

const MAX_BODY: u64 = 4 << 20;
/// Web seed fetches at once, across torrents.
const WEB_FETCHES: usize = 6;

pub(crate) enum Job {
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
/// of their own, so neither queues behind a slow tracker.
pub(crate) struct Workers {
    hash: Sender<Job>,
    web: Sender<Job>,
    io: Sender<Job>,
}

impl Workers {
    pub fn start(
        hashers: usize,
        io: usize,
        agent: ureq::Agent,
        done: Sender<Done>,
        waker: Arc<Waker>,
    ) -> Workers {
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
    let mut request = agent.get(url).config().accept(AutoHeaderValue::None).build();
    request = match range {
        Some((first, last)) => request.header("Range", format!("bytes={first}-{last}")),
        // A tracker's, whose connection isn't used again.
        None => request.header("Connection", "close"),
    };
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
