//! The fetch path end to end against scripted servers: TLS, sign-in, pipelining, failover
//! and the faults providers show.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use usenet_engine::usenet::article::Keep;
use usenet_engine::usenet::fetch::{self, FetchError, Priority, ProviderConfig, Request};
use usenet_engine::usenet::nzb::Nzb;
use usenet_engine::{Engine, Error, Options};

const WAIT: Duration = Duration::from_secs(60);

/// A folder of its own for one test, removed afterwards.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Scratch {
        let dir = std::env::temp_dir().join(format!("usenet-engine-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Scratch(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Posts `size` random bytes in 64 KiB articles; returns the NZB and the bytes.
fn post(dir: &Path, size: usize) -> (Nzb, Vec<u8>) {
    let mut x = 0x2545_f491_4f6c_dd1du64;
    let data: Vec<u8> = (0..size)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect();
    let file = dir.join("film.mkv");
    std::fs::write(&file, &data).unwrap();
    let nzb = dir.join("film.nzb");
    let store = dir.join("store");
    let args = [
        file.to_str().unwrap(),
        "--store",
        store.to_str().unwrap(),
        "--nzb",
        nzb.to_str().unwrap(),
        "--part",
        "64K",
    ];
    nntp_server::post::run(&nntp_server::Args::parse(&args).unwrap()).unwrap();
    (Nzb::parse(&std::fs::read(nzb).unwrap()).unwrap(), data)
}

fn serve(dir: &Path, flags: &[&str]) -> SocketAddr {
    let store = dir.join("store");
    let mut args = vec!["--store", store.to_str().unwrap(), "--listen", "127.0.0.1:0", "--quiet"];
    args.extend_from_slice(flags);
    nntp_server::serve::start(&nntp_server::Args::parse(&args).unwrap()).unwrap()
}

fn provider(id: &str, addr: SocketAddr, connections: usize) -> ProviderConfig {
    ProviderConfig {
        id: id.into(),
        host: addr.ip().to_string(),
        port: addr.port(),
        tls: false,
        tls_skip_verify: false,
        user: None,
        pass: None,
        connections,
        priority: 0,
        backup: false,
        pipeline: 1,
    }
}

/// Every article of the NZB's only file, in order, eight in flight.
fn read_all(engine: &Engine, nzb: &Nzb) -> Result<Vec<u8>, Error> {
    let segments: Vec<_> = nzb.segments_of(&nzb.files[0]).collect();
    let request = |i: usize| Request {
        id: segments[i].id.to_string(),
        part: segments[i].number,
        bytes: segments[i].bytes,
        priority: Priority::High,
        release: Some(nzb.hash),
        keep: Keep::All,
        cache: true,
    };
    let mut out = Vec::new();
    let mut pending: std::collections::VecDeque<_> = (0..segments.len().min(8)).map(|i| engine.fetch(request(i))).collect();
    let mut next = pending.len();
    while let Some(mut fetching) = pending.pop_front() {
        out.extend_from_slice(&fetching.wait(WAIT)?.data);
        if next < segments.len() {
            pending.push_back(engine.fetch(request(next)));
            next += 1;
        }
    }
    Ok(out)
}

fn options(fetch: fetch::Options) -> Options {
    Options {
        fetch,
        memory: 64 << 20,
        ..Options::default()
    }
}

#[test]
fn reads_byte_identical_through_faults_and_failover() {
    let scratch = Scratch::new("faults");
    let (nzb, data) = post(&scratch.0, 8 << 20);
    let primary = serve(&scratch.0, &["--tls", "--missing", "0.1", "--corrupt", "0.1", "--drop", "0.05"]);
    let backup = serve(&scratch.0, &[]);
    let mut first = provider("primary", primary, 4);
    first.tls = true;
    first.tls_skip_verify = true;
    first.pipeline = 4;
    let mut second = provider("backup", backup, 2);
    second.backup = true;
    let engine = Engine::start(vec![first, second], options(fetch::Options::default())).unwrap();

    assert!(read_all(&engine, &nzb).unwrap() == data, "bytes differ from the posted file");
    let (status, _) = engine.status().unwrap();
    // The primary may serve too few articles before failing over to show both faults.
    assert!(status[0].counters.missing + status[0].counters.undecodable > 0, "{status:?}");
    assert!(status[1].counters.articles > 0, "{status:?}");
}

#[test]
fn throttles_at_the_connection_limit() {
    let scratch = Scratch::new("limit");
    let (nzb, data) = post(&scratch.0, 2 << 20);
    let addr = serve(&scratch.0, &["--user", "u", "--pass", "p", "--max-conns", "2"]);
    let mut limited = provider("limited", addr, 8);
    limited.user = Some("u".into());
    limited.pass = Some("p".into());
    let engine = Engine::start(vec![limited], options(fetch::Options::default())).unwrap();

    assert!(read_all(&engine, &nzb).unwrap() == data);
}

#[test]
fn moves_a_stalled_article_on() {
    let scratch = Scratch::new("stall");
    let (nzb, data) = post(&scratch.0, 2 << 20);
    let stalling = serve(&scratch.0, &["--stall", "0.2", "--stall-ms", "10000"]);
    let backup = serve(&scratch.0, &[]);
    let mut second = provider("backup", backup, 2);
    second.backup = true;
    let fetch = fetch::Options {
        article_timeout: Duration::from_millis(300),
        ..fetch::Options::default()
    };
    let engine = Engine::start(vec![provider("stalling", stalling, 4), second], options(fetch)).unwrap();

    let started = Instant::now();
    assert!(read_all(&engine, &nzb).unwrap() == data);
    // Each stalled article costs two timeouts on its provider, never the stall itself.
    assert!(started.elapsed() < Duration::from_secs(8), "{:?}", started.elapsed());
}

#[test]
fn serves_checked_articles_from_disk_after_a_restart() {
    let scratch = Scratch::new("disk");
    let (nzb, data) = post(&scratch.0, 1 << 20);
    let full = serve(&scratch.0, &[]);
    let empty = serve(&scratch.0, &["--missing", "1"]);
    let cached = || Options {
        cache: Some(scratch.0.join("cache")),
        ..options(fetch::Options {
            disk_cache: 64 << 20,
            ..fetch::Options::default()
        })
    };
    drop(Engine::start(vec![provider("full", full, 2)], cached()).map(|e| read_all(&e, &nzb).unwrap()));

    let engine = Engine::start(vec![provider("empty", empty, 2)], cached()).unwrap();
    assert!(read_all(&engine, &nzb).unwrap() == data);
    drop(engine);

    // A cached file that no longer checks out is not served.
    let mut files: Vec<PathBuf> = std::fs::read_dir(scratch.0.join("cache"))
        .unwrap()
        .flat_map(|d| std::fs::read_dir(d.unwrap().path()).unwrap())
        .map(|f| f.unwrap().path())
        .collect();
    files.sort();
    let mut bytes = std::fs::read(&files[0]).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&files[0], bytes).unwrap();
    let engine = Engine::start(vec![provider("empty", empty, 2)], cached()).unwrap();
    assert!(matches!(read_all(&engine, &nzb), Err(Error::Fetch(FetchError::Missing { .. }))));
}

#[test]
fn missing_is_definitive_only_when_every_provider_said_so() {
    let scratch = Scratch::new("missing");
    let (nzb, _) = post(&scratch.0, 64 << 10);
    let refusing = serve(&scratch.0, &["--user", "u", "--pass", "right"]);
    let empty = serve(&scratch.0, &["--missing", "1"]);
    let mut wrong = provider("wrong", refusing, 2);
    wrong.user = Some("u".into());
    wrong.pass = Some("wrong".into());
    let request = Request {
        id: nzb.segments.get(0).id.to_string(),
        part: 1,
        bytes: nzb.segments.get(0).bytes,
        priority: Priority::High,
        release: None,
        keep: Keep::All,
        cache: true,
    };

    let both = Engine::start(vec![wrong, provider("empty", empty, 2)], options(fetch::Options::default())).unwrap();
    match both.fetch(request.clone()).wait(WAIT) {
        Err(Error::Fetch(FetchError::Missing { everywhere: false })) => {}
        other => panic!("a provider that wouldn't sign in was not asked: {other:?}"),
    }
    let alone = Engine::start(vec![provider("empty", empty, 2)], options(fetch::Options::default())).unwrap();
    match alone.fetch(request).wait(WAIT) {
        Err(Error::Fetch(FetchError::Missing { everywhere: true })) => {}
        other => panic!("{other:?}"),
    }
}
