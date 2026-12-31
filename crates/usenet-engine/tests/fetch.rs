//! The fetch path end to end against scripted servers: TLS, sign-in, pipelining, failover
//! and the faults providers show; and importing and reading a set posted under rewritten
//! subjects.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use stream::Source;
use usenet_engine::usenet::article::Keep;
use usenet_engine::usenet::fetch::{self, FetchError, Priority, ProviderConfig, Request};
use usenet_engine::usenet::import::Discs;
use usenet_engine::usenet::nzb::Nzb;
use usenet_engine::usenet::yenc::crc32;
use usenet_engine::{Engine, Error, Options, files};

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

fn random(size: usize) -> Vec<u8> {
    let mut x = 0x2545_f491_4f6c_dd1du64;
    (0..size)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

/// Posts files in 64 KiB articles; returns the NZB's text.
fn post_files(dir: &Path, files: &[(String, Vec<u8>)]) -> String {
    let nzb = dir.join("film.nzb");
    let store = dir.join("store");
    let paths: Vec<PathBuf> = files.iter().map(|(name, _)| dir.join(name)).collect();
    for (path, (_, data)) in paths.iter().zip(files) {
        std::fs::write(path, data).unwrap();
    }
    let mut args: Vec<&str> = paths.iter().map(|p| p.to_str().unwrap()).collect();
    args.extend(["--store", store.to_str().unwrap(), "--nzb", nzb.to_str().unwrap(), "--part", "64K"]);
    nntp_server::post::run(&nntp_server::Args::parse(&args).unwrap()).unwrap();
    std::fs::read_to_string(nzb).unwrap()
}

/// Posts `size` random bytes in 64 KiB articles; returns the NZB and the bytes.
fn post(dir: &Path, size: usize) -> (Nzb, Vec<u8>) {
    let data = random(size);
    let nzb = post_files(dir, &[("film.mkv".into(), data.clone())]);
    (Nzb::parse(nzb.as_bytes()).unwrap(), data)
}

/// A RAR 5 number: seven bits a byte, padded to `width` bytes.
fn vint(n: usize, width: usize) -> Vec<u8> {
    (0..width)
        .map(|i| (n >> (7 * i)) as u8 & 0x7f | if i + 1 < width { 0x80 } else { 0 })
        .collect()
}

/// A RAR 5 header: its CRC, its size and its fields.
fn rar5_header(fields: &[u8]) -> Vec<u8> {
    let sized = [vint(fields.len(), 1), fields.to_vec()].concat();
    [crc32(&sized, 0).to_le_bytes().to_vec(), sized].concat()
}

/// `data` stored as `film.mkv` in RAR 5 volumes `film.part1.rar`..., each holding `len`
/// bytes of it.
fn rar5_volumes(data: &[u8], len: usize) -> Vec<(String, Vec<u8>)> {
    let last = data.len().div_ceil(len) - 1;
    let volume = |(i, chunk): (usize, &[u8])| {
        let mut out = b"Rar!\x1a\x07\x01\x00".to_vec();
        // Every volume but the first states its ordinal.
        out.extend(rar5_header(&if i == 0 { vec![1, 0, 1] } else { vec![1, 0, 3, i as u8] }));
        let split = if i > 0 { 0x08 } else { 0 } | if i < last { 0x10 } else { 0 };
        let mut file = vec![2, 0x02 | split];
        file.extend(vint(chunk.len(), 4));
        file.push(0);
        file.extend(vint(data.len(), 4));
        file.extend([0, 0, 1, 8]);
        file.extend(b"film.mkv");
        out.extend(rar5_header(&file));
        out.extend(chunk);
        out.extend(rar5_header(&[5, 0, (i < last) as u8]));
        (format!("film.part{}.rar", i + 1), out)
    };
    data.chunks(len).enumerate().map(volume).collect()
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
        name: id.into(),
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
        begin: None,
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
    let stalling = serve(&scratch.0, &["--stall", "0.2", "--stall-ms", "30000"]);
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
    assert!(started.elapsed() < Duration::from_secs(20), "{:?}", started.elapsed());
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

    // A cached article that no longer checks out is not served.
    let slab = scratch.0.join("cache").join("000.slab");
    let mut bytes = std::fs::read(&slab).unwrap();
    bytes[4096] ^= 1;
    std::fs::write(&slab, bytes).unwrap();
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
        begin: None,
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

#[test]
fn orders_volumes_by_their_posts_when_subjects_were_rewritten() {
    let scratch = Scratch::new("rewritten");
    let mut data = random(9 * (150 << 10));
    data[..4].copy_from_slice(&[0x1a, 0x45, 0xdf, 0xa3]);
    let posted = post_files(&scratch.0, &rar5_volumes(&data, 150 << 10));
    // Padded anew, with two volumes swapped that the import doesn't sample.
    let rewritten = (1..=9).fold(posted.clone(), |nzb, n| {
        let to = match n {
            3 => 7,
            7 => 3,
            n => n,
        };
        nzb.replace(&format!("film.part{n}.rar"), &format!("film.part{to:03}.rar"))
    });
    let engine = Engine::start(
        vec![provider("only", serve(&scratch.0, &[]), 4)],
        options(fetch::Options::default()),
    )
    .unwrap();
    let import = |nzb: &str| {
        let (imported, release) = engine
            .import_release(Nzb::parse(nzb.as_bytes()).unwrap(), None, Discs::default())
            .unwrap();
        let release = engine.open(release);
        let file = files::named(&imported.listing, &release, None).unwrap().expect("a playable file");
        let stream = release.stream(file.name, file.layout, file.checks);
        let mut reader = stream.open().unwrap();
        let mut out = Vec::new();
        while out.len() < data.len() {
            let read = reader.read(out.len() as u64, data.len() - out.len(), &mut |b| {
                out.extend_from_slice(b);
                Ok(())
            });
            assert!(read.unwrap() > 0, "the stream ended early");
        }
        assert!(out == data, "bytes differ from the archived file");
        imported.articles
    };

    // Subjects that repeat the posts' names are taken at their word, from a few volumes.
    assert!(import(&posted) < 9);
    import(&rewritten);
}
