use crate::Args;
use crate::upstream::Upstream;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// Measures a real provider, for shaping a replay like it: dial time, command round trip,
/// BODY first byte and rate on one connection, and the total rate over many.
pub fn run(args: &Args) -> Result<(), String> {
    let upstream = Arc::new(Upstream::from_env(args.required("upstream-env")?)?);
    let ids = Arc::new(message_ids(args.required("nzb")?)?);
    let conns: usize = args.number("conns", 20)?;
    let seconds: u64 = args.number("seconds", 20)?;
    let e = |e: std::io::Error| e.to_string();

    let mut dials = Vec::new();
    for _ in 0..5 {
        let t = Instant::now();
        drop(upstream.dial().map_err(e)?);
        dials.push(t.elapsed());
    }
    report("dial (connect, TLS, auth)", &mut dials);

    let mut conn = upstream.dial().map_err(e)?;
    let mut stats = Vec::new();
    for i in 0..20 {
        let t = Instant::now();
        conn.command(&format!("STAT <probe-{i}@nntp-server.invalid>"))
            .map_err(e)?;
        stats.push(t.elapsed());
    }
    report("STAT round trip, unknown id", &mut stats);
    let mut present = Vec::new();
    for id in ids.iter().rev().take(20) {
        let t = Instant::now();
        conn.command(&format!("STAT <{id}>")).map_err(e)?;
        present.push(t.elapsed());
    }
    report("STAT round trip, present article", &mut present);

    let (mut firsts, mut bytes, mut busy) = (Vec::new(), 0usize, Duration::ZERO);
    for id in ids.iter().take(20) {
        let t = Instant::now();
        let status = conn.command(&format!("BODY <{id}>")).map_err(e)?;
        firsts.push(t.elapsed());
        if status.starts_with("222") {
            bytes += conn.read_body().map_err(e)?.len();
        }
        busy += t.elapsed();
    }
    let waited: Duration = firsts.iter().sum();
    report("BODY first byte", &mut firsts);
    println!(
        "one connection: {:.1} MiB/s with round trips, {:.1} MiB/s transferring",
        bytes as f64 / busy.as_secs_f64() / (1 << 20) as f64,
        bytes as f64 / (busy - waited).as_secs_f64() / (1 << 20) as f64,
    );

    let next = Arc::new(AtomicUsize::new(0));
    let total = Arc::new(AtomicU64::new(0));
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let started = Instant::now();
    let workers: Vec<_> = (0..conns)
        .map(|_| {
            let (upstream, ids, next, total) =
                (upstream.clone(), ids.clone(), next.clone(), total.clone());
            thread::spawn(move || -> std::io::Result<()> {
                let mut conn = upstream.dial()?;
                while Instant::now() < deadline {
                    let id = &ids[next.fetch_add(1, Ordering::Relaxed) % ids.len()];
                    if conn.command(&format!("BODY <{id}>"))?.starts_with("222") {
                        total.fetch_add(conn.read_body()?.len() as u64, Ordering::Relaxed);
                    }
                }
                Ok(())
            })
        })
        .collect();
    let failed = workers
        .into_iter()
        .map(|w| w.join())
        .filter(|r| !matches!(r, Ok(Ok(()))))
        .count();
    println!(
        "{conns} connections ({failed} failed): {:.1} MiB/s total",
        total.load(Ordering::Relaxed) as f64 / started.elapsed().as_secs_f64() / (1 << 20) as f64
    );
    Ok(())
}

fn report(what: &str, samples: &mut [Duration]) {
    samples.sort();
    let at = |q: f64| samples[((samples.len() - 1) as f64 * q).round() as usize];
    println!(
        "{what}: median {} ms, p90 {} ms",
        at(0.5).as_millis(),
        at(0.9).as_millis()
    );
}

/// The segment message-ids of an NZB, in document order.
fn message_ids(path: &str) -> Result<Vec<String>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
    let mut ids = Vec::new();
    let mut rest = text.as_str();
    while let Some(at) = rest.find("<segment ") {
        rest = &rest[at..];
        let (Some(open), Some(close)) = (rest.find('>'), rest.find("</segment>")) else {
            break;
        };
        let id = rest[open + 1..close]
            .trim()
            .trim_start_matches('<')
            .trim_end_matches('>');
        ids.push(id.to_string());
        rest = &rest[close..];
    }
    if ids.is_empty() {
        return Err(format!("{path}: no segments"));
    }
    Ok(ids)
}
