//! Checks of a provider the parent may not have saved yet, each on an engine of its own:
//! whether it signs in and answers, and how fast it sends.

use super::config::Provider;
use super::*;
use std::io;
use std::sync::mpsc::channel;
use std::time::Instant;
use usenet_engine::Options;
use usenet_engine::usenet::article::Keep;
use usenet_engine::usenet::fetch::{Ask, Priority, Probed, Request as Fetch};
use usenet_engine::usenet::filetype;

const ANSWER_WAIT: Duration = Duration::from_secs(20);
const SPEED_TIME: Duration = Duration::from_secs(12);
const SPEED_BYTES: u64 = 1 << 30;

#[derive(Deserialize)]
pub(super) struct SpeedTest {
    provider: Provider,
    /// The NZB whose articles are fetched.
    nzb: String,
}

/// Why nothing answered, from what the engine saw of the provider.
fn refusal(engine: &Engine, error: Option<String>) -> Value {
    let status = engine.status().ok().and_then(|(s, _)| s.into_iter().next());
    let code = match status.as_ref().map(|s| s.state) {
        Some("auth_failed") => "auth_failed",
        _ => "connection_failed",
    };
    let error = status.and_then(|s| s.last_dial_error).or(error).unwrap_or_else(|| "no answer".into());
    json!({ "ok": false, "code": code, "error": error })
}

/// On the usenet engine's route.
fn engine(config: ProviderConfig) -> io::Result<Engine> {
    let options = Options {
        route: Some(crate::route("USENET")?),
        ..Options::default()
    };
    Engine::start(vec![config], options)
}

/// Signs in and asks the server's clock: the time of a second ask, once the connection is
/// up, is the provider's response time.
pub(super) fn test(provider: &Provider) -> Value {
    let engine = match engine(provider.engine_config(0)) {
        Ok(engine) => engine,
        Err(e) => return json!({ "ok": false, "code": "unknown", "error": e.to_string() }),
    };
    let ask = || {
        let answer = engine.probe("date@engine.invalid".into(), Ask::Date, vec![0], ANSWER_WAIT);
        answer == Some(Probed::Present(0))
    };
    if !ask() {
        return refusal(&engine, None);
    }
    let start = Instant::now();
    if !ask() {
        return refusal(&engine, None);
    }
    json!({ "ok": true, "latencyMs": start.elapsed().as_millis() as u64 })
}

/// Fetches the NZB's data articles out of order, as many at once as the provider's
/// connections and pipelining take, each slot refilled as its article arrives. The rate is
/// taken while every slot is busy: from when each has turned over once, past the
/// connections opening, to when the work or the budget runs out.
pub(super) fn speed_test(request: SpeedTest) -> Result<Value, Failure> {
    let nzb = Nzb::parse(request.nzb.as_bytes()).map_err(|e| Failure::bad(&e.to_string()))?;
    let mut files: Vec<usize> = (0..nzb.files.len())
        .filter(|&i| {
            let kind = filetype::detect(&[], nzb.files[i].name.as_deref());
            kind.is_media() || kind.category == filetype::Category::Archive
        })
        .collect();
    files.sort_by_key(|&i| std::cmp::Reverse(nzb.files[i].encoded_size));
    let work: Vec<_> = files.iter().flat_map(|&i| nzb.segments_of(&nzb.files[i])).collect();
    if work.is_empty() {
        return Err(Failure::bad("the NZB has no data files"));
    }
    let config = request.provider.engine_config(0);
    let width = config.connections.max(1) * config.pipeline.max(1);
    let engine = engine(config).map_err(|e| Failure(500, e.to_string()))?;
    let (done, results) = channel();
    let fetch = |i: usize| {
        let request = Fetch {
            id: work[i].id.to_string(),
            part: work[i].number,
            begin: None,
            bytes: work[i].bytes,
            priority: Priority::High,
            release: Some(nzb.hash),
            keep: Keep::head(0),
            cache: false,
        };
        engine.fetch_tagged(request, i as u64, done.clone());
    };
    let mut next = work.len().min(width);
    (0..next).for_each(&fetch);
    let (mut bytes, mut articles, mut answers, mut last_error) = (0u64, 0u32, 0usize, None);
    let (mut first, mut last) = (None, Instant::now());
    // (when, bytes, answers) at the window's ends.
    let (mut opened, mut closed) = (None, None);
    while closed.is_none() {
        let Ok((i, result)) = results.recv_timeout(ANSWER_WAIT) else { break };
        let now = Instant::now();
        answers += 1;
        match result {
            Ok(_) => {
                first.get_or_insert(now);
                bytes += u64::from(work[i as usize].bytes);
                articles += 1;
                last = now;
            }
            Err(e) => last_error = Some(e.to_string()),
        }
        if answers == width {
            opened = Some((now, bytes, answers));
        }
        let spent = bytes >= SPEED_BYTES || first.is_some_and(|f| now - f >= SPEED_TIME);
        if spent || next == work.len() {
            closed = Some((now, bytes, answers));
        } else {
            fetch(next);
            next += 1;
        }
    }
    let Some(start) = first else {
        return Ok(refusal(&engine, last_error));
    };
    // A test too short for a window of its own counts all of it.
    let (from, counted, to) = match (opened, closed) {
        (Some((a, before, n)), Some((b, after, m))) if m - n >= width => (a, after - before, b),
        _ => (start, bytes, last),
    };
    let took = (to - from).max(Duration::from_millis(1));
    let counters = engine.status().ok().and_then(|(s, _)| s.into_iter().next()).map(|p| p.counters);
    Ok(json!({
        "ok": true,
        "bytesPerSec": (counted as f64 / took.as_secs_f64()) as u64,
        "bytes": counted,
        "durationMs": took.as_millis() as u64,
        "segments": articles,
        // What the whole test fetched, for the provider's history.
        "counters": counters.map(|c| json!({
            "articles": c.articles,
            "bytes": c.bytes,
            "missing": c.missing,
            "undecodable": c.undecodable,
            "errors": c.errors,
            "busyMs": c.busy_ms,
            "fetchMs": c.fetch_ms,
            "ttfbMs": c.ttfb_ms,
            "ttfbSamples": c.ttfb_samples,
        })),
    }))
}
