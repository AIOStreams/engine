//! Checks of a provider the parent may not have saved yet, each on an engine of its own:
//! whether it signs in and answers, and how fast it sends.

use super::config::Provider;
use super::*;
use std::collections::VecDeque;
use std::time::Instant;
use usenet_engine::Options;
use usenet_engine::usenet::article::Keep;
use usenet_engine::usenet::fetch::{FetchError, Priority, Request as Fetch};
use usenet_engine::usenet::filetype;

const ANSWER_WAIT: Duration = Duration::from_secs(20);
/// Left out of the rate: connections are still opening.
const WARMUP: Duration = Duration::from_millis(1500);
const SPEED_TIME: Duration = Duration::from_secs(12);
const SPEED_BYTES: u64 = 1 << 30;

#[derive(Deserialize)]
pub(super) struct SpeedTest {
    provider: Provider,
    /// The NZB whose articles are fetched.
    nzb: String,
}

/// Whether a server answered, having it or not.
fn answered(result: &Result<Arc<usenet_engine::usenet::article::Article>, Error>) -> bool {
    matches!(result, Ok(_) | Err(Error::Fetch(FetchError::Missing { .. })))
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

/// Signs in and asks for an article no server has: the time of a second such ask, once
/// the connection is up, is the provider's response time.
pub(super) fn test(provider: &Provider) -> Value {
    let engine = match Engine::start(vec![provider.engine_config(0)], Options::default()) {
        Ok(engine) => engine,
        Err(e) => return json!({ "ok": false, "code": "unknown", "error": e.to_string() }),
    };
    let ask = |n: u32| {
        engine
            .fetch(Fetch {
                id: format!("test-{n}@engine.invalid"),
                part: 1,
                bytes: 0,
                priority: Priority::High,
                release: None,
                keep: Keep::head(1),
                cache: false,
            })
            .wait(ANSWER_WAIT)
    };
    let first = ask(1);
    if !answered(&first) {
        return refusal(&engine, first.err().map(|e| e.to_string()));
    }
    let start = Instant::now();
    let second = ask(2);
    if !answered(&second) {
        return refusal(&engine, second.err().map(|e| e.to_string()));
    }
    json!({ "ok": true, "latencyMs": start.elapsed().as_millis() as u64 })
}

/// Fetches the NZB's data articles out of order, as many at once as the provider's
/// connections and pipelining take, and gives the rate once the warm-up is over.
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
    let engine = Engine::start(vec![config], Options::default()).map_err(|e| Failure(500, e.to_string()))?;
    let fetch = |i: usize| {
        engine.fetch(Fetch {
            id: work[i].id.to_string(),
            part: work[i].number,
            bytes: work[i].bytes,
            priority: Priority::High,
            release: Some(nzb.hash),
            keep: Keep::head(0),
            cache: false,
        })
    };
    let (mut next, mut pending) = (0, VecDeque::new());
    let (mut bytes, mut articles, mut last_error) = (0u64, 0u32, None);
    let (mut first, mut window): (Option<Instant>, Option<(Instant, u64)>) = (None, None);
    let mut last = Instant::now();
    while next < work.len() || !pending.is_empty() {
        while next < work.len() && pending.len() < width {
            pending.push_back((next, fetch(next)));
            next += 1;
        }
        let Some((i, mut fetching)) = pending.pop_front() else { break };
        match fetching.wait(ANSWER_WAIT) {
            Ok(_) => {
                let now = Instant::now();
                let start = *first.get_or_insert(now);
                bytes += u64::from(work[i].bytes);
                articles += 1;
                last = now;
                if window.is_none() && now - start >= WARMUP {
                    window = Some((now, bytes));
                }
                if bytes >= SPEED_BYTES || now - start >= SPEED_TIME {
                    break;
                }
            }
            Err(e) => last_error = Some(e.to_string()),
        }
    }
    let Some(start) = first else {
        return Ok(refusal(&engine, last_error));
    };
    // A test over before the warm-up ends counts all of it.
    let (from, counted) = window.map_or((start, bytes), |(at, before)| (at, bytes - before));
    let took = (last - from).max(Duration::from_millis(1));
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
