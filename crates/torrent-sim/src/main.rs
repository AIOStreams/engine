//! Plays streams through the torrent core against simulated swarms on a
//! virtual clock, so changes to it can be compared run for run.

mod content;
mod download;
mod link;
mod logger;
mod peer;
mod player;
mod rng;
mod scenario;
mod world;

use content::Content;
use scenario::Scenario;
use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use world::{Outcome, World};

/// The same bytes every run, so only the swarm varies with the seed.
const CONTENT_SEED: u64 = 0x5EED;

const USAGE: &str =
    "torrent-sim [scenario...] [--seeds N] [--from S] [--tight] [--disk MIB] [--memory MIB] [--no-bitrate] | list";

/// Plays each scenario once per seed, prints how each run went and the means.
fn main() -> ExitCode {
    logger::init();
    let mut names = Vec::new();
    let mut seeds = 5u64;
    let mut from = 1u64;
    let mut tight = false;
    let mut disk = 0u64;
    let mut memory = None;
    let mut tell_bitrate = true;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut number = || args.next().and_then(|v| v.parse().ok());
        match arg.as_str() {
            "--seeds" => seeds = number().unwrap_or(seeds),
            "--from" => from = number().unwrap_or(from),
            "--tight" => tight = true,
            "--disk" => disk = number().unwrap_or(0) << 20,
            "--memory" => memory = number().map(|m: u64| m << 20),
            "--no-bitrate" => tell_bitrate = false,
            "-h" | "--help" => {
                println!("{USAGE}");
                return ExitCode::SUCCESS;
            }
            _ => names.push(arg),
        }
    }
    let mut scenarios = scenario::all();
    for s in &mut scenarios {
        s.disk = disk;
        s.memory = memory.or(s.memory);
        s.tell_bitrate = tell_bitrate;
    }
    if tight {
        for s in &mut scenarios {
            s.buffering = player::Buffering::tight();
        }
    }
    if names == ["list"] {
        for s in &scenarios {
            println!("{:<10} {}", s.name, s.about);
        }
        return ExitCode::SUCCESS;
    }
    if let Some(unknown) = names
        .iter()
        .find(|n| !scenarios.iter().any(|s| s.name == n.as_str()))
    {
        eprintln!("no scenario {unknown}; try `torrent-sim list`");
        return ExitCode::FAILURE;
    }
    let mut made: HashMap<(u64, u32, u64), Arc<Content>> = HashMap::new();
    for s in scenarios
        .iter()
        .filter(|s| names.is_empty() || names.iter().any(|n| n == s.name))
    {
        // Each torrent of a run has its own bytes, so its own info hash.
        let contents: Vec<Arc<Content>> = (0..(s.players + s.downloads) as u64)
            .map(|job| {
                Arc::clone(made.entry((s.length, s.piece_length, job)).or_insert_with(|| {
                    Arc::new(Content::new(CONTENT_SEED + job, s.length, s.piece_length))
                }))
            })
            .collect();
        let outcomes = play(s, &contents, from..from + seeds);
        for (seed, o) in (from..).zip(&outcomes) {
            println!("{:<9} {seed:>4} | {o}", s.name);
        }
        println!("{:<9} mean | {}\n", s.name, mean(&outcomes));
    }
    ExitCode::SUCCESS
}

/// Runs the seeds side by side, one thread each.
fn play(s: &Scenario, contents: &[Arc<Content>], seeds: std::ops::Range<u64>) -> Vec<Outcome> {
    thread::scope(|scope| {
        let runs: Vec<_> = seeds
            .map(|seed| scope.spawn(move || World::new(s, contents, seed).run()))
            .collect();
        runs.into_iter()
            .map(|r| r.join().expect("a run panicked"))
            .collect()
    })
}

fn mean(outcomes: &[Outcome]) -> String {
    let n = outcomes.len().max(1) as f64;
    let avg = |f: &dyn Fn(&Outcome) -> f64| outcomes.iter().map(f).sum::<f64>() / n;
    let mib = 1048576.0;
    let unstarted = outcomes.iter().filter(|o| o.players > 0 && o.start.is_none()).count();
    let unfinished = outcomes.iter().filter(|o| !o.finished).count();
    let bad = outcomes.iter().map(|o| o.bad_bytes).sum::<u64>();
    let sought = outcomes.iter().any(|o| o.seek_wait.is_some());
    let kept = outcomes.iter().any(|o| o.completed.is_some());
    let playing = if outcomes.iter().any(|o| o.players > 0) {
        format!(
            "start {:>5.2} s | rebuffered {:>5.1} s x{:<3.1} | ",
            avg(&|o| o.start.unwrap_or(Duration::ZERO).as_secs_f64()),
            avg(&|o| o.stalled.as_secs_f64()),
            avg(&|o| o.stalls as f64),
        )
    } else {
        String::new()
    };
    let reading = if outcomes.iter().any(|o| !o.downloads.is_empty()) {
        let took = |o: &Outcome| o.downloads.iter().map(|d| d.took.as_secs_f64()).fold(0.0, f64::max);
        let p05 = |o: &Outcome| o.downloads.iter().map(|d| d.p05).sum::<f64>() / o.downloads.len().max(1) as f64;
        let min = |o: &Outcome| o.downloads.iter().map(|d| d.min).fold(f64::MAX, f64::min);
        format!(
            "read in {:>5.1} s p05 {:>4.1} min {:>4.1} MiB/s dry {:>4.1} s | ",
            avg(&took),
            avg(&p05) / mib,
            outcomes.iter().map(min).fold(f64::MAX, f64::min) / mib,
            avg(&|o| o.downloads.iter().map(|d| d.dry as f64).sum()),
        )
    } else {
        String::new()
    };
    format!(
        "{playing}{reading}down {:>6.1} MiB wasted {:>5.1} MiB | hash fails {:.1} | memory {:>5.1} MiB | core {:>4.0} ms{}{}{}{}{}",
        avg(&|o| o.downloaded as f64 / mib),
        avg(&|o| o.wasted as f64 / mib),
        avg(&|o| o.hash_fails as f64),
        avg(&|o| o.peak_memory as f64 / mib),
        avg(&|o| o.engine.as_secs_f64() * 1000.0),
        if sought {
            let wait = avg(&|o| o.seek_wait.unwrap_or(Duration::ZERO).as_secs_f64());
            format!(" | seek {wait:.2} s")
        } else {
            String::new()
        },
        if kept {
            let secs = avg(&|o| o.completed.unwrap_or_default().as_secs_f64());
            format!(" | kept in {secs:.1} s")
        } else {
            String::new()
        },
        if unstarted > 0 {
            format!(" | {unstarted} never started")
        } else {
            String::new()
        },
        if unfinished > 0 {
            format!(" | {unfinished} unfinished")
        } else {
            String::new()
        },
        if bad > 0 {
            format!(" | {bad} BAD BYTES")
        } else {
            String::new()
        },
    )
}
