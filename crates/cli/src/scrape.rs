use aiostreams_torrent_engine::Engine;
use aiostreams_torrent_engine::torrent::{Config, Profile, Source};
use std::error::Error;
use std::time::{Duration, Instant};

const WITHIN: Duration = Duration::from_secs(5);

/// Prints the seeders and leechers trackers report for each torrent.
pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut targets = Vec::new();
    let mut sources = Vec::new();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--source" => sources.push(it.next().ok_or("--source needs a value")?.clone()),
            other => targets.push(other.to_string()),
        }
    }
    if targets.is_empty() {
        return Err("which torrents?".into());
    }
    let list = targets
        .iter()
        .map(|t| Ok(Source::parse(t)?.sources(&sources)))
        .collect::<Result<Vec<Source>, Box<dyn Error>>>()?;
    let engine = Engine::start(Config::new(Profile::Desktop))?;
    let start = Instant::now();
    let counts = engine.scrape(list, WITHIN)?;
    for (hash, c) in counts {
        match c {
            Some(c) => println!("{hash} seeders {} leechers {}", c.seeders, c.leechers),
            None => println!("{hash} no answer"),
        }
    }
    println!("in {} ms", start.elapsed().as_millis());
    Ok(())
}
