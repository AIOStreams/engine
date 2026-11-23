use aiostreams_torrent_engine::torrent::{Profile, Source};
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
    let engine = crate::start_engine(Profile::Desktop, None)?;
    let start = Instant::now();
    let counts = engine.scrape(list, WITHIN)?;
    for s in counts {
        match s.counts {
            Some(c) => print!("{} seeders {} leechers {}", s.hash, c.seeders, c.leechers),
            None => print!("{} no answer", s.hash),
        }
        match s.last {
            Some(last) => println!(" | last {:?}", last.outcome),
            None => println!(),
        }
    }
    println!("in {} ms", start.elapsed().as_millis());
    Ok(())
}
