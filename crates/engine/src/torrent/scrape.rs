use crate::cli::{Args, operand, usage};
use std::error::Error;
use std::time::{Duration, Instant};
use torrent_engine::torrent::{Profile, Source};

const WITHIN: Duration = Duration::from_secs(5);

pub const HELP: &str = "Usage: aiostreams-engine torrent scrape <TORRENT>... [options]

Asks trackers how many seeders and leechers each torrent has, without joining the swarms,
waiting up to 5 seconds for answers. With ENGINE_STATE set, it also prints how playing
each one went last time. A TORRENT is an info hash, a magnet or a .torrent file.

Options:
  --source S        Adds a tracker (tracker:<url>) to ask; repeatable
";

pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut targets = Vec::new();
    let mut sources = Vec::new();
    let mut args = Args::new(args);
    while let Some(arg) = args.next() {
        match arg {
            "--source" => sources.push(args.value(arg)?.to_string()),
            other => targets.push(operand(other)?),
        }
    }
    if targets.is_empty() {
        return Err(usage("give one or more torrents: info hashes, magnets or .torrent files"));
    }
    let list = targets
        .iter()
        .map(|t| Ok(super::source(t)?.sources(&sources)))
        .collect::<Result<Vec<Source>, Box<dyn Error>>>()?;
    let engine = super::start(Profile::Desktop, None)?;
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
