use crate::cli::{Args, operand};
use std::error::Error;
use std::path::PathBuf;
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant};
use torrent_engine::torrent::{Event, Profile};

pub const HELP: &str = "Usage: aiostreams-engine torrent download <TORRENT> [options]

Writes a torrent's files into a folder, with a line a second until every piece of them is
there, then seeds while ENGINE_TORRENT_SEED_RATIO or _SEED_TIME asks it to. Run again, it
carries on from what it has. TORRENT is an info hash, a magnet or a .torrent file.

Options:
  --file N          Only the file at index N in the torrent's list, padding files
                    included; repeatable (default: every file)
  --to DIR          The folder to write into (default: the current one)
  --source S        Adds a tracker (tracker:<url>) or a peer (peer:<address>); repeatable
";

pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut target = None;
    let mut files = Vec::new();
    let mut to = PathBuf::from(".");
    let mut sources = Vec::new();
    let mut args = Args::new(args);
    while let Some(arg) = args.next() {
        match arg {
            "--file" => files.push(args.parse(arg)?),
            "--to" => to = PathBuf::from(args.value(arg)?),
            "--source" => sources.push(args.value(arg)?.to_string()),
            other => target = Some(operand(other)?),
        }
    }
    let target = target.ok_or_else(super::no_torrent)?;
    let source = super::source(&target)?.sources(&sources);

    let start = Instant::now();
    let engine = super::start(Profile::Desktop, Some(to))?;
    let hash = engine.add(source)?;
    engine.keep(hash, (!files.is_empty()).then_some(files))?;
    let mut last = 0;
    loop {
        match engine.events().recv_timeout(Duration::from_secs(1)) {
            Ok(Event::Completed { torrent }) if torrent == hash => break,
            _ if crate::signals::stopping() => return Ok(()),
            Ok(_) | Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return Err("the engine stopped".into()),
        }
        let s = engine.stats(hash)?.unwrap_or_default();
        let verified = s.verified;
        println!(
            "[{:>5} s] {}/{} pieces | {:.1} MiB/s | peers {} unchoked {}",
            start.elapsed().as_secs(),
            s.held,
            s.pieces,
            (verified - last) as f64 / 1048576.0,
            s.connected,
            s.unchoked,
        );
        last = verified;
    }
    println!("done in {:.1} s", start.elapsed().as_secs_f64());
    let mut last = 0;
    loop {
        let s = engine.stats(hash)?.unwrap_or_default();
        if !s.seeding || crate::signals::stopping() {
            return Ok(());
        }
        println!(
            "[{:>5} s] seeding: sent {:.1} MiB | {:.1} MiB/s | peers {}",
            start.elapsed().as_secs(),
            s.uploaded as f64 / 1048576.0,
            (s.uploaded - last) as f64 / 1048576.0,
            s.connected,
        );
        last = s.uploaded;
        std::thread::sleep(Duration::from_secs(1));
    }
}
