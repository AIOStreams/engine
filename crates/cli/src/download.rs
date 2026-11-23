use aiostreams_torrent_engine::torrent::{Event, Profile};
use std::error::Error;
use std::path::PathBuf;
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant};

/// Writes a torrent's files, all of them or those chosen, into a folder, with a line a
/// second until every piece of them is there, then while it seeds toward a goal. Run again,
/// it carries on from what it has.
pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut target = None;
    let mut files = Vec::new();
    let mut to = PathBuf::from(".");
    let mut sources = Vec::new();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--file" => files.push(value()?.parse()?),
            "--to" => to = PathBuf::from(value()?),
            "--source" => sources.push(value()?.clone()),
            other => target = Some(other.to_string()),
        }
    }
    let target = target.ok_or("which torrent?")?;
    let source = crate::source(&target)?.sources(&sources);

    let start = Instant::now();
    let engine = crate::start_engine(Profile::Desktop, Some(to))?;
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
