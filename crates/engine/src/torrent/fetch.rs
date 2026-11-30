use crate::cli::{Args, operand};
use crate::usage;
use std::error::Error;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::thread;
use std::time::{Duration, Instant};
use torrent_engine::torrent::{Event, FileChoice, Profile, StreamFile, StreamOptions};

const READ_SIZE: usize = 4 << 20;
/// A paced read blocked longer than this counts as a stall a player would show.
const STALL: Duration = Duration::from_millis(250);
const MARKS: [u64; 10] = [
    1,
    1 << 20,
    8 << 20,
    32 << 20,
    64 << 20,
    128 << 20,
    256 << 20,
    512 << 20,
    1 << 30,
    2 << 30,
];

pub const HELP: &str = "Usage: aiostreams-engine torrent fetch <TORRENT> [options]

Reads a file of a torrent from its start as a player would, and prints when each step
lands: the metadata, the first byte, then each mark up to --mib. TORRENT is an info hash,
a magnet or a .torrent file.

Options:
  --file N          The file at index N in the torrent's list, padding files included
                    (default: the largest)
  --name NAME       The file with this name or path
  --source S        Adds a tracker (tracker:<url>) or a peer (peer:<address>); repeatable
  --mib N           How much to read, in MiB (default: 64)
  --rate MIB        Reads at MIB a second, as a player at that bitrate would, and
                    reports how far it fell behind
  --status          Prints the read position, peers, rate and memory every second
  --stats           Prints the stream's stats as JSON every second
  --again SECS      Closes the stream, waits SECS seconds and reads it again
";

pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut target = None;
    let mut choice = FileChoice::Largest;
    let mut mib: u64 = 64;
    let mut sources = Vec::new();
    let mut status = false;
    let mut stats = false;
    let mut rate: Option<f64> = None;
    let mut again: Option<u64> = None;
    let mut args = Args::new(args);
    while let Some(arg) = args.next() {
        match arg {
            "--file" => choice = FileChoice::Index(args.parse(arg)?),
            "--name" => choice = FileChoice::Name(args.value(arg)?.to_string()),
            "--mib" => mib = args.parse(arg)?,
            "--source" => sources.push(args.value(arg)?.to_string()),
            "--status" => status = true,
            "--stats" => stats = true,
            "--rate" => rate = Some(args.parse::<f64>(arg)? * 1048576.0),
            "--again" => again = Some(args.parse(arg)?),
            other => target = Some(operand(other)?),
        }
    }
    let target = target.ok_or_else(super::no_torrent)?;
    let source = super::source(&target)?.sources(&sources);

    let start = Instant::now();
    let at = move || format!("[{:>6} ms]", start.elapsed().as_millis());
    let engine = super::start(Profile::Desktop, None)?;
    let opts = StreamOptions {
        bitrate: rate.map(|r| r as u64),
        ..Default::default()
    };
    let hash = engine.add(source)?;
    let stream = engine.open(hash, choice.clone(), opts.clone())?;
    println!("{} added {hash}", at());
    let (name, length) = loop {
        match stream.file(Duration::from_secs(1))? {
            StreamFile::Ready { name, length, .. } => break (name, length),
            StreamFile::Failed(why) => return Err(why.to_string().into()),
            StreamFile::Pending => {}
        }
        let status = stream.status()?.unwrap_or_default();
        println!(
            "{} {:?}, {} peers known, {} connected",
            at(),
            status.phase,
            status.known_peers,
            status.connected
        );
        if let Some(verdict) = status.verdict {
            return Err(format!("gave up: {verdict:?}").into());
        }
    };
    for event in engine.events().try_iter() {
        if let Event::Metadata {
            name,
            files,
            piece_length,
            ..
        } = event
        {
            println!(
                "{} metadata: {name}, {files} files, {} KiB pieces",
                at(),
                piece_length / 1024
            );
        }
    }
    println!(
        "{} file: {name} ({:.2} GiB)",
        at(),
        length as f64 / (1u64 << 30) as f64
    );

    let want = (mib << 20).min(length);
    let mut reader = stream.reader()?;
    let (progress, offsets) = channel();
    let read_start = Instant::now();
    let reading = thread::spawn(move || -> std::io::Result<(u64, Stalls)> {
        let mut offset = 0u64;
        let mut first = None;
        let mut stalls = Stalls::default();
        while offset < want {
            let max = if rate.is_some() {
                READ_SIZE / 8
            } else {
                READ_SIZE
            };
            let asked = Instant::now();
            let chunks = reader.read(offset, max)?;
            if first.is_some() {
                stalls.add(asked.elapsed());
            }
            if chunks.is_empty() {
                break;
            }
            offset += chunks.iter().map(|c| c.len() as u64).sum::<u64>();
            let _ = progress.send(offset);
            if let Some(rate) = rate {
                let since: &Instant = first.get_or_insert_with(Instant::now);
                let due = Duration::from_secs_f64(offset as f64 / rate);
                if let Some(wait) = due.checked_sub(since.elapsed()) {
                    thread::sleep(wait);
                }
            }
        }
        Ok((offset, stalls))
    });

    let mut marks = MARKS.into_iter().filter(|m| *m <= want).peekable();
    let mut offset = 0;
    let mut last_status = Instant::now();
    let mut last_offset = 0;
    loop {
        match offsets.recv_timeout(Duration::from_millis(200)) {
            Ok(o) => offset = o,
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
        if crate::signals::stopping() {
            return Ok(());
        }
        while marks.peek().is_some_and(|m| offset >= *m) {
            let mark = marks.next().unwrap();
            let label = if mark == 1 {
                "first byte".to_string()
            } else {
                format!("{} MiB", mark >> 20)
            };
            println!("{} {label}", at());
        }
        if last_status.elapsed() < Duration::from_secs(1) {
            continue;
        }
        if stats && let Some(s) = stream.stats()? {
            println!("{} {}", at(), serde_json::to_string(&s)?);
        }
        if status {
            let s = engine.stats(hash)?.unwrap_or_default();
            let ahead = stream.buffered()?.map_or(0, |b| b.1);
            println!(
                "{}   .. read {:.0} MiB ({:.1} MiB/s) | ahead {:.1} MiB | peers {}/{} unchoked {} sending {} | {:.1} MiB/s down | memory {:.0} MiB",
                at(),
                offset as f64 / 1048576.0,
                (offset - last_offset) as f64 / 1048576.0 / last_status.elapsed().as_secs_f64(),
                ahead as f64 / 1048576.0,
                s.connected,
                s.connected + s.connecting,
                s.unchoked,
                s.sending,
                s.down_rate / 1048576.0,
                s.memory as f64 / 1048576.0,
            );
        }
        last_status = Instant::now();
        last_offset = offset;
    }
    let (read, stalls) = reading.join().map_err(|_| "reader panicked")??;
    let secs = read_start.elapsed().as_secs_f64();
    if rate.is_some() {
        println!(
            "\nfell behind {:.1} s, {} stalls (longest {:.1} s)",
            stalls.total.as_secs_f64(),
            stalls.count,
            stalls.longest.as_secs_f64()
        );
    }
    let stats = engine.stats(hash)?.unwrap_or_default();
    println!(
        "\nread {:.1} MiB in {:.2} s ({:.1} MiB/s after the request) | peers known {} connected {} unchoked {} seeds {} | downloaded {:.1} MiB wasted {:.2} MiB verified {:.1} MiB hash fails {} | uploaded {:.1} MiB | memory {:.1} MiB",
        read as f64 / 1048576.0,
        start.elapsed().as_secs_f64(),
        read as f64 / 1048576.0 / secs,
        stats.known_peers,
        stats.connected,
        stats.unchoked,
        stats.seeds,
        stats.downloaded as f64 / 1048576.0,
        stats.wasted as f64 / 1048576.0,
        stats.verified as f64 / 1048576.0,
        stats.hash_fails,
        stats.uploaded as f64 / 1048576.0,
        stats.memory as f64 / 1048576.0,
    );
    if let Some(u) = usage::now() {
        println!("{u}");
    }
    if let Some(secs) = again {
        drop(stream);
        thread::sleep(Duration::from_secs(secs));
        let s = engine.stats(hash)?.unwrap_or_default();
        println!(
            "\n{secs} s without a stream: {} connected | memory {:.1} MiB{}",
            s.connected,
            s.memory as f64 / 1048576.0,
            if s.parked { " | parked" } else { "" }
        );
        let opened = Instant::now();
        let stream = engine.open(hash, choice, opts)?;
        let mut reader = stream.reader()?;
        let (mut offset, mut first) = (0, None);
        while offset < want {
            let chunks = reader.read(offset, READ_SIZE)?;
            if chunks.is_empty() {
                break;
            }
            first.get_or_insert(opened.elapsed());
            offset += chunks.iter().map(|c| c.len() as u64).sum::<u64>();
        }
        println!(
            "again: first byte {:.0} ms, {:.1} MiB in {:.2} s",
            first.unwrap_or_default().as_secs_f64() * 1000.0,
            offset as f64 / 1048576.0,
            opened.elapsed().as_secs_f64()
        );
    }
    Ok(())
}

/// Time paced reads spent blocked after the first byte: how far a player
/// reading at the bitrate with no buffer of its own would fall behind.
#[derive(Default)]
struct Stalls {
    total: Duration,
    count: u32,
    longest: Duration,
}

impl Stalls {
    fn add(&mut self, waited: Duration) {
        self.total += waited;
        if waited >= STALL {
            self.count += 1;
            self.longest = self.longest.max(waited);
        }
    }
}
