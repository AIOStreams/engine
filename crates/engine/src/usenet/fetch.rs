use crate::cli::{Args, operand};
use sha1::{Digest, Sha1};
use std::collections::VecDeque;
use std::error::Error;
use std::io::Write;
use std::time::{Duration, Instant};
use usenet_engine::usenet::article::Keep;
use usenet_engine::usenet::fetch::{Priority, Request};
use usenet_engine::usenet::nzb::Nzb;

const WAIT: Duration = Duration::from_secs(120);

pub const HELP: &str = "Usage: aiostreams-engine usenet fetch <file.nzb> --provider NEWS... [options]

Reads one posted file of an NZB in order, as fast as the providers allow, and prints its
first-byte time, rate and CPU use, and the SHA-1 of its bytes.

Options:
  --provider NEWS   A provider, read from NEWS_ variables (below); repeatable, required
  --file N          The posted file at index N in the NZB (default: the largest)
  --window N        Articles in flight (default: 32)
  --mib N           Stops after N MiB (default: the whole file)
  --out PATH        Writes the bytes to PATH
  --no-sha1         Skips hashing the bytes
  --zeros           Writes articles no provider has as zeros, rather than stopping
";

pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut path = None;
    let mut providers = Vec::new();
    let (mut file, mut window, mut mib, mut out) = (None, 32usize, None, None);
    let mut hash = true;
    let mut zeros = false;
    let mut args = Args::new(args);
    while let Some(arg) = args.next() {
        match arg {
            "--provider" => super::add_provider(&mut args, &mut providers)?,
            "--file" => file = Some(args.parse::<usize>(arg)?),
            "--window" => window = args.parse(arg)?,
            "--mib" => mib = Some(args.parse::<u64>(arg)? << 20),
            "--out" => out = Some(args.value(arg)?.to_string()),
            "--no-sha1" => hash = false,
            "--zeros" => zeros = true,
            other => path = Some(operand(other)?),
        }
    }
    let path = super::nzb(path, &providers)?;
    let mut out = out.map(std::fs::File::create).transpose()?;
    let nzb = Nzb::parse(&std::fs::read(&path)?)?;
    let index = match file {
        Some(i) => i,
        None => (0..nzb.files.len())
            .max_by_key(|&i| nzb.files[i].encoded_size)
            .ok_or("no files")?,
    };
    let target = nzb.files.get(index).ok_or("no such file")?;
    let segments: Vec<_> = nzb.segments_of(target).collect();
    println!(
        "{}: file {index} {:?}, {} articles, {:.1} MiB declared",
        nzb.hash,
        target.name.as_deref().unwrap_or("?"),
        segments.len(),
        target.encoded_size as f64 / (1 << 20) as f64
    );

    let before = crate::usage::now();
    let start = Instant::now();
    let engine = super::start(providers)?;
    let request = |i: usize| Request {
        id: segments[i].id.to_string(),
        part: segments[i].number,
        begin: None,
        bytes: segments[i].bytes,
        priority: Priority::High,
        release: Some(nzb.hash),
        keep: Keep::All,
        cache: false,
    };
    let mut pending = VecDeque::new();
    let mut next = 0;
    let (mut bytes, mut first, mut sha) = (0u64, None, Sha1::new());
    // An article's decoded length, and the file's, from those that arrive.
    let (mut part, mut total) = (None, None);
    let mut lost = Vec::new();
    let mut index = 0;
    while next < segments.len() || !pending.is_empty() {
        while next < segments.len() && pending.len() < window {
            pending.push_back(engine.fetch(request(next)));
            next += 1;
        }
        let mut fetching = pending.pop_front().expect("in flight");
        index += 1;
        let article = match fetching.wait(WAIT) {
            Ok(article) => article,
            Err(usenet_engine::Error::Fetch(e)) if zeros && e.is_definitive() => {
                lost.push(index - 1);
                let len = match (index == segments.len(), part, total) {
                    (true, _, Some(total)) => total - bytes,
                    (false, Some(part), _) => part,
                    _ => return Err(format!("article {} is gone and its length unknown", index - 1).into()),
                };
                let gap = vec![0u8; len as usize];
                bytes += len;
                sha.update(&gap);
                if let Some(out) = &mut out {
                    out.write_all(&gap)?;
                }
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        if index < segments.len() {
            part.get_or_insert(article.data.len() as u64);
        }
        total = total.or(article.begin.size);
        first.get_or_insert(start.elapsed());
        let room = mib.map_or(u64::MAX, |m| m - bytes) as usize;
        let data = &article.data[..article.data.len().min(room)];
        bytes += data.len() as u64;
        if hash {
            sha.update(data);
        }
        if let Some(out) = &mut out {
            out.write_all(data)?;
        }
        if mib.is_some_and(|m| bytes >= m) || crate::signals::stopping() {
            break;
        }
    }
    let took = start.elapsed();
    if !lost.is_empty() {
        println!("lost articles, written as zeros: {lost:?}");
    }
    let after = crate::usage::now();
    let digest: String = sha.finalize().iter().map(|b| format!("{b:02x}")).collect();
    println!(
        "first byte {} ms, {:.1} MiB in {:.2} s = {:.1} MiB/s, sha1 {digest}",
        first.unwrap_or_default().as_millis(),
        bytes as f64 / (1 << 20) as f64,
        took.as_secs_f64(),
        bytes as f64 / (1 << 20) as f64 / took.as_secs_f64()
    );
    if let (Some(before), Some(after)) = (before, after) {
        let cpu = after.cpu_ms() - before.cpu_ms();
        println!(
            "cpu {cpu} ms = {:.2} CPU-s/GiB | {after}",
            cpu as f64 / 1000.0 / (bytes as f64 / (1u64 << 30) as f64)
        );
    }
    let (status, caching) = engine.status()?;
    for p in status {
        println!("{}: {:?}", p.id, p.counters);
    }
    println!("{caching:?}");
    println!(
        "memory: {:.1} MiB held, {:.1} MiB mapped",
        engine.memory().held() as f64 / (1 << 20) as f64,
        engine.memory().mapped() as f64 / (1 << 20) as f64
    );
    Ok(())
}
