use crate::cli::{Args, operand};
use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use stream::Server;
use usenet_engine::usenet::layout::Layout;
use usenet_engine::usenet::read::Check;
use usenet_engine::usenet::import::Discs;
use usenet_engine::usenet::nzb::Nzb;

pub const HELP: &str = "Usage: aiostreams-engine usenet stream <file.nzb> --provider NEWS... [options]

Imports an NZB and serves its largest playable file over HTTP for a player, printing the
file's address, then its memory every few seconds until stopped.

Options:
  --provider NEWS   A provider, read from NEWS_ variables (below); repeatable, required
  --password P      Opens encrypted archives with this password
  --name PART       The largest playable file whose name contains PART
  --window N        Articles a read keeps in flight (default: 32)
  --listen ADDR     The address to serve on (default: 127.0.0.1 on a free port)
";

pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut path = None;
    let mut providers = Vec::new();
    let mut password = None;
    let mut name = None;
    let mut window = None;
    let mut listen: SocketAddr = "127.0.0.1:0".parse()?;
    let mut args = Args::new(args);
    while let Some(arg) = args.next() {
        match arg {
            "--provider" => super::add_provider(&mut args, &mut providers)?,
            "--password" => password = Some(args.value(arg)?.to_string()),
            "--name" => name = Some(args.value(arg)?.to_string()),
            "--window" => window = Some(args.parse(arg)?),
            "--listen" => listen = args.parse(arg)?,
            other => path = Some(operand(other)?),
        }
    }
    let path = super::nzb(path, &providers)?;
    let nzb = Nzb::parse(&std::fs::read(&path)?)?;
    let engine = super::start(providers)?;
    let (imported, release) = engine.import_release(nzb, password.as_deref(), Discs::default())?;
    eprintln!("imported in {} ms", imported.took.as_millis());

    let mut playable: Vec<(u64, String, Layout, Vec<Check>)> = Vec::new();
    for f in &imported.listing.files {
        if f.inner.is_empty() && f.exact && f.error.is_none() && f.kind.is_media() && f.kind.streamable {
            playable.push((f.size, f.name.clone().unwrap_or_default(), Layout::posted(f.index, f.size), Vec::new()));
        }
        for i in &f.inner {
            if let (true, Some(layout)) = (i.streamable() && i.kind.is_media(), &i.layout) {
                playable.push((i.size, i.path.clone(), layout.clone(), i.checks.clone()));
            }
        }
    }
    let (_, file, layout, checks) = playable
        .into_iter()
        .filter(|(_, file, ..)| name.as_ref().is_none_or(|n| file.contains(n.as_str())))
        .max_by_key(|(size, ..)| *size)
        .ok_or("nothing playable")?;
    let short = file.rsplit(['/', '\\']).next().unwrap_or(&file).to_string();
    if !checks.is_empty() {
        eprintln!("{} volumes placed by the import are checked before they are served", checks.len());
    }
    let mut stream = engine.open(release).stream(short.clone(), layout, checks);
    if let Some(window) = window {
        stream.set_window(window);
    }
    let size = stream.size();
    let server = Server::bind(listen)?;
    let route = server.publish(Arc::new(stream), &short);
    eprintln!("serving {file} ({:.1} MiB)", size as f64 / 1048576.0);
    println!("{}", route.url());
    loop {
        for _ in 0..20 {
            thread::sleep(Duration::from_millis(250));
            if crate::signals::stopping() {
                return Ok(());
            }
        }
        let memory = engine.memory();
        eprintln!("memory {:.0} of {:.0} MiB", memory.held() as f64 / 1048576.0, memory.budget() as f64 / 1048576.0);
    }
}
