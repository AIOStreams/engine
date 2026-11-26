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
use usenet_engine::{Engine, Options};

/// Imports an NZB and serves its largest playable file over HTTP, or the one whose name
/// contains `--name`, printing the address until stopped.
pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut path = None;
    let mut providers = Vec::new();
    let mut password = None;
    let mut name = None;
    let mut window = None;
    let mut listen: SocketAddr = "127.0.0.1:0".parse()?;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--provider" => {
                let priority = providers.len() as i32;
                providers.push(super::provider(value()?, priority)?);
            }
            "--password" => password = Some(value()?.clone()),
            "--name" => name = Some(value()?.clone()),
            "--window" => window = Some(value()?.parse()?),
            "--listen" => listen = value()?.parse()?,
            other => path = Some(other.to_string()),
        }
    }
    let path = path.ok_or("which NZB?")?;
    if providers.is_empty() {
        return Err("no --provider".into());
    }
    let nzb = Nzb::parse(&std::fs::read(&path)?)?;
    let engine = Engine::start(providers, Options::default())?;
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
