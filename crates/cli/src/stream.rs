use aiostreams_stream::Server;
use aiostreams_torrent_engine::Engine;
use aiostreams_torrent_engine::torrent::{
    Config, FileChoice, Profile, Source, StreamFile, StreamOptions,
};
use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

/// Serves one file of a torrent over HTTP for a player, printing its address
/// and a status line every few seconds until stopped.
pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut target = None;
    let mut choice = FileChoice::Largest;
    let mut listen: SocketAddr = "127.0.0.1:0".parse()?;
    let mut sources = Vec::new();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--file" => choice = FileChoice::Index(value()?.parse()?),
            "--name" => choice = FileChoice::Name(value()?.clone()),
            "--listen" => listen = value()?.parse()?,
            "--source" => sources.push(value()?.clone()),
            other => target = Some(other.to_string()),
        }
    }
    let target = target.ok_or("which torrent?")?;
    let source = if std::path::Path::new(&target).is_file() {
        Source::torrent(&std::fs::read(&target)?)?
    } else {
        Source::parse(&target)?
    };

    let engine = Engine::start(Config::new(Profile::Desktop))?;
    let hash = engine.add(source.sources(sources))?;
    let stream = Arc::new(engine.open(hash, choice, StreamOptions::default())?);
    let server = Server::bind(listen)?;
    eprintln!("finding the torrent's details...");
    let name = loop {
        match stream.file(Duration::from_secs(60))? {
            StreamFile::Ready { name, .. } => break name,
            StreamFile::Failed(why) => return Err(why.to_string().into()),
            StreamFile::Pending => eprintln!("still waiting for metadata..."),
        }
    };
    let route = server.publish(stream.clone(), &name);
    println!("{}", route.url());
    loop {
        thread::sleep(Duration::from_secs(5));
        let s = engine.stats(hash)?.unwrap_or_default();
        let (at, ahead) = stream.buffered()?.unwrap_or((0, 0));
        eprintln!(
            "at {:.0} MiB, {:.1} MiB ahead | peers {} unchoked {} | {:.1} MiB/s | memory {:.0} MiB",
            at as f64 / 1048576.0,
            ahead as f64 / 1048576.0,
            s.connected,
            s.unchoked,
            s.down_rate / 1048576.0,
            s.memory as f64 / 1048576.0
        );
    }
}
