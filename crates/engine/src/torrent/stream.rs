use crate::cli::{Args, operand};
use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use stream::Server;
use torrent_engine::torrent::{FileChoice, Profile, StreamFile, StreamOptions};

pub const HELP: &str = "Usage: aiostreams-engine torrent stream <TORRENT> [options]

Serves a file of a torrent over HTTP for a player. It prints the file's address once the
torrent's details are in, then a status line every few seconds until stopped. TORRENT is
an info hash, a magnet or a .torrent file.

Options:
  --file N          The file at index N in the torrent's list, padding files included
                    (default: the largest)
  --name NAME       The file with this name or path
  --source S        Adds a tracker (tracker:<url>) or a peer (peer:<address>); repeatable
  --listen ADDR     The address to serve on (default: 127.0.0.1 on a free port)
";

pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut target = None;
    let mut choice = FileChoice::Largest;
    let mut listen: SocketAddr = "127.0.0.1:0".parse()?;
    let mut sources = Vec::new();
    let mut args = Args::new(args);
    while let Some(arg) = args.next() {
        match arg {
            "--file" => choice = FileChoice::Index(args.parse(arg)?),
            "--name" => choice = FileChoice::Name(args.value(arg)?.to_string()),
            "--listen" => listen = args.parse(arg)?,
            "--source" => sources.push(args.value(arg)?.to_string()),
            other => target = Some(operand(other)?),
        }
    }
    let target = target.ok_or_else(super::no_torrent)?;
    let source = super::source(&target)?;

    let engine = super::start(Profile::Desktop, None)?;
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
        for _ in 0..5 {
            thread::sleep(Duration::from_secs(1));
            if crate::signals::stopping() {
                return Ok(());
            }
        }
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
