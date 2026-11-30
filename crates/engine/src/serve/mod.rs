mod api;
mod channel;
mod files;
mod handoff;
mod route;
mod streams;
mod torrent;
mod usenet;

use crate::cli::{Args, usage};
use crate::signals;
use api::Api;
use std::error::Error;
use std::io::{self, BufRead};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};
use stream::Server;

const SWEEP_EVERY: Duration = Duration::from_secs(5);

pub const HELP: &str = "Usage: aiostreams-engine serve [options]

Runs the engines for the AIOStreams server. It reads a token from the first line of
stdin, prints `listening <address>` once ready, and answers HTTP requests that carry
`Authorization: Bearer <token>`. Each engine starts with the first configuration pushed
to it, and the program stops when stdin closes. Started by Node with an IPC channel, it
also takes the players' connections handed over on it. The requests are listed at
https://github.com/AIOStreams/engine#beside-the-aiostreams-server

Options:
  --listen ADDR     The address to listen on (default: 127.0.0.1 on a free port)

Environment:
  Each engine's settings come in the configuration pushed to it; these come from here.
  ENGINE_STATE=DIR               Where each engine keeps what it learns between runs
  ENGINE_TORRENT_CACHE=DIR       The torrent disk cache's folder (default: under ENGINE_STATE)
  ENGINE_TORRENT_DOWNLOADS=DIR   Where kept torrents are written
  ENGINE_USENET_CACHE=DIR        The article cache's folder (default: under ENGINE_STATE)
";

pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut listen: SocketAddr = "127.0.0.1:0".parse()?;
    let mut args = Args::new(args);
    while let Some(arg) = args.next() {
        match arg {
            "--listen" => listen = args.parse(arg)?,
            other => return Err(usage(format!("no option {other}"))),
        }
    }
    let mut token = String::new();
    io::stdin().lock().read_line(&mut token)?;
    let token = token.trim().to_string();
    if token.is_empty() {
        return Err("no token on stdin".into());
    }

    let api = Arc::new(Api::new(token));
    let server = Server::bind_with(listen, Some(api.clone()))?;
    if let Some(channel) = channel::Channel::from_env()? {
        let parent = handoff::start(channel, api.clone())?;
        api.usenet.notify_with(Arc::new(move |message| parent.send(&message)));
    }
    println!("listening {}", server.addr());
    log::info!("version {} listening on {}", env!("CARGO_PKG_VERSION"), server.addr());

    let parent_gone = Arc::new(AtomicBool::new(false));
    thread::Builder::new().name("engine-stdin".into()).spawn({
        let parent_gone = parent_gone.clone();
        move || {
            let _ = io::copy(&mut io::stdin().lock(), &mut io::sink());
            parent_gone.store(true, Ordering::SeqCst);
        }
    })?;

    let mut swept = Instant::now();
    while !signals::stopping() && !parent_gone.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(250));
        if swept.elapsed() >= SWEEP_EVERY {
            swept = Instant::now();
            api.torrents.sweep();
            api.usenet.sweep();
            api.files.sweep();
        }
    }
    drop(server);
    api.torrents.stop();
    api.usenet.stop();
    api.files.stop();
    Ok(())
}
