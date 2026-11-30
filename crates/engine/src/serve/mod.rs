mod api;
mod channel;
mod files;
mod handoff;
mod route;
mod streams;
mod torrent;
mod usenet;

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

/// Runs the engines for the process that started this one. Its token for requests
/// arrives as the first line on stdin and the address goes to stdout as
/// `listening <address>`; stdin closing means that process is gone. Started with Node's
/// IPC channel, it also answers the sockets handed over on it and reports there. Each
/// engine starts with the first configuration pushed to it.
pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut listen: SocketAddr = "127.0.0.1:0".parse()?;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--listen" => listen = it.next().ok_or("--listen needs a value")?.parse()?,
            other => return Err(format!("unknown option {other}").into()),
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
