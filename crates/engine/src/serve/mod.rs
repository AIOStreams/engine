mod api;
mod channel;
mod handoff;
mod streams;
mod usenet;

use crate::signals;
use api::Api;
use std::error::Error;
use std::io::{self, BufRead};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Weak};
use std::thread;
use std::time::{Duration, Instant};
use stream::Server;
use torrent_engine::Engine;
use torrent_engine::torrent::{Event, Profile};

const SWEEP_EVERY: Duration = Duration::from_secs(5);

/// Runs the engines for the process that started this one. Its token for requests
/// arrives as the first line on stdin and the address goes to stdout as
/// `listening <address>`; stdin closing means that process is gone. Started with Node's
/// IPC channel, it also answers the sockets handed over on it and reports there. The
/// usenet engine starts with the first configuration pushed; `--no-torrent` leaves the
/// torrent engine off.
pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let mut listen: SocketAddr = "127.0.0.1:0".parse()?;
    let mut torrents = true;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--listen" => listen = it.next().ok_or("--listen needs a value")?.parse()?,
            "--no-torrent" => torrents = false,
            other => return Err(format!("unknown option {other}").into()),
        }
    }
    let mut token = String::new();
    io::stdin().lock().read_line(&mut token)?;
    let token = token.trim().to_string();
    if token.is_empty() {
        return Err("no token on stdin".into());
    }

    let engine = match torrents {
        true => {
            let downloads = std::env::var_os("ENGINE_TORRENT_DOWNLOADS").map(PathBuf::from);
            Some(Arc::new(crate::torrent::start(Profile::Server, downloads)?))
        }
        false => None,
    };
    let api = Arc::new(Api::new(engine.as_ref().map(Arc::downgrade), token));
    let server = Server::bind_with(listen, Some(api.clone()))?;
    if let Some(channel) = channel::Channel::from_env()? {
        let parent = handoff::start(channel, api.clone())?;
        api.usenet.notify_with(Arc::new(move |message| parent.send(&message)));
    }
    println!("listening {}", server.addr());

    let parent_gone = Arc::new(AtomicBool::new(false));
    thread::Builder::new().name("engine-stdin".into()).spawn({
        let parent_gone = parent_gone.clone();
        move || {
            let _ = io::copy(&mut io::stdin().lock(), &mut io::sink());
            parent_gone.store(true, Ordering::SeqCst);
        }
    })?;
    if let Some(engine) = &engine {
        thread::Builder::new().name("torrent-events".into()).spawn({
            let (engine, api) = (Arc::downgrade(engine), api.clone());
            move || watch(engine, &api)
        })?;
    }

    let mut swept = Instant::now();
    while !signals::stopping() && !parent_gone.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(250));
        if swept.elapsed() >= SWEEP_EVERY {
            swept = Instant::now();
            api.streams.sweep();
            api.usenet.streams.sweep();
        }
    }
    drop(server);
    api.streams.clear();
    api.usenet.stop();
    drop(engine);
    Ok(())
}

/// Wakes requests waiting for metadata, and drains what else the engine reports.
fn watch(engine: Weak<Engine>, api: &Api) {
    while let Some(engine) = engine.upgrade() {
        let event = engine.events().recv_timeout(Duration::from_secs(1));
        drop(engine);
        match event {
            Ok(Event::Metadata { .. }) => api.metadata_arrived(),
            Ok(Event::Completed { torrent }) => log::info!("torrent {torrent} complete"),
            Ok(_) | Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
    }
}
