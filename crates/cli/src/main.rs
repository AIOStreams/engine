mod fetch;
mod logger;
mod scrape;
mod stream;
mod usage;

use aiostreams_torrent_engine::torrent::{Config, Profile};
use aiostreams_torrent_engine::{Bind, Engine, Options, Proxy};
use std::path::PathBuf;
use std::process::ExitCode;

/// The engine every command runs, set up from the environment: `TORRENT_STATE`,
/// `TORRENT_ENCRYPT`, `TORRENT_LISTEN`, `TORRENT_UTP`, `TORRENT_BIND` and `TORRENT_PROXY`.
fn start_engine() -> std::io::Result<Engine> {
    let options = Options {
        state: std::env::var_os("TORRENT_STATE").map(PathBuf::from),
        bind: std::env::var("TORRENT_BIND").ok().map(|b| Bind::parse(&b)),
        proxy: std::env::var("TORRENT_PROXY")
            .ok()
            .and_then(|p| Proxy::parse(&p)),
    };
    let mut config = Config::new(Profile::Desktop);
    config.encrypt_first = std::env::var("TORRENT_ENCRYPT").is_ok_and(|v| v == "first");
    config.listen = std::env::var("TORRENT_LISTEN")
        .ok()
        .and_then(|p| p.parse().ok());
    config.utp_only = std::env::var("TORRENT_UTP").is_ok_and(|v| v == "only");
    Engine::start_with(config, options)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    logger::init();
    let result = match args.first().map(String::as_str) {
        Some("fetch") => fetch::run(&args[1..]),
        Some("stream") => stream::run(&args[1..]),
        Some("scrape") => scrape::run(&args[1..]),
        _ => {
            eprintln!(
                "usage: torrent fetch|stream <info hash | magnet | file.torrent> [--file N | --name NAME] [--source S]... (fetch: [--mib N] [--rate MIB_PER_S] [--status] [--stats]; stream: [--listen ADDR])
       torrent scrape <info hash | magnet>... [--source S]..."
            );
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("torrent: {e}");
            ExitCode::FAILURE
        }
    }
}
