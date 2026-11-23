mod download;
mod fetch;
mod logger;
mod scrape;
mod stream;
mod usage;

use aiostreams_torrent_engine::torrent::{Config, Profile, Source};
use aiostreams_torrent_engine::{Bind, Engine, Options, Proxy};
use std::path::PathBuf;
use std::process::ExitCode;

/// The engine every command runs, set up from the environment: `TORRENT_STATE`,
/// `TORRENT_CACHE`, `TORRENT_DISK`, `TORRENT_ENCRYPT`, `TORRENT_LISTEN`, `TORRENT_UTP`,
/// `TORRENT_BIND` and `TORRENT_PROXY`.
fn start_engine(downloads: Option<PathBuf>) -> std::io::Result<Engine> {
    let options = Options {
        downloads,
        state: std::env::var_os("TORRENT_STATE").map(PathBuf::from),
        cache: std::env::var_os("TORRENT_CACHE").map(PathBuf::from),
        bind: std::env::var("TORRENT_BIND").ok().map(|b| Bind::parse(&b)),
        proxy: std::env::var("TORRENT_PROXY")
            .ok()
            .and_then(|p| Proxy::parse(&p)),
    };
    let mut config = Config::new(Profile::Desktop);
    config.disk = std::env::var("TORRENT_DISK")
        .ok()
        .and_then(|s| parse_size(&s))
        .unwrap_or(0);
    config.encrypt_first = std::env::var("TORRENT_ENCRYPT").is_ok_and(|v| v == "first");
    config.listen = std::env::var("TORRENT_LISTEN")
        .ok()
        .and_then(|p| p.parse().ok());
    config.utp_only = std::env::var("TORRENT_UTP").is_ok_and(|v| v == "only");
    Engine::start_with(config, options)
}

/// A `.torrent` file's path, a magnet or an info hash.
fn source(target: &str) -> Result<Source, Box<dyn std::error::Error>> {
    if std::path::Path::new(target).is_file() {
        return Ok(Source::torrent(&std::fs::read(target)?)?);
    }
    Ok(Source::parse(target)?)
}

/// A size such as `512M`, `20G` or `1T`; a bare number is bytes.
fn parse_size(text: &str) -> Option<u64> {
    let text = text.trim();
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(split);
    let shift = match unit.to_ascii_uppercase().as_str() {
        "" => 0,
        "K" => 10,
        "M" => 20,
        "G" => 30,
        "T" => 40,
        _ => return None,
    };
    number.parse::<u64>().ok()?.checked_mul(1 << shift)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    logger::init();
    let result = match args.first().map(String::as_str) {
        Some("fetch") => fetch::run(&args[1..]),
        Some("stream") => stream::run(&args[1..]),
        Some("scrape") => scrape::run(&args[1..]),
        Some("download") => download::run(&args[1..]),
        _ => {
            eprintln!(
                "usage: torrent fetch|stream <info hash | magnet | file.torrent> [--file N | --name NAME] [--source S]... (fetch: [--mib N] [--rate MIB_PER_S] [--status] [--stats] [--again SECS]; stream: [--listen ADDR])
       torrent download <info hash | magnet | file.torrent> [--file N]... [--to DIR] [--source S]...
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
