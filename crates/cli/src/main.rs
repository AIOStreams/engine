mod download;
mod fetch;
mod logger;
mod scrape;
mod serve;
mod signals;
mod stream;
mod usage;

use aiostreams_torrent_engine::torrent::{Config, Profile, Source};
use aiostreams_torrent_engine::{Bind, Engine, Options, Proxy, load_blocklist};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

/// The engine every command runs, set up from the environment: `TORRENT_STATE`,
/// `TORRENT_CACHE`, `TORRENT_DISK`, `TORRENT_MEMORY`, `TORRENT_UPLOAD` (a size a second, or `unlimited`),
/// `TORRENT_SEED_RATIO`, `TORRENT_SEED_TIME` (seconds), `TORRENT_SEED_CACHED=1`,
/// `TORRENT_ENCRYPT`, `TORRENT_LISTEN`, `TORRENT_UTP`, `TORRENT_MAP_PORT=1`, `TORRENT_BIND`,
/// `TORRENT_PROXY` and `TORRENT_BLOCKLIST` (a file or address).
fn start_engine(profile: Profile, downloads: Option<PathBuf>) -> std::io::Result<Engine> {
    let options = Options {
        downloads,
        map_port: std::env::var("TORRENT_MAP_PORT").is_ok_and(|v| v == "1"),
        state: std::env::var_os("TORRENT_STATE").map(PathBuf::from),
        cache: std::env::var_os("TORRENT_CACHE").map(PathBuf::from),
        bind: std::env::var("TORRENT_BIND").ok().map(|b| Bind::parse(&b)),
        proxy: std::env::var("TORRENT_PROXY")
            .ok()
            .and_then(|p| Proxy::parse(&p)),
    };
    let mut config = Config::new(profile);
    config.disk = std::env::var("TORRENT_DISK")
        .ok()
        .and_then(|s| parse_size(&s))
        .unwrap_or(0);
    if let Some(memory) = std::env::var("TORRENT_MEMORY")
        .ok()
        .and_then(|s| parse_size(&s))
    {
        config.memory = memory;
    }
    if let Ok(rate) = std::env::var("TORRENT_UPLOAD") {
        config.upload_rate = match rate.as_str() {
            "unlimited" => u64::MAX,
            rate => parse_size(rate).unwrap_or(config.upload_rate),
        };
    }
    config.seed_ratio = std::env::var("TORRENT_SEED_RATIO")
        .ok()
        .and_then(|r| r.parse().ok())
        .unwrap_or(0.0);
    config.seed_time = std::env::var("TORRENT_SEED_TIME")
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or(Duration::ZERO, Duration::from_secs);
    config.seed_cached = std::env::var("TORRENT_SEED_CACHED").is_ok_and(|v| v == "1");
    config.encrypt_first = std::env::var("TORRENT_ENCRYPT").is_ok_and(|v| v == "first");
    config.listen = std::env::var("TORRENT_LISTEN")
        .ok()
        .and_then(|p| p.parse().ok());
    config.utp_only = std::env::var("TORRENT_UTP").is_ok_and(|v| v == "only");
    if let Ok(from) = std::env::var("TORRENT_BLOCKLIST") {
        match load_blocklist(&from) {
            Ok(list) => {
                log::info!("blocklist of {} ranges", list.len());
                config.blocklist = Some(Arc::new(list));
            }
            Err(e) => log::warn!("blocklist not loaded from {from}: {e}"),
        }
    }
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
    signals::install();
    let result = match args.first().map(String::as_str) {
        Some("fetch") => fetch::run(&args[1..]),
        Some("stream") => stream::run(&args[1..]),
        Some("scrape") => scrape::run(&args[1..]),
        Some("download") => download::run(&args[1..]),
        Some("serve") => serve::run(&args[1..]),
        _ => {
            eprintln!(
                "usage: torrent fetch|stream <info hash | magnet | file.torrent> [--file N | --name NAME] [--source S]... (fetch: [--mib N] [--rate MIB_PER_S] [--status] [--stats] [--again SECS]; stream: [--listen ADDR])
       torrent download <info hash | magnet | file.torrent> [--file N]... [--to DIR] [--source S]...
       torrent scrape <info hash | magnet>... [--source S]...
       torrent serve [--listen ADDR]"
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
