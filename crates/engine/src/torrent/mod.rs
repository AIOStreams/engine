mod download;
mod fetch;
mod scrape;
mod stream;

use crate::parse_size;
use std::error::Error;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use torrent_engine::torrent::{Config, Profile, Source};
use torrent_engine::{Engine, Options, load_blocklist};

pub const USAGE: &str = "       aiostreams-engine torrent fetch|stream <info hash | magnet | file.torrent> [--file N | --name NAME] [--source S]... (fetch: [--mib N] [--rate MIB_PER_S] [--status] [--stats] [--again SECS]; stream: [--listen ADDR])
       aiostreams-engine torrent download <info hash | magnet | file.torrent> [--file N]... [--to DIR] [--source S]...
       aiostreams-engine torrent scrape <info hash | magnet>... [--source S]...";

pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    match args.first().map(String::as_str) {
        Some("fetch") => fetch::run(&args[1..]),
        Some("stream") => stream::run(&args[1..]),
        Some("scrape") => scrape::run(&args[1..]),
        Some("download") => download::run(&args[1..]),
        _ => Err(format!("usage:\n{USAGE}").into()),
    }
}

/// The torrent engine's options from the environment: `ENGINE_STATE`, the route, and
/// `ENGINE_TORRENT_CACHE` and `_DOWNLOADS` (where kept torrents' files go).
pub fn options() -> io::Result<Options> {
    let var = |name: &str| std::env::var(format!("ENGINE_TORRENT_{name}")).ok();
    Ok(Options {
        downloads: var("DOWNLOADS").map(PathBuf::from),
        map_port: false,
        state: crate::state("torrent"),
        cache: var("CACHE").map(PathBuf::from),
        route: Some(crate::route("TORRENT")?),
    })
}

/// A command's torrent engine, set up from the environment: the options above, kept
/// files going to `downloads`, and `ENGINE_TORRENT_` followed by `DISK`, `MEMORY`,
/// `UPLOAD` (a size a second, or `unlimited`), `SEED_RATIO`, `SEED_TIME` (seconds),
/// `SEED_CACHED=1`, `ENCRYPT`, `LISTEN`, `UTP`, `MAP_PORT=1` and `BLOCKLIST` (a file
/// or address).
pub fn start(profile: Profile, downloads: Option<PathBuf>) -> io::Result<Engine> {
    let var = |name: &str| std::env::var(format!("ENGINE_TORRENT_{name}")).ok();
    let options = Options {
        downloads,
        map_port: var("MAP_PORT").is_some_and(|v| v == "1"),
        ..options()?
    };
    let mut config = Config::new(profile);
    config.disk = var("DISK").and_then(|s| parse_size(&s)).unwrap_or(0);
    if let Some(memory) = var("MEMORY").and_then(|s| parse_size(&s)) {
        config.memory = memory;
    }
    if let Some(rate) = var("UPLOAD") {
        config.upload_rate = match rate.as_str() {
            "unlimited" => u64::MAX,
            rate => parse_size(rate).unwrap_or(config.upload_rate),
        };
    }
    config.seed_ratio = var("SEED_RATIO")
        .and_then(|r| r.parse().ok())
        .unwrap_or(0.0);
    config.seed_time = var("SEED_TIME")
        .and_then(|s| s.parse().ok())
        .map_or(Duration::ZERO, Duration::from_secs);
    config.seed_cached = var("SEED_CACHED").is_some_and(|v| v == "1");
    config.encrypt_first = var("ENCRYPT").is_some_and(|v| v == "first");
    config.listen = var("LISTEN").and_then(|p| p.parse().ok());
    config.utp_only = var("UTP").is_some_and(|v| v == "only");
    if let Some(from) = var("BLOCKLIST") {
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
fn source(target: &str) -> Result<Source, Box<dyn Error>> {
    if std::path::Path::new(target).is_file() {
        return Ok(Source::torrent(&std::fs::read(target)?)?);
    }
    Ok(Source::parse(target)?)
}
