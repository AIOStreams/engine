mod logger;
mod serve;
mod signals;
mod torrent;
mod usage;

use net::{Bind, Proxy, Route};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

/// `ENGINE_STATE`: where an engine keeps what it learns between runs, in a folder of its own.
fn state(engine: &str) -> Option<PathBuf> {
    std::env::var_os("ENGINE_STATE").map(|s| PathBuf::from(s).join(engine))
}

/// `ENGINE_BIND` and `ENGINE_PROXY`: how all traffic leaves.
fn route() -> std::io::Result<Arc<Route>> {
    let bind = std::env::var("ENGINE_BIND").ok().map(|b| Bind::parse(&b));
    let proxy = std::env::var("ENGINE_PROXY")
        .ok()
        .and_then(|p| Proxy::parse(&p));
    Ok(Arc::new(Route::new(bind, proxy)?))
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
        Some("serve") => serve::run(&args[1..]),
        Some("torrent") => torrent::run(&args[1..]),
        _ => {
            eprintln!("usage: engine serve [--listen ADDR]\n{}", torrent::USAGE);
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("engine: {e}");
            ExitCode::FAILURE
        }
    }
}
