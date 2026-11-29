mod logger;
mod serve;
mod signals;
mod torrent;
mod usage;
mod usenet;

use net::{Bind, Proxy, Route, WireGuard};
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex, Weak};

/// `ENGINE_STATE`: where an engine keeps what it learns between runs, in a folder of its own.
fn state(engine: &str) -> Option<PathBuf> {
    std::env::var_os("ENGINE_STATE").map(|s| PathBuf::from(s).join(engine))
}

static ROUTES: Mutex<Vec<(String, Weak<Route>)>> = Mutex::new(Vec::new());

/// How an engine's traffic leaves: its own `ENGINE_<ENGINE>_BIND`, `_PROXY` and
/// `_WIREGUARD` (a WireGuard `.conf` file) when any is set, else the shared `ENGINE_BIND`,
/// `ENGINE_PROXY` and `ENGINE_WIREGUARD`. Engines set up alike share one route, and so
/// one tunnel, as a WireGuard key can only be connected once.
fn route(engine: &str) -> io::Result<Arc<Route>> {
    let (prefix, key, [bind, proxy, wireguard]) = route_settings(engine);
    let mut routes = ROUTES.lock().unwrap_or_else(|e| e.into_inner());
    routes.retain(|(_, route)| route.strong_count() > 0);
    if let Some(route) = routes
        .iter()
        .find(|(k, _)| *k == key)
        .and_then(|(_, r)| r.upgrade())
    {
        return Ok(route);
    }
    let bind = bind.map(|b| Bind::parse(&b));
    let route = Arc::new(match (proxy, wireguard) {
        (Some(_), Some(_)) => {
            let why = format!("{prefix}PROXY and {prefix}WIREGUARD can't both be set");
            return Err(io::Error::new(io::ErrorKind::InvalidInput, why));
        }
        (_, Some(path)) => {
            let text = std::fs::read_to_string(&path)?;
            let config = WireGuard::parse(&text)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{path}: {e}")))?;
            Route::wireguard(config, bind)?
        }
        (proxy, None) => Route::new(bind, proxy.and_then(|p| Proxy::parse(&p)))?,
    });
    routes.push((key, Arc::downgrade(&route)));
    Ok(route)
}

/// The route the engine uses now, without starting one.
fn running_route(engine: &str) -> Option<Arc<Route>> {
    let (_, key, _) = route_settings(engine);
    let routes = ROUTES.lock().unwrap_or_else(|e| e.into_inner());
    routes.iter().find(|(k, _)| *k == key).and_then(|(_, r)| r.upgrade())
}

/// The variables' prefix, a key alike routes share, and the bind, proxy and WireGuard file.
fn route_settings(engine: &str) -> (String, String, [Option<String>; 3]) {
    let own = ["BIND", "PROXY", "WIREGUARD"]
        .iter()
        .any(|n| std::env::var_os(format!("ENGINE_{engine}_{n}")).is_some());
    let prefix = if own {
        format!("ENGINE_{engine}_")
    } else {
        "ENGINE_".into()
    };
    let var = |name: &str| std::env::var(format!("{prefix}{name}")).ok();
    let settings = [var("BIND"), var("PROXY"), var("WIREGUARD")];
    let key = format!("{settings:?}");
    (prefix, key, settings)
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
        Some("usenet") => usenet::run(&args[1..]),
        _ => {
            eprintln!(
                "usage: aiostreams-engine serve [--listen ADDR]\n{}\n{}",
                torrent::USAGE,
                usenet::USAGE
            );
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("aiostreams-engine: {e}");
            ExitCode::FAILURE
        }
    }
}
