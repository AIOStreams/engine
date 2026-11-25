mod fetch;
mod import;
mod stream;

use crate::parse_size;
use std::error::Error;
use std::io;
use std::path::PathBuf;
use usenet_engine::Options;
use usenet_engine::usenet::fetch::ProviderConfig;

pub const USAGE: &str = "       engine usenet fetch <file.nzb> --provider PREFIX... [--file N] [--window N] [--mib N] [--out PATH] [--no-sha1]
       engine usenet import <file.nzb> --provider PREFIX... [--password P] [--layout]
       engine usenet stream <file.nzb> --provider PREFIX... [--password P] [--name PART] [--window N] [--listen ADDR]
         PREFIX names environment variables: PREFIX_HOST, _PORT, _TLS, _USER, _PASS, _CONNS,
         _BACKUP, _SKIP_VERIFY and _PIPELINE";

pub fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    match args.first().map(String::as_str) {
        Some("fetch") => fetch::run(&args[1..]),
        Some("import") => import::run(&args[1..]),
        Some("stream") => stream::run(&args[1..]),
        _ => Err(format!("usage:\n{USAGE}").into()),
    }
}

/// `ENGINE_USENET_YENC`: `native` (the default) or `rapidyenc`.
pub fn set_yenc() {
    use usenet_engine::usenet::yenc::{Backend, set_backend};
    match std::env::var("ENGINE_USENET_YENC").as_deref() {
        Ok("rapidyenc") => set_backend(Backend::Rapidyenc),
        Ok("native") | Err(_) => set_backend(Backend::Native),
        Ok(other) => log::warn!("ENGINE_USENET_YENC={other} is neither native nor rapidyenc"),
    }
}

/// The usenet engine's options from the environment: `ENGINE_STATE`, the route, and
/// `ENGINE_USENET_` followed by `MEMORY`, `DISK` (articles kept on disk) and `CACHE`
/// (their folder, `cache` in the state folder when not given).
pub fn options() -> io::Result<Options> {
    let var = |name: &str| std::env::var(format!("ENGINE_USENET_{name}")).ok();
    let state = crate::state("usenet");
    let mut options = Options {
        cache: var("CACHE").map(PathBuf::from).or_else(|| state.as_ref().map(|s| s.join("cache"))),
        route: Some(crate::route("USENET")?),
        state,
        ..Options::default()
    };
    if let Some(memory) = var("MEMORY").and_then(|s| parse_size(&s)) {
        options.memory = memory as usize;
    }
    options.fetch.disk_cache = var("DISK").and_then(|s| parse_size(&s)).unwrap_or(0);
    Ok(options)
}

/// A provider from `PREFIX_` environment variables.
fn provider(prefix: &str, priority: i32) -> Result<ProviderConfig, Box<dyn Error>> {
    let var = |name: &str| std::env::var(format!("{prefix}_{name}")).ok();
    let flag = |name: &str| var(name).is_some_and(|v| matches!(v.as_str(), "1" | "true" | "yes"));
    let host = var("HOST").ok_or(format!("{prefix}_HOST is not set"))?;
    let tls = flag("TLS");
    Ok(ProviderConfig {
        id: prefix.to_lowercase(),
        port: match var("PORT") {
            Some(p) => p.parse()?,
            None if tls => 563,
            None => 119,
        },
        host,
        tls,
        tls_skip_verify: flag("SKIP_VERIFY"),
        user: var("USER"),
        pass: var("PASS"),
        connections: var("CONNS").map(|c| c.parse()).transpose()?.unwrap_or(10),
        priority,
        backup: flag("BACKUP"),
        pipeline: var("PIPELINE").map(|c| c.parse()).transpose()?.unwrap_or(1),
    })
}
