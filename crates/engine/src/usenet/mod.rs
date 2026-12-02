pub mod fetch;
pub mod import;
pub mod stream;

use crate::cli::{Args, usage};
use crate::parse_size;
use std::error::Error;
use std::io;
use std::path::PathBuf;
use usenet_engine::usenet::fetch::ProviderConfig;
use usenet_engine::{Engine, Options};

pub const PROVIDERS: &str = "
Providers:
  --provider NEWS reads a provider from variables starting NEWS_, so credentials stay off
  the command line. Give it more than once for several; earlier ones are asked first.
  NEWS_HOST              The server (required)
  NEWS_PORT              Its port (default: 563 with TLS, else 119)
  NEWS_TLS=1             Connects over TLS
  NEWS_SKIP_VERIFY=1     Accepts any certificate
  NEWS_USER, NEWS_PASS   The account
  NEWS_CONNS             Connections (default: 10)
  NEWS_PIPELINE          Commands in flight on each connection (default: 1)
  NEWS_BACKUP=1          Asked only after the other providers
";

pub const ENVIRONMENT: &str = "
Environment:
  ENGINE_STATE=DIR             Where the engine keeps what it learns between runs
  ENGINE_USENET_MEMORY=SIZE    Articles in flight and in memory (default: 256M)
  ENGINE_USENET_DISK=SIZE      Articles kept on disk
  ENGINE_USENET_CACHE=DIR      Their folder (default: cache under ENGINE_STATE)
  A SIZE is bytes, or a number followed by K, M, G or T, such as 20G.
";

/// Adds the provider `--provider` names, after those given before it.
fn add_provider(args: &mut Args, providers: &mut Vec<ProviderConfig>) -> Result<(), Box<dyn Error>> {
    let prefix = args.value("--provider")?;
    providers.push(provider(prefix, providers.len() as i32)?);
    Ok(())
}

/// The NZB file, once a provider was given too.
fn nzb(path: Option<String>, providers: &[ProviderConfig]) -> Result<String, Box<dyn Error>> {
    let path = path.ok_or_else(|| usage("give an NZB file"))?;
    if providers.is_empty() {
        return Err(usage("give a provider with --provider"));
    }
    Ok(path)
}

/// The usenet engine's folders and route from the environment: `ENGINE_STATE`, the route,
/// and `ENGINE_USENET_CACHE` (`cache` in the state folder when not given).
pub fn options() -> io::Result<Options> {
    let state = crate::state("usenet");
    Ok(Options {
        cache: std::env::var_os("ENGINE_USENET_CACHE")
            .map(PathBuf::from)
            .or_else(|| state.as_ref().map(|s| s.join("cache"))),
        route: Some(crate::route("USENET")?),
        state,
        ..Options::default()
    })
}

/// A command's usenet engine: the options above, with `ENGINE_USENET_MEMORY` and `_DISK`.
fn start(providers: Vec<ProviderConfig>) -> Result<Engine, Box<dyn Error>> {
    let var = |name: &str| std::env::var(format!("ENGINE_USENET_{name}")).ok();
    let mut options = options()?;
    if let Some(memory) = var("MEMORY").and_then(|s| parse_size(&s)) {
        options.memory = memory as usize;
    }
    options.fetch.disk_cache = var("DISK").and_then(|s| parse_size(&s)).unwrap_or(0);
    Ok(Engine::start(providers, options)?)
}

/// A provider from `PREFIX_` environment variables.
fn provider(prefix: &str, priority: i32) -> Result<ProviderConfig, Box<dyn Error>> {
    let var = |name: &str| std::env::var(format!("{prefix}_{name}")).ok();
    let flag = |name: &str| var(name).is_some_and(|v| matches!(v.as_str(), "1" | "true" | "yes"));
    let number = |name: &str, default: u32| match var(name) {
        Some(v) => v.parse().map_err(|e| usage(format!("{prefix}_{name}={v}: {e}"))),
        None => Ok(default),
    };
    let host = var("HOST").ok_or_else(|| usage(format!("--provider {prefix} needs {prefix}_HOST set")))?;
    let tls = flag("TLS");
    let port = match var("PORT") {
        Some(v) => v.parse().map_err(|e| usage(format!("{prefix}_PORT={v}: {e}")))?,
        None if tls => 563,
        None => 119,
    };
    Ok(ProviderConfig {
        id: prefix.to_lowercase(),
        name: host.clone(),
        port,
        host,
        tls,
        tls_skip_verify: flag("SKIP_VERIFY"),
        user: var("USER"),
        pass: var("PASS"),
        connections: number("CONNS", 10)? as _,
        priority,
        backup: flag("BACKUP"),
        pipeline: number("PIPELINE", 1)? as _,
    })
}
