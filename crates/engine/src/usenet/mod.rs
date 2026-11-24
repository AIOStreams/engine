mod fetch;
mod import;
mod stream;

use std::error::Error;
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
