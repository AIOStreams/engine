//! `nntp-server serve`: answers NNTP from a store of article bodies, optionally filling it
//! from a real provider, with the latency, bandwidth, limits and faults a test asks for.
//! `nntp-server post`: yEnc-encodes local files into that store and writes their NZB.
//! `nntp-server probe`: measures a real provider, to shape a replay like it.

mod faults;
mod post;
mod probe;
mod serve;
mod shaper;
mod store;
mod tls;
mod upstream;
mod yenc;

use std::path::PathBuf;
use std::process::ExitCode;

const USAGE: &str = "usage:
  nntp-server serve --store <dir> [--listen 127.0.0.1:1119] [--tls]
      [--user <name> --pass <password>] [--max-conns <n>]
      [--latency <ms>] [--miss-latency <ms>] [--jitter <ms>]
      [--rate <size/s per connection>] [--total-rate <size/s>]
      [--missing <fraction>] [--missing-ids <file>] [--stat-lies] [--corrupt <fraction>]
      [--stall <fraction> --stall-ms <ms>] [--drop <fraction>]
      [--upstream-env <PREFIX>]   record misses from the provider in PREFIX_HOST, _PORT,
                                  _TLS, _USER, _PASS and _CONNS
  nntp-server post <file>... --store <dir> --nzb <out.nzb> [--part <size>] [--group <name>]
  nntp-server probe --upstream-env <PREFIX> --nzb <file.nzb> [--conns 20] [--seconds 20]";

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let command = args.next();
    let rest: Vec<String> = args.collect();
    let result = match command.as_deref() {
        Some("serve") => Args::parse(&rest).and_then(|a| serve::run(&a)),
        Some("post") => Args::parse(&rest).and_then(|a| post::run(&a)),
        Some("probe") => Args::parse(&rest).and_then(|a| probe::run(&a)),
        _ => Err(USAGE.into()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

/// Flags as `--name value` pairs (a bare flag maps to an empty value) plus positionals.
pub struct Args {
    flags: Vec<(String, String)>,
    pub files: Vec<PathBuf>,
}

impl Args {
    fn parse(args: &[String]) -> Result<Args, String> {
        const BARE: [&str; 3] = ["--tls", "--stat-lies", "--help"];
        let mut flags = Vec::new();
        let mut files = Vec::new();
        let mut it = args.iter();
        while let Some(arg) = it.next() {
            if arg == "--help" {
                return Err(USAGE.into());
            }
            if let Some(name) = arg.strip_prefix("--") {
                let value = if BARE.contains(&arg.as_str()) {
                    String::new()
                } else {
                    it.next().ok_or(format!("{arg} needs a value"))?.clone()
                };
                flags.push((name.to_string(), value));
            } else {
                files.push(PathBuf::from(arg));
            }
        }
        Ok(Args { flags, files })
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.flags
            .iter()
            .rev()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    pub fn has(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    pub fn number<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T, String> {
        match self.get(name) {
            Some(v) => v.parse().map_err(|_| format!("--{name}: bad number {v}")),
            None => Ok(default),
        }
    }

    pub fn size(&self, name: &str) -> Result<Option<u64>, String> {
        self.get(name)
            .map(|v| parse_size(v).ok_or(format!("--{name}: bad size {v}")))
            .transpose()
    }

    pub fn required(&self, name: &str) -> Result<&str, String> {
        self.get(name)
            .ok_or(format!("--{name} is required\n{USAGE}"))
    }
}

/// A size such as `750K`, `20M` or `1G`; a bare number is bytes.
fn parse_size(text: &str) -> Option<u64> {
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(split);
    let shift = match unit.to_ascii_uppercase().as_str() {
        "" => 0,
        "K" => 10,
        "M" => 20,
        "G" => 30,
        _ => return None,
    };
    number.parse::<u64>().ok()?.checked_mul(1 << shift)
}
