//! An NNTP server for tests and benchmarks. `serve` answers from a store of article bodies,
//! optionally filling it from a real provider, with the latency, bandwidth, limits and
//! faults asked for; `post` yEnc-encodes local files into a store and writes their NZB;
//! `probe` measures a real provider, to shape a replay like it.

mod faults;
pub mod post;
pub mod probe;
pub mod serve;
mod shaper;
mod store;
mod tls;
mod upstream;
mod yenc;

use std::path::PathBuf;

pub const USAGE: &str = "usage:
  nntp-server serve --store <dir> [--listen 127.0.0.1:1119] [--tls] [--quiet] [--log <file>]
      [--user <name> --pass <password>] [--max-conns <n>]
      [--latency <ms>] [--miss-latency <ms>] [--jitter <ms>]
      [--rate <size/s per connection>] [--total-rate <size/s>]
      [--missing <fraction>] [--missing-ids <file>] [--stat-lies] [--corrupt <fraction>]
      [--stall <fraction> --stall-ms <ms>] [--drop <fraction>]
      [--upstream-env <PREFIX>]   record misses from the provider in PREFIX_HOST, _PORT,
                                  _TLS, _USER, _PASS and _CONNS
      [--presume-present]         answer STAT for articles the store doesn't hold with 223
  nntp-server post <file>... --store <dir> --nzb <out.nzb> [--part <size>] [--group <name>]
  nntp-server probe --upstream-env <PREFIX> --nzb <file.nzb> [--conns 20] [--seconds 20]";

/// Flags as `--name value` pairs (a bare flag maps to an empty value) plus positionals.
pub struct Args {
    flags: Vec<(String, String)>,
    pub files: Vec<PathBuf>,
}

impl Args {
    pub fn parse<S: AsRef<str>>(args: &[S]) -> Result<Args, String> {
        const BARE: [&str; 5] = ["--tls", "--stat-lies", "--presume-present", "--help", "--quiet"];
        let mut flags = Vec::new();
        let mut files = Vec::new();
        let mut it = args.iter().map(AsRef::as_ref);
        while let Some(arg) = it.next() {
            if arg == "--help" {
                return Err(USAGE.into());
            }
            if let Some(name) = arg.strip_prefix("--") {
                let value = if BARE.contains(&arg) {
                    String::new()
                } else {
                    it.next().ok_or(format!("{arg} needs a value"))?.to_string()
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
