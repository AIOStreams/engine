use crate::Args;
use sha1::{Digest, Sha1};
use std::collections::HashSet;
use std::time::Duration;

/// Which articles misbehave, picked by message-id so every run (and every engine under
/// test) meets the same ones.
pub struct Faults {
    missing: f64,
    missing_ids: HashSet<String>,
    /// STAT answers 223 for articles BODY answers 430 for, as some gateways do.
    pub stat_lies: bool,
    corrupt: f64,
    stall: f64,
    pub stall_for: Duration,
    drop: f64,
}

/// What a BODY of one article does on its way out.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    Whole,
    /// One data byte flipped, so its CRC fails.
    Corrupt,
    /// Half the body, then silence for `stall_for`, then the rest.
    Stall,
    /// Half the body, then the connection closes.
    Drop,
}

impl Faults {
    pub fn from_args(args: &Args) -> Result<Faults, String> {
        let missing_ids = match args.get("missing-ids") {
            Some(path) => std::fs::read_to_string(path)
                .map_err(|e| format!("{path}: {e}"))?
                .lines()
                .map(|l| {
                    l.trim()
                        .trim_start_matches('<')
                        .trim_end_matches('>')
                        .to_string()
                })
                .filter(|l| !l.is_empty())
                .collect(),
            None => HashSet::new(),
        };
        Ok(Faults {
            missing: args.number("missing", 0.0)?,
            missing_ids,
            stat_lies: args.has("stat-lies"),
            corrupt: args.number("corrupt", 0.0)?,
            stall: args.number("stall", 0.0)?,
            stall_for: Duration::from_millis(args.number("stall-ms", 35_000)?),
            drop: args.number("drop", 0.0)?,
        })
    }

    pub fn is_missing(&self, id: &str) -> bool {
        self.missing_ids.contains(id) || picked(id, b'm', self.missing)
    }

    pub fn delivery(&self, id: &str) -> Delivery {
        if picked(id, b'c', self.corrupt) {
            Delivery::Corrupt
        } else if picked(id, b's', self.stall) {
            Delivery::Stall
        } else if picked(id, b'd', self.drop) {
            Delivery::Drop
        } else {
            Delivery::Whole
        }
    }
}

fn picked(id: &str, salt: u8, fraction: f64) -> bool {
    if fraction <= 0.0 {
        return false;
    }
    let hash = Sha1::new().chain_update([salt]).chain_update(id).finalize();
    let n = u64::from_le_bytes(hash[..8].try_into().expect("8 bytes"));
    (n as f64 / u64::MAX as f64) < fraction
}
