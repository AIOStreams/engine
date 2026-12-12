//! NNTP for reading articles by message-id: one connection's protocol and TLS, with no I/O.

mod connection;
mod tls;

pub use connection::{Command, Connection, Event, Reply};
pub use tls::client_config;

use regex::Regex;
use std::fmt;
use std::sync::LazyLock;

/// Why a server turned a connection away during its greeting or sign-in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// The account's connection limit; transient.
    Limit(String),
    /// A 502 naming neither a limit nor the credentials.
    Denied(String),
    Credentials(String),
    Other(String),
}

impl Refusal {
    /// Tells a connection limit from bad credentials by the reply, since servers use
    /// 482 and 502 for both (some answer the limit at `AUTHINFO PASS`).
    pub fn classify(code: u16, line: &str, signing_in: bool) -> Refusal {
        static LIMIT: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)too many connection|connection limit|max(?:imum)?[^.]*connection|exceed[^.]*connection|too many[^.]*stream").unwrap()
        });
        static CREDENTIALS: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)invalid\s+(?:user|username|login|password|credential)s?|bad\s+(?:user|username|password|credential)s?|incorrect\s+(?:user|username|password)|wrong\s+(?:user|username|password)|authenticat(?:ion|e)\s+(?:failed|rejected|invalid)|auth(?:entication)?\s+failure").unwrap()
        });
        let line = line.to_string();
        if LIMIT.is_match(&line) {
            return Refusal::Limit(line);
        }
        if !CREDENTIALS.is_match(&line) {
            match code {
                482 => return Refusal::Limit(line),
                502 => return Refusal::Denied(line),
                _ => {}
            }
        }
        if signing_in {
            Refusal::Credentials(line)
        } else {
            Refusal::Other(line)
        }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refusal::Limit(line) => write!(f, "connection limit: {line}"),
            Refusal::Denied(line) => write!(f, "access denied: {line}"),
            Refusal::Credentials(line) => write!(f, "sign-in refused: {line}"),
            Refusal::Other(line) => write!(f, "refused: {line}"),
        }
    }
}

/// The three-digit code starting a reply line.
fn code(line: &[u8]) -> Option<u16> {
    let digits = line.get(..3)?;
    if !digits.iter().all(u8::is_ascii_digit) || line.get(3).is_some_and(|&b| b != b' ' && b != b'\r') {
        return None;
    }
    Some(digits.iter().fold(0, |n, &d| n * 10 + (d - b'0') as u16))
}

fn text(line: &[u8]) -> String {
    String::from_utf8_lossy(line).trim_end().to_string()
}
