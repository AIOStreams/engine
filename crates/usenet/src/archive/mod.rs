//! Archives posted on usenet: RAR and 7z headers read from whatever bytes are in hand,
//! saying which bytes they still need, and the stored files inside them.

pub mod crypto;
pub mod names;
pub mod rar;
pub mod sevenz;

use crypto::Keys;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// Bytes a parse needs that aren't in hand yet: a range of a posted file, wherever in
/// the layers above it the parse was reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Need {
    pub file: u32,
    pub start: u64,
    pub len: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stop {
    Need(Need),
    /// The bytes can't be fetched: no provider has them, or none could be asked.
    Missing(Need),
    Bad(&'static str),
    /// Headers or files are encrypted and there is no password.
    Encrypted,
    BadPassword,
}

impl From<Need> for Stop {
    fn from(need: Need) -> Stop {
        Stop::Need(need)
    }
}

/// A file's bytes as far as they are in hand.
pub trait Source {
    fn size(&self) -> Option<u64>;
    /// `[start, start + len)`, cut short at the end of the file when its length is known.
    fn read(&self, start: u64, len: u64) -> Result<Cow<'_, [u8]>, Stop>;
}

impl Source for [u8] {
    fn size(&self) -> Option<u64> {
        Some(self.len() as u64)
    }

    fn read(&self, start: u64, len: u64) -> Result<Cow<'_, [u8]>, Stop> {
        let from = (start as usize).min(self.len());
        let to = (start.saturating_add(len) as usize).min(self.len());
        Ok(Cow::Borrowed(&self[from..to]))
    }
}

/// Where a stored file's bytes are: runs of a parent's bytes, in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Run {
    /// The parent's member: a volume of the set.
    pub member: u32,
    pub offset: u64,
    pub len: u64,
    /// Placed by the geometry of the volumes around it, not read from this volume's own
    /// header; checked before its bytes are served.
    pub inferred: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub name: String,
    pub size: u64,
    pub runs: Vec<Run>,
    pub stored: bool,
    pub solid: bool,
    pub encrypted: bool,
    /// What decrypts a stored encrypted file, when the format allows it.
    pub crypt: Option<Crypt>,
    /// Why the import's password can't decrypt it.
    pub locked: Option<Reason>,
    /// Some of its bytes are in volumes that are missing or unreadable.
    pub incomplete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Crypt {
    /// AES-128-CBC with a key and IV derived from the password and this salt.
    Rar4 { salt: [u8; 8] },
    /// AES-256-CBC; the key from PBKDF2 over the password and salt.
    Rar5 { kdf_log2: u8, salt: [u8; 16], iv: [u8; 16], check: Option<[u8; 12]> },
    /// 7z AES-256-CBC over a folder's packed bytes; the file starts `plain_offset` into
    /// the decrypted folder.
    SevenZip { cycles: u8, salt: Vec<u8>, iv: [u8; 16], plain_offset: u64 },
}

impl Crypt {
    /// Fails without a password, or with one the archive shows to be wrong.
    pub(crate) fn check(&self, keys: &Keys) -> Result<(), Stop> {
        keys.password().ok_or(Stop::Encrypted)?;
        if let Crypt::Rar5 { kdf_log2, salt, check: Some(check), .. } = self
            && keys.rar5(salt, *kdf_log2)?.check != *check
        {
            return Err(Stop::BadPassword);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Reason {
    Incomplete,
    Encrypted,
    BadPassword,
    Solid,
    Compressed,
}

impl Reason {
    pub fn as_str(self) -> &'static str {
        match self {
            Reason::Incomplete => "archive_incomplete",
            Reason::Encrypted => "archive_encrypted",
            Reason::BadPassword => "archive_bad_password",
            Reason::Solid => "archive_solid",
            Reason::Compressed => "archive_compressed",
        }
    }
}

impl Entry {
    pub(crate) fn unlock(&mut self, keys: &Keys) {
        self.locked = match self.crypt.as_ref().map(|c| c.check(keys)) {
            None | Some(Ok(())) => None,
            Some(Err(Stop::BadPassword)) => Some(Reason::BadPassword),
            Some(Err(_)) => Some(Reason::Encrypted),
        };
    }

    pub fn reason(&self) -> Option<Reason> {
        if self.incomplete {
            Some(Reason::Incomplete)
        } else if self.solid {
            Some(Reason::Solid)
        } else if !self.stored {
            Some(Reason::Compressed)
        } else if self.encrypted && self.crypt.is_none() {
            Some(Reason::Encrypted)
        } else {
            self.locked
        }
    }

    pub fn packed(&self) -> u64 {
        self.runs.iter().map(|r| r.len).sum()
    }
}
