//! The keys RAR 4, RAR 5 and 7z derive from a password, and AES-CBC decryption.

use super::Stop;
use aes::cipher::{BlockCipherDecrypt, KeyInit};
use hmac::{Hmac, Mac};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::cell::RefCell;

/// unrar keys on at most this many characters of a password, in every RAR version.
const RAR_PASSWORD_CHARS: usize = 127;
/// unrar's own password limit, applied to 7z too.
const MAX_PASSWORD_CHARS: usize = 512;
/// The largest KDF exponents the formats allow; more would only burn CPU.
const RAR5_MAX_KDF: u8 = 24;
const SEVENZIP_MAX_CYCLES: u8 = 24;
const RAR4_ROUNDS: u32 = 0x40000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rar5Keys {
    pub key: [u8; 32],
    /// What a record's password check must equal.
    pub check: [u8; 12],
}

/// Derived keys by what they were derived from: salt and KDF strength.
type Derived<S, K> = RefCell<Vec<(S, K)>>;

/// A password and the keys derived from it so far: an archive reuses one salt across
/// its volumes, and each derivation costs milliseconds.
#[derive(Debug, Default)]
pub struct Keys {
    password: Option<String>,
    rar5: Derived<(Vec<u8>, u8), Rar5Keys>,
    rar4: Derived<[u8; 8], ([u8; 16], [u8; 16])>,
    sevenzip: Derived<(Vec<u8>, u8), [u8; 32]>,
}

impl Keys {
    pub fn new(password: Option<&str>) -> Keys {
        Keys {
            password: password.filter(|p| !p.is_empty()).map(str::to_string),
            ..Keys::default()
        }
    }

    pub fn password(&self) -> Option<&str> {
        self.password.as_deref()
    }

    pub fn rar5(&self, salt: &[u8], kdf_log2: u8) -> Result<Rar5Keys, Stop> {
        let password = self.password.as_deref().ok_or(Stop::Encrypted)?;
        if kdf_log2 > RAR5_MAX_KDF {
            return Err(Stop::BadPassword);
        }
        let salt = &salt[..salt.len().min(64)];
        cached(&self.rar5, (salt.to_vec(), kdf_log2), || Ok(rar5_keys(&rar_password(password), salt, kdf_log2)))
    }

    /// The key and IV for a RAR 4 salt.
    pub fn rar4(&self, salt: &[u8; 8]) -> Result<([u8; 16], [u8; 16]), Stop> {
        let password = self.password.as_deref().ok_or(Stop::Encrypted)?;
        cached(&self.rar4, *salt, || Ok(rar4_key_iv(&rar_password(password), salt)))
    }

    pub fn sevenzip(&self, salt: &[u8], cycles: u8) -> Result<[u8; 32], Stop> {
        let password = self.password.as_deref().ok_or(Stop::Encrypted)?;
        if password.chars().count() > MAX_PASSWORD_CHARS {
            return Err(Stop::BadPassword);
        }
        cached(&self.sevenzip, (salt.to_vec(), cycles), || sevenzip_key(password, cycles, salt))
    }
}

/// A key derived before from the same source, else derived now and kept (the last 16).
fn cached<S: PartialEq, K: Copy>(cache: &Derived<S, K>, source: S, derive: impl FnOnce() -> Result<K, Stop>) -> Result<K, Stop> {
    if let Some((_, key)) = cache.borrow().iter().find(|(s, _)| *s == source) {
        return Ok(*key);
    }
    let key = derive()?;
    let mut cache = cache.borrow_mut();
    if cache.len() >= 16 {
        cache.remove(0);
    }
    cache.push((source, key));
    Ok(key)
}

fn rar_password(password: &str) -> String {
    let mut units = 0;
    let mut out = String::new();
    for c in password.chars() {
        units += c.len_utf16();
        if units > RAR_PASSWORD_CHARS {
            break;
        }
        out.push(c);
    }
    out
}

/// PBKDF2-HMAC-SHA256 over one block, read at `2^n` iterations for the key and 32 more
/// for the password check (16 more is a checksum key, unused here).
fn rar5_keys(password: &str, salt: &[u8], kdf_log2: u8) -> Rar5Keys {
    let mac = Hmac::<Sha256>::new_from_slice(password.as_bytes()).expect("any key length");
    let mut first = mac.clone();
    first.update(salt);
    first.update(&1u32.to_be_bytes());
    let mut u: [u8; 32] = first.finalize().into_bytes().into();
    let mut sum = u;
    let iterations = 1u32 << kdf_log2;
    let mut key = [0u8; 32];
    for i in 1..iterations + 32 {
        if i == iterations {
            key = sum;
        }
        let mut next = mac.clone();
        next.update(&u);
        u = next.finalize().into_bytes().into();
        for (s, b) in sum.iter_mut().zip(u) {
            *s ^= b;
        }
    }
    // Bytes 8.. fold into the first 8, then 4 bytes of the fold's SHA-256 follow.
    let mut fold = [0u8; 8];
    fold.copy_from_slice(&sum[..8]);
    for (i, b) in sum[8..].iter().enumerate() {
        fold[i & 7] ^= b;
    }
    let digest = Sha256::digest(fold);
    let mut check = [0u8; 12];
    check[..8].copy_from_slice(&fold);
    check[8..].copy_from_slice(&digest[..4]);
    Rar5Keys { key, check }
}

/// RAR 4's SHA-1 KDF: one running hash over 0x40000 rounds of the UTF-16LE password, the
/// salt and a 3-byte round counter; the IV takes byte 19 of the digest every 16384 rounds,
/// and the key is the final digest's first 16 bytes with each 32-bit word reversed.
fn rar4_key_iv(password: &str, salt: &[u8; 8]) -> ([u8; 16], [u8; 16]) {
    let mut unit: Vec<u8> = password.encode_utf16().flat_map(u16::to_le_bytes).collect();
    unit.extend_from_slice(salt);
    let counter = unit.len();
    unit.extend_from_slice(&[0; 3]);
    let mut hash = Sha1::new();
    let mut iv = [0u8; 16];
    let interval = RAR4_ROUNDS / 16;
    for round in 0..RAR4_ROUNDS {
        unit[counter..].copy_from_slice(&round.to_le_bytes()[..3]);
        hash.update(&unit);
        let buffered = round as usize * unit.len() % 64;
        if let Some(direct) = unit[..counter].get_mut(64 - buffered..) {
            direct.as_chunks_mut().0.iter_mut().for_each(expand);
        }
        if round % interval == 0 {
            iv[(round / interval) as usize] = hash.clone().finalize()[19];
        }
    }
    let digest = hash.finalize();
    let mut key = [0u8; 16];
    for (word, out) in digest[..16].chunks(4).zip(key.chunks_mut(4)) {
        for (o, b) in out.iter_mut().zip(word.iter().rev()) {
            *o = *b;
        }
    }
    (key, iv)
}

/// Overwrites a block with the last 16 words of its SHA-1 message schedule, as unrar does
/// to each whole block it hashes straight from the password; archives' keys depend on it.
fn expand(block: &mut [u8; 64]) {
    let mut w = [0u32; 16];
    for (word, bytes) in w.iter_mut().zip(block.as_chunks().0) {
        *word = u32::from_be_bytes(*bytes);
    }
    for i in 16..80 {
        w[i % 16] = (w[(i - 3) % 16] ^ w[(i - 8) % 16] ^ w[(i - 14) % 16] ^ w[i % 16]).rotate_left(1);
    }
    for (bytes, word) in block.as_chunks_mut().0.iter_mut().zip(w) {
        *bytes = word.to_le_bytes();
    }
}

/// 7z: SHA-256 over `2^cycles` rounds of salt, UTF-16LE password and a 64-bit counter;
/// `0x3f` copies salt and password into the key instead.
fn sevenzip_key(password: &str, cycles: u8, salt: &[u8]) -> Result<[u8; 32], Stop> {
    let pw: Vec<u8> = password.encode_utf16().flat_map(u16::to_le_bytes).collect();
    let mut key = [0u8; 32];
    if cycles == 0x3f {
        for (k, b) in key.iter_mut().zip(salt.iter().chain(&pw)) {
            *k = *b;
        }
        return Ok(key);
    }
    if cycles > SEVENZIP_MAX_CYCLES {
        return Err(Stop::Bad("7z key cycles out of range"));
    }
    let mut unit = Vec::with_capacity(salt.len() + pw.len() + 8);
    unit.extend_from_slice(salt);
    unit.extend_from_slice(&pw);
    let counter = unit.len();
    unit.extend_from_slice(&[0; 8]);
    let mut hash = Sha256::new();
    for round in 0..1u64 << cycles {
        unit[counter..].copy_from_slice(&round.to_le_bytes());
        hash.update(&unit);
    }
    key.copy_from_slice(&hash.finalize());
    Ok(key)
}

/// AES-CBC decryption in place over whole 16-byte blocks; AES-128 or AES-256 by the key's
/// length. A trailing partial block is left as it is.
pub fn decrypt_cbc(key: &[u8], iv: &[u8; 16], data: &mut [u8]) {
    match key.len() {
        16 => cbc(&aes::Aes128::new_from_slice(key).expect("16-byte key"), iv, data),
        32 => cbc(&aes::Aes256::new_from_slice(key).expect("32-byte key"), iv, data),
        _ => unreachable!("AES keys are 16 or 32 bytes"),
    }
}

fn cbc<C: BlockCipherDecrypt<BlockSize = aes::cipher::consts::U16>>(cipher: &C, iv: &[u8; 16], data: &mut [u8]) {
    let mut prev = *iv;
    for block in data.as_chunks_mut::<16>().0 {
        let this = *block;
        cipher.decrypt_block(block.into());
        for (b, p) in block.iter_mut().zip(prev) {
            *b ^= p;
        }
        prev = this;
    }
}
