//! The whitepaper's primitives: HASH, MAC, HMAC, KDF and AEAD, over BLAKE2s and
//! ChaCha20-Poly1305.

use blake2::digest::consts::U16;
use blake2::digest::{KeyInit, Mac};
use blake2::{Blake2s256, Blake2sMac, Digest};
use chacha20poly1305::aead::AeadInOut;
use chacha20poly1305::{ChaCha20Poly1305, Nonce, Tag, XChaCha20Poly1305, XNonce};
use hmac::SimpleHmac;
use std::time::{SystemTime, UNIX_EPOCH};

pub const TAG: usize = 16;

pub fn hash(parts: &[&[u8]]) -> [u8; 32] {
    let mut h = Blake2s256::new();
    for part in parts {
        h.update(part);
    }
    h.finalize().into()
}

/// Keyed BLAKE2s with a 16-byte output.
pub fn mac(key: &[u8], data: &[u8]) -> [u8; 16] {
    let mut m = <Blake2sMac<U16> as KeyInit>::new_from_slice(key).expect("a 32-byte key");
    Mac::update(&mut m, data);
    m.finalize().into_bytes().into()
}

fn hmac(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut m = <SimpleHmac<Blake2s256> as KeyInit>::new_from_slice(key).expect("any key");
    for part in parts {
        Mac::update(&mut m, part);
    }
    m.finalize().into_bytes().into()
}

/// KDF_n: `n` keys from the chaining key and the input.
pub fn kdf<const N: usize>(key: &[u8; 32], input: &[u8]) -> [[u8; 32]; N] {
    let secret = hmac(key, &[input]);
    let mut last = [0u8; 32];
    std::array::from_fn(|i| {
        let previous: &[u8] = if i == 0 { &[] } else { &last };
        last = hmac(&secret, &[previous, &[i as u8 + 1]]);
        last
    })
}
fn nonce(counter: u64) -> Nonce {
    let mut n = [0u8; 12];
    n[4..].copy_from_slice(&counter.to_le_bytes());
    n.into()
}

/// Encrypts `buf[..len]` in place and puts the tag after it; `buf` holds `len + TAG`.
pub fn seal(key: &[u8; 32], counter: u64, buf: &mut [u8], len: usize, aad: &[u8]) {
    let cipher = ChaCha20Poly1305::new(key.into());
    let (data, tag) = buf[..len + TAG].split_at_mut(len);
    let t = cipher
        .encrypt_inout_detached(&nonce(counter), aad, data.into())
        .expect("a short message");
    tag.copy_from_slice(&t);
}

/// Decrypts `buf` (ciphertext and tag) in place; the plaintext's length when it's authentic.
pub fn open(key: &[u8; 32], counter: u64, buf: &mut [u8], aad: &[u8]) -> Option<usize> {
    let len = buf.len().checked_sub(TAG)?;
    let cipher = ChaCha20Poly1305::new(key.into());
    let (data, tag) = buf.split_at_mut(len);
    let tag = Tag::try_from(&*tag).ok()?;
    cipher
        .decrypt_inout_detached(&nonce(counter), aad, data.into(), &tag)
        .ok()?;
    Some(len)
}

/// A cookie from a cookie reply, sealed with XChaCha20-Poly1305.
pub fn open_cookie(
    key: &[u8; 32],
    nonce: &[u8; 24],
    sealed: &[u8; 32],
    aad: &[u8],
) -> Option<[u8; 16]> {
    let cipher = XChaCha20Poly1305::new(key.into());
    let mut cookie = [0u8; 16];
    cookie.copy_from_slice(&sealed[..16]);
    let tag = Tag::try_from(&sealed[16..]).ok()?;
    cipher
        .decrypt_inout_detached(&XNonce::from(*nonce), aad, (&mut cookie[..]).into(), &tag)
        .ok()?;
    Some(cookie)
}

/// TAI64N, its nanoseconds rounded down as the kernel does so they reveal less.
pub fn timestamp() -> [u8; 12] {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let mut out = [0u8; 12];
    out[..8].copy_from_slice(&(0x4000_0000_0000_000a + now.as_secs()).to_be_bytes());
    out[8..].copy_from_slice(&(now.subsec_nanos() & !0x00ff_ffff).to_be_bytes());
    out
}

pub fn random<const N: usize>() -> [u8; N] {
    let mut out = [0u8; N];
    getrandom::fill(&mut out).expect("the system's random source");
    out
}
