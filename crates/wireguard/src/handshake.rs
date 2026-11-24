//! Noise_IKpsk2 as WireGuard runs it, from the initiator's side.

use crate::crypto::{self, TAG, hash, kdf, mac};
use x25519_dalek::{PublicKey, StaticSecret};

const CONSTRUCTION: &[u8] = b"Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s";
const IDENTIFIER: &[u8] = b"WireGuard v1 zx2c4 Jason@zx2c4.com";
const LABEL_MAC1: &[u8] = b"mac1----";
const LABEL_COOKIE: &[u8] = b"cookie--";

pub const INITIATION: u8 = 1;
pub const RESPONSE: u8 = 2;
pub const COOKIE_REPLY: u8 = 3;
pub const INITIATION_LEN: usize = 148;
pub const RESPONSE_LEN: usize = 92;
pub const COOKIE_REPLY_LEN: usize = 64;

/// Our static keys and the peer's, with what both sides derive from them alone.
pub struct Keys {
    private: StaticSecret,
    public: PublicKey,
    peer: PublicKey,
    preshared: [u8; 32],
    /// The precomputed DH(our static, their static).
    static_static: [u8; 32],
    /// Keys the peer's MAC1 and cookies use, and ours.
    mac1_to_peer: [u8; 32],
    mac1_from_peer: [u8; 32],
    cookie_from_peer: [u8; 32],
}

impl Keys {
    pub fn new(private: [u8; 32], peer: [u8; 32], preshared: Option<[u8; 32]>) -> Keys {
        let private = StaticSecret::from(private);
        let public = PublicKey::from(&private);
        let peer = PublicKey::from(peer);
        Keys {
            static_static: private.diffie_hellman(&peer).to_bytes(),
            mac1_to_peer: hash(&[LABEL_MAC1, peer.as_bytes()]),
            mac1_from_peer: hash(&[LABEL_MAC1, public.as_bytes()]),
            cookie_from_peer: hash(&[LABEL_COOKIE, peer.as_bytes()]),
            private,
            public,
            peer,
            preshared: preshared.unwrap_or([0; 32]),
        }
    }
}

/// An initiation sent and the state to finish it with the response.
pub struct Initiation {
    pub index: u32,
    ephemeral: StaticSecret,
    chain: [u8; 32],
    hash: [u8; 32],
    /// Its MAC1, which a cookie reply is bound to.
    pub mac1: [u8; 16],
}

/// The keys of a finished handshake: to send with, and to receive with.
pub struct Finished {
    pub remote: u32,
    pub send: [u8; 32],
    pub receive: [u8; 32],
}

/// Writes an initiation from `index` into `out`, with MAC2 when a cookie is held.
pub fn initiate(
    keys: &Keys,
    index: u32,
    cookie: Option<&[u8; 16]>,
    out: &mut [u8; INITIATION_LEN],
) -> Initiation {
    let mut chain = hash(&[CONSTRUCTION]);
    let mut h = hash(&[&chain, IDENTIFIER]);
    h = hash(&[&h, keys.peer.as_bytes()]);
    let ephemeral = StaticSecret::from(crypto::random::<32>());
    let ephemeral_public = PublicKey::from(&ephemeral);

    out.fill(0);
    out[0] = INITIATION;
    out[4..8].copy_from_slice(&index.to_le_bytes());
    out[8..40].copy_from_slice(ephemeral_public.as_bytes());
    [chain] = kdf(&chain, ephemeral_public.as_bytes());
    h = hash(&[&h, ephemeral_public.as_bytes()]);

    let [c, key] = kdf(&chain, ephemeral.diffie_hellman(&keys.peer).as_bytes());
    chain = c;
    out[40..72].copy_from_slice(keys.public.as_bytes());
    crypto::seal(&key, 0, &mut out[40..88], 32, &h);
    h = hash(&[&h, &out[40..88]]);

    let [c, key] = kdf(&chain, &keys.static_static);
    chain = c;
    out[88..100].copy_from_slice(&crypto::timestamp());
    crypto::seal(&key, 0, &mut out[88..116], 12, &h);
    h = hash(&[&h, &out[88..116]]);

    let mac1 = mac(&keys.mac1_to_peer, &out[..116]);
    out[116..132].copy_from_slice(&mac1);
    if let Some(cookie) = cookie {
        let mac2 = mac(cookie, &out[..132]);
        out[132..148].copy_from_slice(&mac2);
    }
    Initiation {
        index,
        ephemeral,
        chain,
        hash: h,
        mac1,
    }
}

/// The response to `initiation`, if it is one and it's authentic.
pub fn finish(keys: &Keys, initiation: &Initiation, msg: &[u8]) -> Option<Finished> {
    if msg.len() != RESPONSE_LEN || msg[0] != RESPONSE {
        return None;
    }
    if u32::from_le_bytes(msg[8..12].try_into().ok()?) != initiation.index {
        return None;
    }
    if !eq(&mac(&keys.mac1_from_peer, &msg[..60]), &msg[60..76]) {
        return None;
    }
    let remote = u32::from_le_bytes(msg[4..8].try_into().ok()?);
    let ephemeral = PublicKey::from(<[u8; 32]>::try_from(&msg[12..44]).ok()?);

    let [mut chain] = kdf(&initiation.chain, ephemeral.as_bytes());
    let mut h = hash(&[&initiation.hash, ephemeral.as_bytes()]);
    let ee = initiation.ephemeral.diffie_hellman(&ephemeral);
    let se = keys.private.diffie_hellman(&ephemeral);
    if !ee.was_contributory() || !se.was_contributory() {
        return None;
    }
    [chain] = kdf(&chain, ee.as_bytes());
    [chain] = kdf(&chain, se.as_bytes());
    let [c, tau, key] = kdf(&chain, &keys.preshared);
    chain = c;
    h = hash(&[&h, &tau]);
    let mut nothing = [0u8; TAG];
    nothing.copy_from_slice(&msg[44..60]);
    crypto::open(&key, 0, &mut nothing, &h)?;

    let [send, receive] = kdf(&chain, &[]);
    Some(Finished {
        remote,
        send,
        receive,
    })
}

/// The cookie in a reply to `initiation`, which later initiations carry as MAC2.
pub fn cookie(keys: &Keys, initiation: &Initiation, msg: &[u8]) -> Option<[u8; 16]> {
    if msg.len() != COOKIE_REPLY_LEN || msg[0] != COOKIE_REPLY {
        return None;
    }
    if u32::from_le_bytes(msg[4..8].try_into().ok()?) != initiation.index {
        return None;
    }
    let nonce: [u8; 24] = msg[8..32].try_into().ok()?;
    let sealed: [u8; 32] = msg[32..64].try_into().ok()?;
    crypto::open_cookie(&keys.cookie_from_peer, &nonce, &sealed, &initiation.mac1)
}

/// Compares without stopping at the first difference.
fn eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}
