//! Message stream encryption: a Diffie-Hellman exchange keyed by the info hash,
//! then RC4, which some peers require before they talk BitTorrent at all.

use crate::InfoHash;
use crate::rand::Rng;
use num_bigint::BigUint;
use sha1::{Digest, Sha1};

const PRIME: [u8; 96] = [
    0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xC9, 0x0F, 0xDA, 0xA2, 0x21, 0x68, 0xC2, 0x34,
    0xC4, 0xC6, 0x62, 0x8B, 0x80, 0xDC, 0x1C, 0xD1, 0x29, 0x02, 0x4E, 0x08, 0x8A, 0x67, 0xCC, 0x74,
    0x02, 0x0B, 0xBE, 0xA6, 0x3B, 0x13, 0x9B, 0x22, 0x51, 0x4A, 0x08, 0x79, 0x8E, 0x34, 0x04, 0xDD,
    0xEF, 0x95, 0x19, 0xB3, 0xCD, 0x3A, 0x43, 0x1B, 0x30, 0x2B, 0x0A, 0x6D, 0xF2, 0x5F, 0x14, 0x37,
    0x4F, 0xE1, 0x35, 0x6D, 0x6D, 0x51, 0xC2, 0x45, 0xE4, 0x85, 0xB5, 0x76, 0x62, 0x5E, 0x7E, 0xC6,
    0xF4, 0x4C, 0x42, 0xE9, 0xA6, 0x3A, 0x36, 0x21, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x05, 0x63,
];
const KEY: usize = 96;
const MAX_PAD: usize = 512;
const VC: [u8; 8] = [0; 8];
pub(crate) const PLAINTEXT: u32 = 1;
pub(crate) const RC4: u32 = 2;
/// The receive buffer: enough for a key, the most padding and the next fields.
const SPACE: usize = 1024;

/// RC4 with the first kilobyte of keystream dropped, as the protocol asks.
#[derive(Clone)]
pub(crate) struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    fn new(key: &[u8]) -> Rc4 {
        let mut s = [0u8; 256];
        for (i, v) in s.iter_mut().enumerate() {
            *v = i as u8;
        }
        let mut j: u8 = 0;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        let mut rc4 = Rc4 { s, i: 0, j: 0 };
        rc4.apply(&mut [0u8; 1024]);
        rc4
    }

    pub fn apply(&mut self, data: &mut [u8]) {
        let (mut i, mut j, s) = (self.i, self.j, &mut self.s);
        for b in data {
            i = i.wrapping_add(1);
            j = j.wrapping_add(s[i as usize]);
            s.swap(i as usize, j as usize);
            *b ^= s[s[i as usize].wrapping_add(s[j as usize]) as usize];
        }
        self.i = i;
        self.j = j;
    }
}

/// The two directions of an encrypted connection.
pub(crate) struct Cipher {
    pub send: Rc4,
    pub recv: Rc4,
}

/// How a handshake ended: the cipher for what follows if the peer chose RC4,
/// and the bytes that came after it, already decrypted.
pub(crate) struct Done {
    pub cipher: Option<Cipher>,
    pub rest: Vec<u8>,
}

pub(crate) enum Step {
    More,
    Send(Vec<u8>),
    Done(Box<Done>),
}

fn hash(parts: &[&[u8]]) -> [u8; 20] {
    let mut h = Sha1::new();
    for p in parts {
        h.update(p);
    }
    h.finalize().into()
}

fn power(base: &BigUint, exp: &BigUint) -> [u8; KEY] {
    let p = BigUint::from_bytes_be(&PRIME);
    let bytes = base.modpow(exp, &p).to_bytes_be();
    let mut out = [0u8; KEY];
    out[KEY - bytes.len()..].copy_from_slice(&bytes);
    out
}

/// A private key and its public half.
fn keypair(rng: &mut Rng) -> (BigUint, [u8; KEY]) {
    let mut secret = [0u8; 20];
    rng.fill(&mut secret);
    let x = BigUint::from_bytes_be(&secret);
    let public = power(&BigUint::from(2u32), &x);
    (x, public)
}

fn padding(rng: &mut Rng, out: &mut Vec<u8>) {
    let len = (rng.next_u32() as usize) % (MAX_PAD + 1);
    let start = out.len();
    out.resize(start + len, 0);
    rng.fill(&mut out[start..]);
}

fn u16_at(b: &[u8]) -> usize {
    u16::from_be_bytes([b[0], b[1]]) as usize
}

fn u32_at(b: &[u8]) -> u32 {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

/// Received bytes not yet consumed.
struct Inbox {
    buf: Vec<u8>,
    filled: usize,
}

impl Inbox {
    fn new() -> Inbox {
        Inbox {
            buf: vec![0; SPACE],
            filled: 0,
        }
    }

    fn space(&mut self) -> &mut [u8] {
        &mut self.buf[self.filled..]
    }

    fn data(&self) -> &[u8] {
        &self.buf[..self.filled]
    }

    fn take(&mut self, n: usize) {
        self.buf.copy_within(n..self.filled, 0);
        self.filled -= n;
    }

    fn rest(&mut self) -> Vec<u8> {
        let rest = self.data().to_vec();
        self.filled = 0;
        rest
    }
}

enum Wait {
    Key,
    Vc,
    Select,
    PadD { select: u32, pad: usize },
}

/// Our side of an outgoing encrypted connection. `ia` is sent encrypted with the
/// last handshake message, so the peer reads our BitTorrent handshake at once.
pub(crate) struct Initiator {
    secret: BigUint,
    info_hash: InfoHash,
    ia: Vec<u8>,
    provide: u32,
    inbox: Inbox,
    wait: Wait,
    cipher: Option<Cipher>,
    vc: [u8; 8],
}

impl Initiator {
    /// The initiator and what to send first.
    pub fn start(
        info_hash: InfoHash,
        ia: Vec<u8>,
        provide: u32,
        rng: &mut Rng,
    ) -> (Initiator, Vec<u8>) {
        let (secret, public) = keypair(rng);
        let mut first = public.to_vec();
        padding(rng, &mut first);
        let i = Initiator {
            secret,
            info_hash,
            ia,
            provide,
            inbox: Inbox::new(),
            wait: Wait::Key,
            cipher: None,
            vc: [0; 8],
        };
        (i, first)
    }

    pub fn space(&mut self) -> &mut [u8] {
        self.inbox.space()
    }

    pub fn filled(&mut self, n: usize) -> Result<Step, &'static str> {
        self.inbox.filled += n;
        loop {
            let data = self.inbox.data();
            match self.wait {
                Wait::Key => {
                    if data.len() < KEY {
                        return Ok(Step::More);
                    }
                    let s = power(&BigUint::from_bytes_be(&data[..KEY]), &self.secret);
                    self.inbox.take(KEY);
                    let skey = self.info_hash.as_bytes();
                    let mut send = Rc4::new(&hash(&[b"keyA", &s, skey]));
                    let recv = Rc4::new(&hash(&[b"keyB", &s, skey]));
                    self.vc = VC;
                    recv.clone().apply(&mut self.vc);
                    let mut out = hash(&[b"req1", &s]).to_vec();
                    let req2 = hash(&[b"req2", skey]);
                    let req3 = hash(&[b"req3", &s]);
                    out.extend(req2.iter().zip(req3).map(|(a, b)| a ^ b));
                    let start = out.len();
                    out.extend_from_slice(&VC);
                    out.extend_from_slice(&self.provide.to_be_bytes());
                    out.extend_from_slice(&0u16.to_be_bytes());
                    out.extend_from_slice(&(self.ia.len() as u16).to_be_bytes());
                    out.extend_from_slice(&self.ia);
                    send.apply(&mut out[start..]);
                    self.cipher = Some(Cipher { send, recv });
                    self.wait = Wait::Vc;
                    return Ok(Step::Send(out));
                }
                Wait::Vc => {
                    let Some(at) = data.windows(8).position(|w| w == self.vc) else {
                        if data.len() >= MAX_PAD + 8 {
                            return Err("no encryption sync");
                        }
                        return Ok(Step::More);
                    };
                    self.inbox.take(at + 8);
                    self.cipher.as_mut().unwrap().recv.apply(&mut [0; 8]);
                    self.wait = Wait::Select;
                }
                Wait::Select => {
                    if data.len() < 6 {
                        return Ok(Step::More);
                    }
                    let mut head = [0u8; 6];
                    head.copy_from_slice(&data[..6]);
                    self.inbox.take(6);
                    self.cipher.as_mut().unwrap().recv.apply(&mut head);
                    let select = u32_at(&head);
                    if select & self.provide == 0 || select.count_ones() != 1 {
                        return Err("peer chose no method we offered");
                    }
                    let pad = u16_at(&head[4..]);
                    if pad > MAX_PAD {
                        return Err("padding too long");
                    }
                    self.wait = Wait::PadD { select, pad };
                }
                Wait::PadD { select, pad } => {
                    if data.len() < pad {
                        return Ok(Step::More);
                    }
                    let mut padding = data[..pad].to_vec();
                    self.inbox.take(pad);
                    let mut cipher = self.cipher.take().unwrap();
                    cipher.recv.apply(&mut padding);
                    let mut rest = self.inbox.rest();
                    if select == RC4 {
                        cipher.recv.apply(&mut rest);
                    }
                    let cipher = (select == RC4).then_some(cipher);
                    return Ok(Step::Done(Box::new(Done { cipher, rest })));
                }
            }
        }
    }
}

/// The other side, for connections a peer opened to us: it learns which of our
/// torrents the peer wants from the handshake itself.
pub(crate) struct Responder {
    secret: BigUint,
    public: [u8; KEY],
    torrents: Vec<InfoHash>,
    allow: u32,
    inbox: Inbox,
    state: Respond,
}

enum Respond {
    Key,
    Sync {
        s: [u8; KEY],
    },
    Provide {
        info_hash: InfoHash,
        cipher: Cipher,
    },
    PadC {
        info_hash: InfoHash,
        cipher: Cipher,
        provide: u32,
        pad: usize,
    },
    Ia {
        info_hash: InfoHash,
        cipher: Cipher,
        provide: u32,
        len: usize,
    },
    Gone,
}

/// What a responder learned: the torrent, the peer's first bytes and how to go on.
pub(crate) struct Accepted {
    pub info_hash: InfoHash,
    pub done: Done,
}

pub(crate) enum Answer {
    More,
    Send(Vec<u8>),
    Accepted(Box<Accepted>, Vec<u8>),
}

impl Responder {
    /// `allow` is the methods we accept; plaintext wins when the peer offers both.
    pub fn new(torrents: Vec<InfoHash>, allow: u32, rng: &mut Rng) -> Responder {
        let (secret, public) = keypair(rng);
        Responder {
            secret,
            public,
            torrents,
            allow,
            inbox: Inbox::new(),
            state: Respond::Key,
        }
    }

    pub fn space(&mut self) -> &mut [u8] {
        self.inbox.space()
    }

    pub fn filled(&mut self, n: usize, rng: &mut Rng) -> Result<Answer, &'static str> {
        self.inbox.filled += n;
        loop {
            let data = self.inbox.data();
            match std::mem::replace(&mut self.state, Respond::Gone) {
                Respond::Key => {
                    if data.len() < KEY {
                        self.state = Respond::Key;
                        return Ok(Answer::More);
                    }
                    let s = power(&BigUint::from_bytes_be(&data[..KEY]), &self.secret);
                    self.inbox.take(KEY);
                    let mut out = self.public.to_vec();
                    padding(rng, &mut out);
                    self.state = Respond::Sync { s };
                    return Ok(Answer::Send(out));
                }
                Respond::Sync { s } => {
                    let req1 = hash(&[b"req1", &s]);
                    let Some(at) = data.windows(20).position(|w| w == req1) else {
                        if data.len() >= MAX_PAD + 20 {
                            return Err("no encryption sync");
                        }
                        self.state = Respond::Sync { s };
                        return Ok(Answer::More);
                    };
                    if data.len() < at + 40 {
                        self.state = Respond::Sync { s };
                        return Ok(Answer::More);
                    }
                    let mixed = &data[at + 20..at + 40];
                    let req3 = hash(&[b"req3", &s]);
                    let info_hash = self
                        .torrents
                        .iter()
                        .find(|h| {
                            let req2 = hash(&[b"req2", h.as_bytes()]);
                            req2.iter()
                                .zip(req3)
                                .map(|(a, b)| a ^ b)
                                .eq(mixed.iter().copied())
                        })
                        .copied()
                        .ok_or("not one of our torrents")?;
                    self.inbox.take(at + 40);
                    let skey = info_hash.as_bytes();
                    let cipher = Cipher {
                        send: Rc4::new(&hash(&[b"keyB", &s, skey])),
                        recv: Rc4::new(&hash(&[b"keyA", &s, skey])),
                    };
                    self.state = Respond::Provide { info_hash, cipher };
                }
                Respond::Provide {
                    info_hash,
                    mut cipher,
                } => {
                    if data.len() < 14 {
                        self.state = Respond::Provide { info_hash, cipher };
                        return Ok(Answer::More);
                    }
                    let mut head = [0u8; 14];
                    head.copy_from_slice(&data[..14]);
                    self.inbox.take(14);
                    cipher.recv.apply(&mut head);
                    if head[..8] != VC {
                        return Err("bad verification constant");
                    }
                    let provide = u32_at(&head[8..]);
                    let pad = u16_at(&head[12..]);
                    if pad > MAX_PAD {
                        return Err("padding too long");
                    }
                    self.state = Respond::PadC {
                        info_hash,
                        cipher,
                        provide,
                        pad,
                    };
                }
                Respond::PadC {
                    info_hash,
                    mut cipher,
                    provide,
                    pad,
                } => {
                    if data.len() < pad + 2 {
                        self.state = Respond::PadC {
                            info_hash,
                            cipher,
                            provide,
                            pad,
                        };
                        return Ok(Answer::More);
                    }
                    let mut head = data[..pad + 2].to_vec();
                    self.inbox.take(pad + 2);
                    cipher.recv.apply(&mut head);
                    let len = u16_at(&head[pad..]);
                    self.state = Respond::Ia {
                        info_hash,
                        cipher,
                        provide,
                        len,
                    };
                }
                Respond::Ia {
                    info_hash,
                    mut cipher,
                    provide,
                    len,
                } => {
                    if data.len() < len {
                        self.state = Respond::Ia {
                            info_hash,
                            cipher,
                            provide,
                            len,
                        };
                        return Ok(Answer::More);
                    }
                    let mut first = data[..len].to_vec();
                    self.inbox.take(len);
                    cipher.recv.apply(&mut first);
                    let offered = provide & self.allow;
                    let select = if offered & PLAINTEXT != 0 {
                        PLAINTEXT
                    } else if offered & RC4 != 0 {
                        RC4
                    } else {
                        return Err("peer offered no method we allow");
                    };
                    let mut out = VC.to_vec();
                    out.extend_from_slice(&select.to_be_bytes());
                    out.extend_from_slice(&0u16.to_be_bytes());
                    cipher.send.apply(&mut out);
                    let mut rest = self.inbox.rest();
                    if select == RC4 {
                        cipher.recv.apply(&mut rest);
                    }
                    first.extend_from_slice(&rest);
                    let cipher = (select == RC4).then_some(cipher);
                    let done = Done {
                        cipher,
                        rest: first,
                    };
                    return Ok(Answer::Accepted(
                        Box::new(Accepted { info_hash, done }),
                        out,
                    ));
                }
                Respond::Gone => return Err("handshake already over"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs both sides against each other, seven bytes at a time; the responder
    /// sends `payload` right after its answer.
    fn exchange(allow: u32) -> (Accepted, Done) {
        let hash = InfoHash::new([5; 20]);
        let mut rng = Rng::new(9);
        let (mut a, first) = Initiator::start(hash, b"hello".to_vec(), PLAINTEXT | RC4, &mut rng);
        let mut b = Responder::new(vec![InfoHash::new([1; 20]), hash], allow, &mut rng);
        let (mut to_b, mut accepted) = (first, None);
        loop {
            let mut to_a = Vec::new();
            for chunk in std::mem::take(&mut to_b).chunks(7) {
                b.space()[..chunk.len()].copy_from_slice(chunk);
                match b.filled(chunk.len(), &mut rng).unwrap() {
                    Answer::More => {}
                    Answer::Send(out) => to_a.extend(out),
                    Answer::Accepted(acc, out) => {
                        to_a.extend(out);
                        let mut payload = b"payload".to_vec();
                        if let Some(c) = &acc.done.cipher {
                            c.send.clone().apply(&mut payload);
                        }
                        to_a.extend(payload);
                        accepted = Some(*acc);
                    }
                }
            }
            let mut chunks = to_a.chunks(7);
            while let Some(chunk) = chunks.next() {
                a.space()[..chunk.len()].copy_from_slice(chunk);
                match a.filled(chunk.len()).unwrap() {
                    Step::More => {}
                    Step::Send(out) => to_b.extend(out),
                    Step::Done(mut done) => {
                        let mut later: Vec<u8> = chunks.flatten().copied().collect();
                        if let Some(c) = done.cipher.as_mut() {
                            c.recv.apply(&mut later);
                        }
                        done.rest.extend(later);
                        return (accepted.unwrap(), *done);
                    }
                }
            }
        }
    }

    #[test]
    fn both_sides_agree_on_the_torrent_and_the_method() {
        for allow in [PLAINTEXT, RC4] {
            let (accepted, done) = exchange(allow);
            assert_eq!(accepted.info_hash, InfoHash::new([5; 20]));
            assert_eq!(accepted.done.rest, b"hello");
            assert_eq!(done.rest, b"payload");
            assert_eq!(done.cipher.is_some(), allow == RC4);
        }
    }
}
