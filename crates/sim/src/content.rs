use crate::rng::mix;
use aiostreams_torrent::{Metainfo, bencode};
use sha1::{Digest, Sha1};

/// A one-file torrent whose bytes are made on demand from a seed.
pub struct Content {
    seed: u64,
    meta: Metainfo,
}

impl Content {
    /// Makes every piece once to hash it.
    pub fn new(seed: u64, length: u64, piece_length: u32) -> Content {
        let pieces = length.div_ceil(piece_length as u64);
        let mut hashes = Vec::with_capacity(pieces as usize * 20);
        let mut buf = vec![0u8; piece_length as usize];
        for piece in 0..pieces {
            let start = piece * piece_length as u64;
            let len = (length - start).min(piece_length as u64) as usize;
            fill(seed, start, &mut buf[..len]);
            hashes.extend_from_slice(&Sha1::digest(&buf[..len]));
        }
        let mut info = Vec::new();
        bencode::write_dict(&mut info, |d| {
            d.int("length", length as i64)
                .bytes("name", b"sim.mkv")
                .int("piece length", piece_length as i64)
                .bytes("pieces", &hashes);
        });
        Content {
            seed,
            meta: Metainfo::from_info(&info).expect("a valid info dictionary"),
        }
    }

    pub fn meta(&self) -> &Metainfo {
        &self.meta
    }

    pub fn fill(&self, offset: u64, out: &mut [u8]) {
        fill(self.seed, offset, out);
    }
}

fn fill(seed: u64, offset: u64, out: &mut [u8]) {
    let mut at = offset;
    let mut i = 0;
    while i < out.len() {
        let word = mix(seed ^ (at >> 3)).to_le_bytes();
        let skip = (at & 7) as usize;
        let n = (8 - skip).min(out.len() - i);
        out[i..i + n].copy_from_slice(&word[skip..skip + n]);
        i += n;
        at += n as u64;
    }
}
