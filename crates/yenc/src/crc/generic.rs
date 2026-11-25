const POLY: u32 = 0xedb8_8320;
const CHAINS: usize = 4;

/// Tables 0-3 step a word through the bytes the other chains cover in between; table 4 is
/// the plain byte table.
static TABLES: Tables = {
    let mut t = [[0u32; 256]; 5];
    let mut v = 0;
    while v < 256 {
        let mut c = v as u32;
        let mut j = 0;
        while j < 8 {
            c = (c >> 1) ^ (0u32.wrapping_sub(c & 1) & POLY);
            j += 1;
        }
        t[4][v] = c;
        v += 1;
    }
    let mut v = 0;
    while v < 256 {
        let mut c = t[4][v];
        let mut j = 0;
        while j < 4 * CHAINS - 5 {
            c = (c >> 8) ^ t[4][(c & 0xff) as usize];
            j += 1;
        }
        let mut j = 0;
        while j < 4 {
            c = (c >> 8) ^ t[4][(c & 0xff) as usize];
            t[j][v] = c;
            j += 1;
        }
        v += 1;
    }
    t
};

type Tables = [[u32; 256]; 5];

#[inline(always)]
fn byte(t: &Tables, crc: u32, b: u8) -> u32 {
    (crc >> 8) ^ t[4][((crc as u8) ^ b) as usize]
}

#[inline(always)]
fn word(t: &Tables, crc: u32, w: u32) -> u32 {
    let v = crc ^ w;
    t[0][(v >> 24) as usize] ^ t[1][(v >> 16 & 0xff) as usize] ^ t[2][(v >> 8 & 0xff) as usize] ^ t[3][(v & 0xff) as usize]
}

pub(super) unsafe fn crc32(data: &[u8], init: u32) -> u32 {
    // Opaque, so the four table bases stay in registers instead of being rebuilt each word.
    let t = std::hint::black_box(&TABLES);
    let mut crc = [!init, 0, 0, 0];
    let mut d = data;
    if d.as_ptr() as usize & 1 != 0 && !d.is_empty() {
        crc[0] = byte(t, crc[0], d[0]);
        d = &d[1..];
    }
    if d.as_ptr() as usize & 2 != 0 && d.len() >= 2 {
        crc[0] = byte(t, byte(t, crc[0], d[0]), d[1]);
        d = &d[2..];
    }
    let p = d.as_ptr();
    let len = d.len();
    let w = |at: usize| u32::from_le((p.add(at) as *const u32).read_unaligned());
    let mut at = 0;
    if len >= 8 * CHAINS - 4 {
        let main = (len - (CHAINS - 1) * 4) / 4 / CHAINS * CHAINS * 4;
        while at < main {
            for c in &mut crc {
                *c = word(t, *c, w(at));
                at += 4;
            }
        }
        if (len - at) & (CHAINS * 4) != 0 {
            crc[0] = word(t, crc[0], w(at));
            at += 4;
            for c in 1..CHAINS {
                for _ in 0..4 {
                    crc[c] = byte(t, crc[c], *p.add(at));
                    at += 1;
                }
                crc[(c + 1) % CHAINS] ^= crc[c];
            }
        } else {
            for c in 1..CHAINS {
                for _ in 0..4 {
                    crc[0] = byte(t, crc[0], *p.add(at));
                    at += 1;
                }
                crc[0] ^= crc[c];
            }
        }
    }
    for &b in &d[at..] {
        crc[0] = byte(t, crc[0], b);
    }
    !crc[0]
}
