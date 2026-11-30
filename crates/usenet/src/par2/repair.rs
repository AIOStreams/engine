//! Rebuilding lost slices. A recovery block is the sum of every input slice times its
//! constant to the block's exponent, so each row starts as a block and has every present
//! slice folded out of it, in any order and in any pieces; what is left solves for the
//! lost ones. Rows may cover a window of the slices' bytes, a repair then taking one pass
//! per window.

use gf16::{BLOCK, Coef, Kernel, field, join, mul_add, prepare, source, split};
use std::ops::DerefMut;
use std::sync::OnceLock;

/// Multiply-adds below this many bytes stay on one thread.
const PER_THREAD: usize = 8 << 20;

pub struct Repair<R> {
    kernel: Kernel,
    /// The window's width, a whole number of blocks.
    width: usize,
    constants: Vec<u16>,
    exponents: Vec<u32>,
    rows: Vec<R>,
    spare: Vec<R>,
    words: Vec<u8>,
    prepared: Vec<u8>,
}

/// The bytes a row of a `width`-byte window takes.
pub fn row_len(width: usize) -> usize {
    width.div_ceil(BLOCK) * BLOCK
}

impl<R: DerefMut<Target = [u8]>> Repair<R> {
    /// A repair of `width` bytes of each slice of a set of `inputs`, with a row in each of
    /// `rows`, which hold [`row_len`] bytes or more.
    pub fn new(inputs: usize, width: usize, rows: Vec<R>) -> Repair<R> {
        let width = row_len(width);
        assert!(rows.iter().all(|r| r.len() >= width));
        Repair {
            kernel: Kernel::best(),
            width,
            constants: field().constants(inputs),
            exponents: Vec::new(),
            rows: Vec::new(),
            spare: rows,
            words: Vec::new(),
            prepared: Vec::new(),
        }
    }

    /// Rows started, out of the ones given.
    pub fn rows(&self) -> usize {
        self.rows.len()
    }

    pub fn capacity(&self) -> usize {
        self.rows.len() + self.spare.len()
    }

    pub fn full(&self) -> bool {
        self.spare.is_empty()
    }

    /// Starts a row from a recovery block's bytes in the window, which may stop short.
    pub fn add(&mut self, exponent: u32, bytes: &[u8]) {
        let mut row = self.spare.pop().expect("a row to fill");
        self.words.clear();
        self.words.resize(self.width, 0);
        self.words[..bytes.len()].copy_from_slice(bytes);
        split(self.kernel, &self.words, &mut row[..self.width]);
        self.rows.push(row);
        self.exponents.push(exponent);
    }

    /// Folds `bytes` at `offset` in the window of a present slice out of every row. Each
    /// byte of each present slice must be folded once, and none of a lost one.
    pub fn fold(&mut self, slice: usize, offset: usize, bytes: &[u8]) {
        debug_assert!(offset + bytes.len() <= self.width);
        let f = field();
        let (start, end) = (offset / BLOCK * BLOCK, (offset + bytes.len()).div_ceil(BLOCK) * BLOCK);
        self.words.clear();
        self.words.resize(end - start, 0);
        self.words[offset - start..offset - start + bytes.len()].copy_from_slice(bytes);
        let coefs: Vec<Coef> = self.exponents.iter().map(|&e| Coef::new(f.pow(self.constants[slice], e))).collect();
        let src = prepare(self.kernel, &self.words, &mut self.prepared);
        let mut rows: Vec<&mut [u8]> = self.rows.iter_mut().map(|r| &mut r[start..end]).collect();
        mul_add_wide(self.kernel, &mut rows, &coefs, src);
    }

    /// Solves for the `lost` slices once every other one is folded, handing `out` each
    /// one's window, in their order; false when there are more than rows, or the rows
    /// can't tell them apart.
    pub fn finish(mut self, lost: &[usize], mut out: impl FnMut(usize, &[u8])) -> bool {
        let (f, k, width) = (field(), lost.len(), self.width);
        if k > self.rows.len() {
            return false;
        }
        self.rows.truncate(k);
        // Row e holds sum_j c_j^e * slice_j over the lost j. Eliminating on the rows
        // themselves leaves each one lost slice times its pivot, with no copy of them.
        let mut m: Vec<Vec<u16>> = self.exponents[..k].iter().map(|&e| lost.iter().map(|&j| f.pow(self.constants[j], e)).collect()).collect();
        for col in 0..k {
            let Some(pivot) = (col..k).find(|&r| m[r][col] != 0) else { return false };
            m.swap(col, pivot);
            self.rows.swap(col, pivot);
            let inv = f.inv(m[col][col]);
            let factors: Vec<u16> = (0..k).map(|r| if r == col { 0 } else { f.mul(m[r][col], inv) }).collect();
            let pivot_row = m[col].clone();
            for (r, row) in m.iter_mut().enumerate().filter(|(r, _)| factors[*r] != 0) {
                for (x, &p) in row.iter_mut().zip(&pivot_row) {
                    *x ^= f.mul(factors[r], p);
                }
            }
            let (before, rest) = self.rows.split_at_mut(col);
            let (pivot, after) = rest.split_first_mut().expect("the pivot row");
            let src = source(self.kernel, &pivot[..width], &mut self.words);
            let (mut targets, coefs): (Vec<&mut [u8]>, Vec<Coef>) = before
                .iter_mut()
                .chain(after)
                .zip(factors.iter().enumerate().filter(|&(r, _)| r != col))
                .filter(|(_, (_, factor))| **factor != 0)
                .map(|(row, (_, &factor))| (&mut row[..width], Coef::new(factor)))
                .unzip();
            mul_add_wide(self.kernel, &mut targets, &coefs, src);
        }
        let mut scaled = vec![0u8; width];
        for (n, row) in self.rows.iter().enumerate() {
            scaled.fill(0);
            let src = source(self.kernel, &row[..width], &mut self.words);
            mul_add(self.kernel, &mut [&mut scaled[..]], &[Coef::new(f.inv(m[n][n]))], src);
            self.prepared.resize(width, 0);
            join(self.kernel, &scaled, &mut self.prepared);
            out(n, &self.prepared);
        }
        true
    }
}

/// [`mul_add`] with the rows shared among threads, when there is enough work for them.
fn mul_add_wide(kernel: Kernel, rows: &mut [&mut [u8]], coefs: &[Coef], src: &[u8]) {
    let threads = threads().min(rows.len() * src.len() / PER_THREAD).max(1);
    if threads == 1 {
        return mul_add(kernel, rows, coefs, src);
    }
    let per = rows.len().div_ceil(threads);
    std::thread::scope(|s| {
        for (rows, coefs) in rows.chunks_mut(per).zip(coefs.chunks(per)) {
            s.spawn(move || mul_add(kernel, rows, coefs, src));
        }
    });
}

/// Half the cores, so playback keeps the rest.
fn threads() -> usize {
    static THREADS: OnceLock<usize> = OnceLock::new();
    *THREADS.get_or_init(|| std::thread::available_parallelism().map_or(1, |n| (n.get() / 2).max(1)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Slices lost from a set rebuild from recovery blocks made the way PAR2 makes them,
    /// a window at a time, folded in uneven pieces.
    #[test]
    fn rebuilds_lost_slices() {
        let f = field();
        let (slice, inputs) = (1000usize, 9);
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let slices: Vec<Vec<u8>> = (0..inputs)
            .map(|_| {
                (0..slice)
                    .map(|_| {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        x as u8
                    })
                    .collect()
            })
            .collect();
        let constants = f.constants(inputs);
        let block = |e: u32| -> Vec<u8> {
            let mut out = vec![0u8; slice];
            for (i, s) in slices.iter().enumerate() {
                let c = f.pow(constants[i], e);
                for w in 0..slice / 2 {
                    let p = f.mul(c, u16::from_le_bytes([s[2 * w], s[2 * w + 1]]));
                    out[2 * w] ^= p as u8;
                    out[2 * w + 1] ^= (p >> 8) as u8;
                }
            }
            out
        };
        let blocks: Vec<(u32, Vec<u8>)> = [3, 0, 7, 9].into_iter().map(|e| (e, block(e))).collect();
        let lost = vec![1, 4, 8];
        let mut rebuilt = vec![vec![0u8; slice]; lost.len()];
        // Windows of 512 and 488 bytes; the spare row goes unused.
        for (from, to) in [(0, 512), (512, slice)] {
            let width = to - from;
            let mut repair = Repair::new(inputs, width, vec![vec![0u8; 512]; blocks.len()]);
            for (e, b) in &blocks {
                repair.add(*e, &b[from..to]);
            }
            for (i, s) in slices.iter().enumerate().filter(|(i, _)| !lost.contains(i)) {
                // Odd offsets too: a piece may start in the middle of a word.
                let mid = from + 333.min(width);
                repair.fold(i, 0, &s[from..mid]);
                repair.fold(i, mid - from, &s[mid..to]);
            }
            assert!(repair.finish(&lost, |n, bytes| rebuilt[n][from..to].copy_from_slice(&bytes[..width])));
        }
        for (n, &i) in lost.iter().enumerate() {
            assert!(rebuilt[n] == slices[i], "slice {i}");
        }
    }
}
