//! Rebuilding lost slices. A recovery block is the sum of every input slice times its
//! constant to the block's exponent, so each row starts as a block and has every present
//! slice folded out of it, in any order and in any pieces; what is left solves for the
//! lost ones.

use gf16::{BLOCK, Coef, Kernel, field, join, mul_add, prepare, split};

pub struct Repair {
    kernel: Kernel,
    slice: usize,
    /// The slice size rounded up to whole blocks.
    padded: usize,
    constants: Vec<u16>,
    lost: Vec<usize>,
    exponents: Vec<u32>,
    rows: Vec<Vec<u8>>,
    scratch: Vec<u8>,
    prepared: Vec<u8>,
}

impl Repair {
    /// One row for each of the `lost` slices of a set of `inputs`, from as many recovery
    /// blocks; `None` when there are too few.
    pub fn new(slice: u64, inputs: usize, lost: Vec<usize>, blocks: Vec<(u32, &[u8])>) -> Option<Repair> {
        let kernel = Kernel::best();
        let slice = slice as usize;
        if blocks.len() < lost.len() || blocks.iter().any(|(_, b)| b.len() != slice) {
            return None;
        }
        let padded = slice.div_ceil(BLOCK) * BLOCK;
        let mut words = vec![0u8; padded];
        let (mut rows, mut exponents) = (Vec::new(), Vec::new());
        for &(exponent, block) in blocks.iter().take(lost.len()) {
            words[..slice].copy_from_slice(block);
            let mut row = vec![0u8; padded];
            split(kernel, &words, &mut row);
            rows.push(row);
            exponents.push(exponent);
        }
        Some(Repair {
            kernel,
            slice,
            padded,
            constants: field().constants(inputs),
            lost,
            exponents,
            rows,
            scratch: Vec::new(),
            prepared: Vec::new(),
        })
    }

    pub fn lost(&self) -> &[usize] {
        &self.lost
    }

    pub fn memory(&self) -> usize {
        self.rows.len() * self.padded
    }

    /// Folds `bytes` at `offset` of a present slice out of every row. Each byte of each
    /// present slice must be folded once, and none of a lost one.
    pub fn fold(&mut self, slice: usize, offset: usize, bytes: &[u8]) {
        debug_assert!(offset + bytes.len() <= self.slice && !self.lost.contains(&slice));
        let f = field();
        let (start, end) = (offset / BLOCK * BLOCK, (offset + bytes.len()).div_ceil(BLOCK) * BLOCK);
        self.scratch.clear();
        self.scratch.resize(end - start, 0);
        self.scratch[offset - start..offset - start + bytes.len()].copy_from_slice(bytes);
        let coefs: Vec<Coef> = self.exponents.iter().map(|&e| Coef::new(f.pow(self.constants[slice], e))).collect();
        let src = prepare(self.kernel, &self.scratch, &mut self.prepared);
        let mut rows: Vec<&mut [u8]> = self.rows.iter_mut().map(|r| &mut r[start..end]).collect();
        mul_add(self.kernel, &mut rows, &coefs, src);
    }

    /// The lost slices, in `lost` order, once every present one is folded; `None` when the
    /// blocks can't tell them apart.
    pub fn finish(self) -> Option<Vec<Vec<u8>>> {
        let f = field();
        let k = self.lost.len();
        // Row e holds sum_j c_j^e * slice_j over the lost j: invert that matrix.
        let mut m: Vec<Vec<u16>> = self.exponents.iter().map(|&e| self.lost.iter().map(|&j| f.pow(self.constants[j], e)).collect()).collect();
        let mut inv: Vec<Vec<u16>> = (0..k).map(|i| (0..k).map(|j| u16::from(i == j)).collect()).collect();
        for col in 0..k {
            let pivot = (col..k).find(|&r| m[r][col] != 0)?;
            m.swap(col, pivot);
            inv.swap(col, pivot);
            let scale = f.inv(m[col][col]);
            for j in 0..k {
                m[col][j] = f.mul(m[col][j], scale);
                inv[col][j] = f.mul(inv[col][j], scale);
            }
            for r in 0..k {
                let factor = m[r][col];
                if r == col || factor == 0 {
                    continue;
                }
                for j in 0..k {
                    m[r][j] ^= f.mul(factor, m[col][j]);
                    inv[r][j] ^= f.mul(factor, inv[col][j]);
                }
            }
        }
        let mut words = vec![0u8; self.padded];
        let mut outs: Vec<Vec<u8>> = (0..k).map(|_| vec![0u8; self.padded]).collect();
        for (e, row) in self.rows.iter().enumerate() {
            join(self.kernel, row, &mut words);
            let mut prepared = Vec::new();
            let src = prepare(self.kernel, &words, &mut prepared);
            let coefs: Vec<Coef> = (0..k).map(|j| Coef::new(inv[j][e])).collect();
            mul_add(self.kernel, &mut outs.iter_mut().map(|o| &mut o[..]).collect::<Vec<_>>(), &coefs, src);
        }
        Some(
            outs.into_iter()
                .map(|o| {
                    let mut slice = vec![0u8; self.padded];
                    join(self.kernel, &o, &mut slice);
                    slice.truncate(self.slice);
                    slice
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Slices lost from a set rebuild from recovery blocks made the way PAR2 makes them,
    /// folded in uneven pieces.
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
        let blocks: Vec<(u32, Vec<u8>)> = [3, 0, 7].into_iter().map(|e| (e, block(e))).collect();
        let lost = vec![1, 4, 8];
        let mut repair = Repair::new(slice as u64, inputs, lost.clone(), blocks.iter().map(|(e, b)| (*e, &b[..])).collect()).unwrap();
        for (i, s) in slices.iter().enumerate().filter(|(i, _)| !lost.contains(i)) {
            // Odd offsets too: a piece may start in the middle of a word.
            for (from, to) in [(0, 333), (333, 777), (777, slice)] {
                repair.fold(i, from, &s[from..to]);
            }
        }
        let rebuilt = repair.finish().unwrap();
        for (n, &i) in lost.iter().enumerate() {
            assert!(rebuilt[n] == slices[i], "slice {i}");
        }
    }
}
