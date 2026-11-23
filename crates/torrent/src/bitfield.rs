/// One bit per piece, most significant bit first, as the wire sends it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Bitfield {
    bytes: Vec<u8>,
    len: u32,
    count: u32,
}

impl Bitfield {
    pub fn new(len: u32) -> Bitfield {
        Bitfield {
            bytes: vec![0; len.div_ceil(8) as usize],
            len,
            count: 0,
        }
    }

    pub fn full(len: u32) -> Bitfield {
        let mut b = Bitfield::new(len);
        b.bytes.fill(0xff);
        b.clear_spare_bits();
        b.count = len;
        b
    }

    /// From a peer's bitfield message; `None` when its length doesn't fit `len` pieces.
    pub fn from_wire(bytes: &[u8], len: u32) -> Option<Bitfield> {
        if bytes.len() != len.div_ceil(8) as usize {
            return None;
        }
        let mut b = Bitfield {
            bytes: bytes.to_vec(),
            len,
            count: 0,
        };
        b.clear_spare_bits();
        b.count = b.bytes.iter().map(|x| x.count_ones()).sum();
        Some(b)
    }

    fn clear_spare_bits(&mut self) {
        let spare = self.bytes.len() as u32 * 8 - self.len;
        if spare > 0
            && let Some(last) = self.bytes.last_mut()
        {
            *last &= 0xffu8 << spare;
        }
    }

    pub fn len(&self) -> u32 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn count(&self) -> u32 {
        self.count
    }

    pub fn is_full(&self) -> bool {
        self.count == self.len
    }

    pub fn get(&self, i: u32) -> bool {
        i < self.len && self.bytes[(i / 8) as usize] & (0x80 >> (i % 8)) != 0
    }

    /// Returns whether the bit changed.
    pub fn set(&mut self, i: u32) -> bool {
        if i >= self.len || self.get(i) {
            return false;
        }
        self.bytes[(i / 8) as usize] |= 0x80 >> (i % 8);
        self.count += 1;
        true
    }

    /// Returns whether the bit changed.
    pub fn clear(&mut self, i: u32) -> bool {
        if !self.get(i) {
            return false;
        }
        self.bytes[(i / 8) as usize] &= !(0x80 >> (i % 8));
        self.count -= 1;
        true
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn ones(&self) -> impl Iterator<Item = u32> + '_ {
        (0..self.len).filter(|i| self.get(*i))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_and_wire_order() {
        let mut b = Bitfield::new(10);
        assert!(b.set(0));
        assert!(b.set(9));
        assert!(!b.set(9));
        assert!(!b.set(10));
        assert_eq!(b.as_bytes(), &[0x80, 0x40]);
        assert_eq!(b.count(), 2);
        assert!(b.clear(0));
        assert_eq!(b.ones().collect::<Vec<_>>(), vec![9]);
    }

    #[test]
    fn from_wire_drops_spare_bits_and_checks_length() {
        let b = Bitfield::from_wire(&[0xff, 0xff], 10).unwrap();
        assert_eq!(b.count(), 10);
        assert!(b.is_full());
        assert!(Bitfield::from_wire(&[0xff], 10).is_none());
        assert_eq!(Bitfield::full(10).as_bytes(), &[0xff, 0xc0]);
    }
}
