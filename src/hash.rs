//! Hash maps that are quick for short keys. The seed is random in the server and fixed in a simulation, so that a test can be repeated.
use std::hash::{BuildHasher, Hasher};

pub type Map<K, V> = std::collections::HashMap<K, V, Seed>;

#[derive(Clone, Copy, Default)]
pub struct Seed(pub u64);

pub struct Fast(u64);

impl BuildHasher for Seed {
    type Hasher = Fast;

    fn build_hasher(&self) -> Fast {
        Fast(self.0 ^ 0x9e37_79b9_7f4a_7c15)
    }
}

fn mix(a: u64, b: u64) -> u64 {
    let m = (a as u128).wrapping_mul(b as u128 | 1);
    m as u64 ^ (m >> 64) as u64
}

impl Hasher for Fast {
    fn write(&mut self, bytes: &[u8]) {
        for c in bytes.chunks(8) {
            let mut word = [0; 8];
            word[..c.len()].copy_from_slice(c);
            self.write_u64(u64::from_le_bytes(word));
        }
        self.write_u64(bytes.len() as u64);
    }

    fn write_u64(&mut self, x: u64) {
        self.0 = mix(self.0 ^ x, 0xa076_1d64_78bd_642f);
    }

    fn write_u32(&mut self, x: u32) {
        self.write_u64(x as u64);
    }

    fn write_i64(&mut self, x: i64) {
        self.write_u64(x as u64);
    }

    fn finish(&self) -> u64 {
        mix(self.0, 0xe703_7ed1_a0b4_28db)
    }
}

/// Random numbers for ids. Not for secrets.
pub struct Random(pub u64);

impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        mix(self.0, self.0 ^ 0xe703_7ed1_a0b4_28db)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}
