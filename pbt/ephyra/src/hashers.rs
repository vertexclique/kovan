//! Hashers a case chooses, to make keys meet in a table in a chosen way.

use ephyra::prelude::*;
use std::hash::{BuildHasher, Hasher};

/// How a key's word is turned into its hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Arbitrary)]
pub enum Hashing {
    /// The finalizer of splitmix64: the usual case.
    Mix,
    /// The word itself: a contiguous range of keys has a bucket each, all tags equal.
    Identity,
    /// `(w % 24) | (w / 24) << 10`: keys share 24 neighbouring homes until the table has more
    /// than 1,024 buckets.
    Crowd,
    /// `w << n`, `n` in 0..=10: all keys share one home until the table has more than `2^n`
    /// buckets.
    Left(#[ephyra(gen = gens::int(0u8..=10))] u8),
    /// `w >> n`, `n` in 0..=5: runs of `2^n` keys with one hash.
    Right(#[ephyra(gen = gens::int(0u8..=5))] u8),
    /// 0: one hash for every key.
    Constant,
}

/// Which map a case runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Maps {
    /// `kovan_map::HashMap`.
    Chained,
    /// `kovan_map::HopscotchMap`.
    Hopscotch,
}

impl Hashing {
    /// The hash of the word `w`.
    pub fn of(self, w: u64) -> u64 {
        match self {
            Hashing::Mix => {
                let z = (w ^ (w >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                z ^ (z >> 31)
            }
            Hashing::Identity => w,
            Hashing::Crowd => (w % 24) | ((w / 24) << 10),
            Hashing::Left(n) => w.wrapping_shl(n.into()),
            Hashing::Right(n) => w.wrapping_shr(n.into()),
            Hashing::Constant => 0,
        }
    }

    /// How many different keys a case may use with this hashing.
    ///
    /// More keys of one hash than a neighborhood has slots double a hopscotch table without
    /// end, and a chained map walks its one chain at every step.
    pub fn most_keys(self, map: Maps) -> usize {
        match (self, map) {
            (Hashing::Right(1..) | Hashing::Constant, Maps::Hopscotch) => 32,
            (Hashing::Constant, Maps::Chained) => 128,
            _ => 1024,
        }
    }
}

/// A `BuildHasher` of a chosen [`Hashing`].
#[derive(Debug, Clone, PartialEq)]
pub struct Chosen(pub Hashing);

impl Default for Chosen {
    fn default() -> Self {
        Chosen(Hashing::Identity)
    }
}

impl BuildHasher for Chosen {
    type Hasher = ChosenHasher;
    fn build_hasher(&self) -> ChosenHasher {
        ChosenHasher {
            hashing: self.0,
            word: 0,
        }
    }
}

/// The hasher [`Chosen`] builds. It keeps the word given to `write_u64` and folds the bytes
/// given to `write`.
#[derive(Debug)]
pub struct ChosenHasher {
    hashing: Hashing,
    word: u64,
}

impl Hasher for ChosenHasher {
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.word = self.word.rotate_left(8) ^ u64::from(byte);
        }
    }

    fn write_u64(&mut self, word: u64) {
        self.word = word;
    }

    fn finish(&self) -> u64 {
        self.hashing.of(self.word)
    }
}
