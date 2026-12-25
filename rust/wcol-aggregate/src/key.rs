//! The canonical key: every group's key as one byte string.
//!
//! An ungrouped aggregate's key has no bytes. Otherwise a key is:
//! - a NULL mask, `u32` big-endian, bit `p` set when part `p` is NULL;
//! - each integer or float part, in part order, as 8 big-endian bytes: the integer, the float's
//!   canonical bits (`-0.0` as `0.0`, one NaN), or zero when NULL;
//! - each string part, in part order: its length as a big-endian `u32`, then its bytes (none
//!   when NULL).
//!
//! Numeric parts come first so that each sits at a fixed offset. Two keys are the same group
//! exactly when their bytes are equal, whichever stream they came from, and a pair table sorted
//! by these bytes holds each group's pairs together. [`crate::schema::put_key`] writes them; a
//! table, its spill blocks and its frames store them so, or packed ([`crate::pack`]).
//!
//! A COUNT(DISTINCT)'s (group, value) pair is keyed by two canonical keys, one after the other:
//! its group's, then its value's as a key of one part. A canonical key's length can be read
//! from its bytes ([`Layout::len_of`]), so no key is a prefix of another of the same layout, and
//! byte order keeps a group's pairs together.

use core::cmp::Ordering;

use crate::bytes::{be_u32, be_u64};

/// A key's hash, folded a value at a time, segment by segment: the segment's NULL mask, its
/// numeric parts' words, then its string parts' values, each hashed alone. Every form of a key
/// gives the same values in the same order: its canonical bytes ([`Layout::fold`]), its packed
/// fields ([`crate::pack::Fixed::fold`]) and a batch's columns, so each hashes it alike, and a
/// pair's group hashes as its fold stopped after the group's segment
/// ([`crate::schema::group_hash`]).
///
/// The hash is made once, where the key is made, then carried with it, in frames and tables,
/// so that packing the key, widening its states or rebuilding a table never changes it and
/// nothing hashes it again. Each use reads bits the others do not, so that the keys of one
/// reducer, which all share the bits that chose it, still spread over the rest:
///
/// - the high half chooses the key's reducer, by multiply-shift ([`crate::combine`]);
/// - a table's slot is the low bits, and its tag the high half's lowest seven
///   ([`crate::table`]): a reducer's keys spread over those while reducers are far fewer than
///   `2^25`.
///
/// A word folds in by one folded multiply, and the finish spreads the last over every bit:
/// any seed, as long as every scan of a job uses the same one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fold(u64);

impl Fold {
    pub const START: Self = Self(SEED);

    /// Fold in one word: a NULL mask, or a numeric part's canonical word.
    #[inline(always)]
    pub fn word(self, word: u64) -> Self {
        let product = u128::from(self.0 ^ word) * u128::from(MULTIPLIER);
        Self(product as u64 ^ (product >> 64) as u64)
    }

    /// Fold in a string part's value.
    pub fn string(self, value: &[u8]) -> Self {
        self.word(xxhash_rust::xxh3::xxh3_64_with_seed(value, SEED))
    }

    /// The hash: the fold's bits mixed into every bit of it (MurmurHash3's finish).
    #[inline(always)]
    pub fn finish(self) -> u64 {
        let mut h = self.0;
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^= h >> 33;
        h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        h ^ (h >> 33)
    }
}

const SEED: u64 = 0x5743_4f4c_5632;
/// Odd, and its bits mixed: wyhash's first secret.
const MULTIPLIER: u64 = 0xa076_1d64_78bd_642f;

/// A second hash of a canonical key, independent of its [`Fold`]: digits for the partitions of a
/// spill past those the hash's low half gives ([`crate::spill`]).
pub(crate) fn rehash(key: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(key, !SEED)
}

/// A text value's 128-bit fingerprint: a fixed-width stand-in for the value as a group key.
/// Two different values share one about once in `2^128` pairs.
#[inline]
pub fn fingerprint(value: &[u8]) -> u128 {
    xxhash_rust::xxh3::xxh3_128_with_seed(value, SEED)
}

/// Where a schema's key parts lie in its canonical keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Layout {
    numeric: usize,
    strings: usize,
}

impl Layout {
    pub fn new(numeric: usize, strings: usize) -> Self {
        Self { numeric, strings }
    }

    /// Bytes of every key but its string values: the mask, the numeric parts and the string
    /// parts' lengths. A key's whole length when it has no string parts.
    pub fn fixed(self) -> usize {
        match self.numeric + self.strings {
            0 => 0,
            _ => 4 + 8 * self.numeric + 4 * self.strings,
        }
    }

    /// The length of the canonical key at the start of `bytes`, which may run on past it: a
    /// pair's key is its group's key followed by its value's.
    pub fn len_of(self, bytes: &[u8]) -> usize {
        let mut len = self.fixed();
        let mut at = self.strings_at();
        for _ in 0..self.strings {
            let value = be_u32(bytes, at) as usize;
            (len, at) = (len + value, at + 4 + value);
        }
        len
    }

    /// [`Layout::len_of`] for bytes not yet checked: `None` unless `bytes` starts with a whole
    /// key of this layout.
    pub fn checked_len(self, bytes: &[u8]) -> Option<usize> {
        if self.numeric + self.strings == 0 {
            return Some(0);
        }
        let mut at = self.strings_at();
        for _ in 0..self.strings {
            let value = bytes.get(at..at + 4)?;
            at = at.checked_add(4 + be_u32(value, 0) as usize)?;
            if at > bytes.len() {
                return None;
            }
        }
        (at <= bytes.len()).then_some(at)
    }

    /// Fold this layout's key, the start of `key`: its mask, numeric words, then string values.
    /// With the fold, the key's length, so a pair's value key is found with no second walk. A
    /// layout of no parts has no key, and folds nothing.
    pub(crate) fn fold(self, mut fold: Fold, key: &[u8]) -> (Fold, usize) {
        if self.numeric + self.strings == 0 {
            return (fold, 0);
        }
        fold = fold.word(u64::from(mask(key)));
        for q in 0..self.numeric {
            fold = fold.word(self.numeric(key, q));
        }
        let mut at = self.strings_at();
        for _ in 0..self.strings {
            let len = be_u32(key, at) as usize;
            fold = fold.string(&key[at + 4..][..len]);
            at += 4 + len;
        }
        (fold, at)
    }

    /// Where numeric part `q` starts, counting numeric parts only.
    fn numeric_at(self, q: usize) -> usize {
        4 + 8 * q
    }

    /// Where the first string part starts: past the mask and the numeric parts.
    pub fn strings_at(self) -> usize {
        4 + 8 * self.numeric
    }

    /// Numeric part `q`'s word, counting numeric parts only.
    pub fn numeric(self, key: &[u8], q: usize) -> u64 {
        be_u64(key, self.numeric_at(q))
    }

    /// String part `j`'s value, counting string parts only.
    pub fn string(self, key: &[u8], j: usize) -> &[u8] {
        let mut at = self.strings_at();
        for _ in 0..j {
            at += 4 + be_u32(key, at) as usize;
        }
        &key[at + 4..][..be_u32(key, at) as usize]
    }

    /// Write numeric part `q`'s word into `key`, counting numeric parts only.
    pub fn put_numeric(self, key: &mut [u8], q: usize, word: u64) {
        key[self.numeric_at(q)..][..8].copy_from_slice(&word.to_be_bytes());
    }

    /// Write every string part's value, in part order, into `key`, and return the key's length.
    /// The layout has parts: a key of none has no mask, and no bytes.
    pub fn put_strings<'v>(
        self,
        key: &mut [u8],
        values: impl IntoIterator<Item = &'v [u8]>,
    ) -> usize {
        let mut at = self.strings_at();
        for value in values {
            // A value is within a frame payload, so its length fits a `u32`.
            key[at..][..4].copy_from_slice(&(value.len() as u32).to_be_bytes());
            key[at + 4..][..value.len()].copy_from_slice(value);
            at += 4 + value.len();
        }
        at
    }
}

/// Bit `p` set when key part `p` is NULL.
pub fn mask(key: &[u8]) -> u32 {
    be_u32(key, 0)
}

/// Write `key`'s NULL mask.
pub fn put_mask(key: &mut [u8], mask: u32) {
    key[..4].copy_from_slice(&mask.to_be_bytes());
}

/// The byte order of two keys, as comparing the slices gives, eight bytes at a time: keys are
/// short, and a library call per comparison costs more than comparing them inline.
pub fn cmp(a: &[u8], b: &[u8]) -> Ordering {
    let n = a.len().min(b.len());
    let mut at = 0;
    while at + 8 <= n {
        match be_u64(a, at).cmp(&be_u64(b, at)) {
            Ordering::Equal => at += 8,
            unequal => return unequal,
        }
    }
    for (x, y) in a[at..n].iter().zip(&b[at..n]) {
        if x != y {
            return x.cmp(y);
        }
    }
    a.len().cmp(&b.len())
}

#[cfg(test)]
mod tests;
