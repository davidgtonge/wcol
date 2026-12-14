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
//! exactly when their bytes are equal, whichever stream they came from, and spill runs are
//! ordered by these bytes. [`crate::schema::put_key`] writes them; frames carry them as they are.
//!
//! A COUNT(DISTINCT)'s (group, value) pair is keyed by two canonical keys, one after the other:
//! its group's, then its value's as a key of one part. A canonical key's length can be read
//! from its bytes ([`Layout::len_of`]), so no key is a prefix of another of the same layout, and
//! byte order keeps a group's pairs together.

use core::cmp::Ordering;

use crate::bytes::{be_u32, be_u64};

/// A canonical key's hash: made once, where the key is made, then carried with it, in frames
/// and tables, so that packing the key, widening its states or rebuilding a table never
/// changes it and nothing hashes it again. Each use reads bits the others do not, so that the
/// keys of one reducer, which all share the bits that chose it, still spread over the rest:
///
/// - the high half chooses the key's reducer, by multiply-shift ([`crate::combine`]);
/// - a table's slot is the low bits, and its tag the high half's lowest seven
///   ([`crate::table`]): a reducer's keys spread over those while reducers are far fewer than
///   `2^25`.
///
/// It is xxh3 with a fixed seed: any seed, as long as every scan of a job uses the same one.
pub fn hash(key: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(key, SEED)
}

const SEED: u64 = 0x5743_4f4c_5632;

/// A second hash of a canonical key, independent of [`hash`]: digits for the partitions of a
/// spill past those the hash's low half gives ([`crate::spill`]).
pub(crate) fn rehash(key: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(key, !SEED)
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

    /// Where numeric part `q` starts, counting numeric parts only.
    fn numeric_at(self, q: usize) -> usize {
        4 + 8 * q
    }

    /// Where the first string part starts.
    fn strings_at(self) -> usize {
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
mod tests {
    use super::*;
    use crate::testutil::Rng;

    #[test]
    fn parts_are_found_where_the_layout_puts_them() {
        // (int, string, float, string) as (numeric, numeric, string, string): the mask, two
        // words, then "ab" and the empty string.
        let layout = Layout::new(2, 2);
        let mut key = 0b0100u32.to_be_bytes().to_vec();
        key.extend(7u64.to_be_bytes());
        key.extend(9u64.to_be_bytes());
        key.extend(2u32.to_be_bytes());
        key.extend(b"ab");
        key.extend(0u32.to_be_bytes());
        let mut written = vec![0; key.len()];
        put_mask(&mut written, 0b0100);
        layout.put_numeric(&mut written, 1, 9);
        layout.put_numeric(&mut written, 0, 7);
        let len = layout.put_strings(&mut written, [&b"ab"[..], b""]);
        assert_eq!(written, key, "written as built by hand");
        assert_eq!(len, key.len(), "put_strings gives the key's length");
        assert_eq!(layout.fixed(), 4 + 16 + 8);
        assert_eq!(key.len() - layout.fixed(), 2);
        let mut longer = key.clone();
        longer.extend(b"next key");
        assert_eq!(
            layout.len_of(&longer),
            key.len(),
            "a key's length, read from its bytes"
        );
        assert_eq!(mask(&key), 0b0100);
        assert_eq!((layout.numeric(&key, 0), layout.numeric(&key, 1)), (7, 9));
        assert_eq!(
            (layout.string(&key, 0), layout.string(&key, 1)),
            (&b"ab"[..], &b""[..])
        );
    }

    #[test]
    fn an_ungrouped_key_has_no_bytes() {
        assert_eq!(Layout::new(0, 0).fixed(), 0);
        assert_eq!(Layout::new(0, 0).len_of(b"a pair's value"), 0);
    }

    #[test]
    fn keys_compare_as_their_bytes_do() {
        let mut rng = Rng::new(3);
        let mut keys: Vec<Vec<u8>> = (0..300)
            .map(|_| {
                let x = rng.next();
                // Short alphabets and lengths, so many keys share prefixes or are prefixes.
                let len = (x % 21) as usize;
                (0..len).map(|i| (x >> (i % 8 * 3)) as u8 % 3).collect()
            })
            .collect();
        keys.push(Vec::new());
        for a in &keys {
            for b in &keys {
                assert_eq!(cmp(a, b), a.cmp(b), "{a:?} vs {b:?}");
            }
        }
    }
}
