//! How a table holds its keys: as their canonical bytes ([`crate::key`]), or packed.
//!
//! A key with no string part has one length, and many of its bytes are known before any is
//! read: a NULL mask's high bytes are zero, and all of it when the plan proves no key part is
//! ever NULL; an INT32 part's high bytes repeat its sign ([`crate::schema::Proofs`]). A packed
//! key keeps each field's low bytes only: the mask's `ceil(parts / 8)`, or none, and each
//! numeric part's proven width. Floats stay whole.
//!
//! Packing keeps what a table, its spill blocks and its frames need of canonical keys:
//! - equality: a field's dropped bytes follow from its kept ones, so two keys pack the same
//!   exactly when they are the same;
//! - order: a canonical integer is two's complement compared as unsigned bytes, and cutting
//!   two of them to the same low bytes keeps their order (negative after non-negative in
//!   both); every key has the same fields, so packed keys compare field by field, as
//!   canonical ones do. A pair table sorted by packed keys holds each group's pairs together,
//!   as one sorted by canonical keys does.
//!
//! A key whose field does not fit its packed width breaks a proof: [`Packing::pack`] refuses
//! it rather than store another key.

use crate::bytes::{be_u32, be_u64, copy_short};
use crate::key::Fold;

/// The most bytes of a key with no string part: a pair's two masks and 32 numeric parts.
pub const MAX_FIXED: usize = 8 + 8 * 32;

/// The most fields of a key with no string part: a pair's two masks and 32 numeric parts.
const MAX_FIELDS: usize = 2 + 32;

/// One field of a canonical key with no string part: `canonical` bytes there, its last
/// `packed` bytes stored. The dropped bytes are zero, or for a `signed` field copies of the
/// stored bytes' sign bit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Field {
    canonical: u8,
    packed: u8,
    signed: bool,
}

impl Field {
    /// A NULL mask of `parts` key parts, none of which may be NULL unless `nullable`.
    fn mask(parts: usize, nullable: bool) -> Self {
        Self {
            canonical: 4,
            packed: if nullable { parts.div_ceil(8) as u8 } else { 0 },
            signed: false,
        }
    }

    /// A numeric part whose values fit `width` bytes as signed integers: 8 for a float.
    fn numeric(width: u8) -> Self {
        Self {
            canonical: 8,
            packed: width,
            signed: true,
        }
    }

    /// This field of the canonical key `key`, from `at`, as a big-endian word: a mask's 4
    /// bytes or a part's 8.
    fn read(self, key: &[u8], at: usize) -> u64 {
        match self.canonical {
            4 => u64::from(be_u32(key, at)),
            _ => be_u64(key, at),
        }
    }

    /// Whether its stored bytes hold `value`, the field as [`Field::read`] gives it: whether
    /// the dropped high bytes are zero, or for a signed field copies of the sign bit. A signed
    /// field stores 1 to 8 bytes ([`crate::schema::Schema::with_proofs`]).
    fn holds(self, value: u64) -> bool {
        let dropped = 64 - 8 * u32::from(self.packed);
        match self.signed {
            true => (value << dropped) as i64 >> dropped == value as i64,
            false => value.checked_shr(64 - dropped).unwrap_or(0) == 0,
        }
    }

    /// The field whose stored bytes are the low bytes of `word`: its dropped bytes put back,
    /// zeros, or for a signed field copies of the stored bytes' sign bit.
    fn widen(self, word: u64) -> u64 {
        let dropped = 64 - 8 * u32::from(self.packed);
        match (self.packed, self.signed) {
            (0, _) => 0,
            (_, true) => ((word << dropped) as i64 >> dropped) as u64,
            (_, false) => word << dropped >> dropped,
        }
    }
}

/// How a table stores keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Packing {
    /// Each key as its canonical bytes, of any length: some key part is a string.
    Canonical,
    /// Each key packed to one length.
    Fixed(Fixed),
}

/// One canonical key of a row's key ([`crate::schema::Schema::segments`]), as packed: when it
/// has parts, a field of its NULL mask, none of which may be NULL unless `nullable`, then a
/// field a numeric part, its values fitting its `widths` entry in bytes as signed integers: 8
/// for a float. A segment of no parts packs no field.
#[derive(Clone, Copy, Debug)]
pub struct Segment<'a> {
    pub nullable: bool,
    pub widths: &'a [u8],
}

/// Keys of one length: their canonical fields, the first `count` of `fields`, each cut to its
/// packed width. Held in place, so a table's copy allocates nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fixed {
    fields: [Field; MAX_FIELDS],
    /// Where each field starts in a packed key.
    starts: [u16; MAX_FIELDS],
    count: usize,
    /// The first field of each of a row key's two segments, then the end of the last.
    segments: [u8; 3],
    len: usize,
    canonical: usize,
}

/// The keys of [`Packing::Canonical`].
pub static CANONICAL: Packing = Packing::Canonical;

impl Fixed {
    /// Keys of `segments`, a row key's at most two: at most a pair's two masks and 32 numeric
    /// parts, as a schema has.
    pub fn new(segments: &[Segment]) -> Self {
        assert!(segments.len() <= 2, "{} key segments", segments.len());
        let (mut fields, mut count) = ([Field::numeric(8); MAX_FIELDS], 0);
        let mut firsts = [0; 3];
        for (s, segment) in segments.iter().enumerate() {
            let parts = segment.widths.iter().map(|&w| Field::numeric(w));
            let mask = Field::mask(segment.widths.len(), segment.nullable);
            for field in (!segment.widths.is_empty())
                .then_some(mask)
                .into_iter()
                .chain(parts)
            {
                assert!(count < MAX_FIELDS, "more than {MAX_FIELDS} key fields");
                (fields[count], count) = (field, count + 1);
            }
            firsts[s + 1..].fill(count as u8);
        }
        let fields_of = &fields[..count];
        let mut starts = [0; MAX_FIELDS];
        for i in 1..count {
            // A packed key is at most `MAX_FIXED` bytes.
            starts[i] = starts[i - 1] + u16::from(fields_of[i - 1].packed);
        }
        Self {
            fields,
            starts,
            count,
            segments: firsts,
            len: fields_of.iter().map(|f| usize::from(f.packed)).sum(),
            canonical: fields_of.iter().map(|f| usize::from(f.canonical)).sum(),
        }
    }

    fn fields(&self) -> &[Field] {
        &self.fields[..self.count]
    }

    /// The field of segment `s`'s NULL mask: a segment's first, when it has parts.
    pub fn mask_field(&self, s: usize) -> usize {
        usize::from(self.segments[s])
    }

    /// The field of segment `s`'s part `i`: after its mask, a field a part.
    pub fn part_field(&self, s: usize, i: usize) -> usize {
        self.mask_field(s) + 1 + i
    }

    /// Where field `i` starts in a packed key: the bytes of the fields before it.
    pub fn start(&self, i: usize) -> usize {
        usize::from(self.starts[i])
    }

    /// Every packed key's length.
    pub fn key_len(&self) -> usize {
        self.len
    }

    /// Pack the canonical `key` into the start of `out`. `None` when a field does not fit its
    /// width, or `key` is not as long as the fields.
    pub fn pack(&self, key: &[u8], out: &mut [u8]) -> Option<()> {
        if key.len() != self.canonical {
            return None;
        }
        let (mut at, mut to) = (0, 0);
        for &f in self.fields() {
            let (value, packed) = (f.read(key, at), usize::from(f.packed));
            if !f.holds(value) {
                return None;
            }
            // A field is at most 8 bytes: a library call costs more than the copy.
            copy_short(
                &mut out[to..to + packed],
                &value.to_be_bytes()[8 - packed..],
            );
            at += usize::from(f.canonical);
            to += packed;
        }
        Some(())
    }

    /// Field `i` of the packed key `packed`, its canonical bytes read as a big-endian integer:
    /// a field is at most 8 bytes, so one load of the 8 bytes that end where it ends, or of a
    /// key's first 8 shifted down to end there, holds it in its low bytes.
    pub(crate) fn field(&self, packed: &[u8], i: usize) -> u64 {
        let (f, at) = (self.fields[i], usize::from(self.starts[i]));
        let end = at + usize::from(f.packed);
        let word = match end.checked_sub(8) {
            _ if f.packed == 0 => 0,
            Some(from) => be_u64(packed, from),
            None if packed.len() >= 8 => be_u64(packed, 0) >> (8 * (8 - end)),
            // A key of under 8 bytes.
            None => packed[at..end]
                .iter()
                .fold(0, |word, &b| word << 8 | u64::from(b)),
        };
        f.widen(word)
    }

    /// Fold the first `segments` segments of the packed key `packed`, their fields as their
    /// canonical words: a canonical key's mask and numeric words, in its order
    /// ([`crate::key::Fold`]).
    pub(crate) fn fold(&self, mut fold: Fold, packed: &[u8], segments: usize) -> Fold {
        for i in 0..usize::from(self.segments[segments]) {
            fold = fold.word(self.field(packed, i));
        }
        fold
    }

    /// Write `words`, field `i`'s canonical words of consecutive keys, into field `i` of those
    /// keys, packed one after another at the start of `keys`. `false` when a word does not fit
    /// the field's width: a proof broken, and the keys then mean nothing.
    pub fn put_column(&self, i: usize, words: &[u64], keys: &mut [u8]) -> bool {
        /// The field of `width` bytes at `at` of each key: the width a constant, so a word's
        /// store is a move or two.
        fn put<const WIDTH: usize>(
            f: Field,
            at: usize,
            len: usize,
            w: &[u64],
            k: &mut [u8],
        ) -> bool {
            let mut fits = true;
            for (key, &word) in k.chunks_exact_mut(len).zip(w) {
                fits &= f.holds(word);
                key[at..at + WIDTH].copy_from_slice(&word.to_be_bytes()[8 - WIDTH..]);
            }
            fits
        }
        let (f, at, len) = (self.fields[i], usize::from(self.starts[i]), self.len);
        let keys = &mut keys[..words.len() * len];
        match f.packed {
            0 => put::<0>(f, at, len, words, keys),
            1 => put::<1>(f, at, len, words, keys),
            2 => put::<2>(f, at, len, words, keys),
            3 => put::<3>(f, at, len, words, keys),
            4 => put::<4>(f, at, len, words, keys),
            5 => put::<5>(f, at, len, words, keys),
            6 => put::<6>(f, at, len, words, keys),
            7 => put::<7>(f, at, len, words, keys),
            8 => put::<8>(f, at, len, words, keys),
            _ => unreachable!("a field is at most 8 bytes"),
        }
    }

    /// Write the canonical key that `packed` holds at the start of `out`, a field's word at a
    /// time.
    fn unpack(&self, packed: &[u8], out: &mut [u8]) {
        let mut to = 0;
        for (i, f) in self.fields().iter().enumerate() {
            let word = self.field(packed, i);
            match f.canonical {
                4 => out[to..to + 4].copy_from_slice(&(word as u32).to_be_bytes()),
                _ => out[to..to + 8].copy_from_slice(&word.to_be_bytes()),
            }
            to += usize::from(f.canonical);
        }
    }
}

impl Packing {
    /// The canonical key `stored` holds: itself, or unpacked in `out`.
    pub fn unpack<'a>(&self, stored: &'a [u8], out: &'a mut [u8; MAX_FIXED]) -> &'a [u8] {
        match self {
            Self::Canonical => stored,
            Self::Fixed(fixed) => {
                fixed.unpack(stored, out);
                &out[..fixed.canonical]
            }
        }
    }

    /// The length of `key`, stored as `from` stores keys, once stored as this packing stores
    /// them ([`Packing::store`]).
    pub fn stored_len(&self, from: &Packing, key: &[u8]) -> usize {
        match (self, from) {
            (Self::Canonical, Self::Fixed(fixed)) => fixed.canonical,
            (Self::Canonical, Self::Canonical) => key.len(),
            (Self::Fixed(fixed), _) => fixed.len,
        }
    }

    /// Write `key`, stored as `from` stores keys, at the start of `out` as this packing stores
    /// them: copied, or unpacked and packed again. Panics on a value past this packing's
    /// widths, which a key within the same proofs never has.
    pub fn store(&self, from: &Packing, key: &[u8], out: &mut [u8]) {
        // Mostly the very packing: a reducer's output is stored as the schema it writes holds.
        if core::ptr::eq(self, from) || self == from {
            out[..key.len()].copy_from_slice(key);
            return;
        }
        let mut canonical = [0; MAX_FIXED];
        let key = from.unpack(key, &mut canonical);
        match self {
            Self::Canonical => out[..key.len()].copy_from_slice(key),
            Self::Fixed(fixed) => fixed
                .pack(key, out)
                .expect("a key within the proofs it is packed by"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key;
    use crate::testutil::Rng;

    /// A pair of (INT32 nullable, float) and an INT64 value, as canonical bytes.
    fn canonical(mask: u32, int: i64, float: f64, value_mask: u32, value: i64) -> Vec<u8> {
        let mut key = mask.to_be_bytes().to_vec();
        key.extend(int.to_be_bytes());
        key.extend(float.to_bits().to_be_bytes());
        key.extend(value_mask.to_be_bytes());
        key.extend(value.to_be_bytes());
        key
    }

    fn fixed() -> Fixed {
        Fixed::new(&[
            Segment {
                nullable: true,
                widths: &[4, 8],
            },
            Segment {
                nullable: false,
                widths: &[8],
            },
        ])
    }

    fn pack(f: &Fixed, key: &[u8]) -> Option<Vec<u8>> {
        let mut out = [0; MAX_FIXED];
        f.pack(key, &mut out).map(|()| out[..f.key_len()].to_vec())
    }

    #[test]
    fn packed_keys_unpack_to_their_canonical_bytes_and_keep_their_order() {
        let f = fixed();
        assert_eq!(f.key_len(), 1 + 4 + 8 + 8);
        let p = Packing::Fixed(f.clone());
        let mut rng = Rng::new(7);
        let ints = [0, 1, -1, 127, -128, 255, i32::MAX as i64, i32::MIN as i64];
        let floats = [0.0, -1.5, 2.0, f64::MAX];
        let keys: Vec<Vec<u8>> = (0..400)
            .map(|i| {
                let x = rng.next();
                let null = x.is_multiple_of(5);
                let int = if null { 0 } else { ints[i % ints.len()] };
                let value = (x >> 8) as i64 - (1 << 40);
                canonical(u32::from(null), int, floats[i % 4], 0, value)
            })
            .collect();
        let packed: Vec<Vec<u8>> = keys.iter().map(|k| pack(&f, k).unwrap()).collect();
        for (k, s) in keys.iter().zip(&packed) {
            let mut out = [0; MAX_FIXED];
            assert_eq!(p.unpack(s, &mut out), &k[..]);
            assert_eq!(CANONICAL.stored_len(&p, s), k.len());
            CANONICAL.store(&p, s, &mut out);
            assert_eq!(&out[..k.len()], &k[..]);
            assert_eq!(p.stored_len(&CANONICAL, k), s.len());
            p.store(&CANONICAL, k, &mut out);
            assert_eq!(&out[..s.len()], &s[..]);
        }
        for (a, pa) in keys.iter().zip(&packed) {
            for (b, pb) in keys.iter().zip(&packed) {
                assert_eq!(key::cmp(pa, pb), key::cmp(a, b), "{a:?} vs {b:?}");
            }
        }
    }

    #[test]
    fn a_key_that_breaks_a_proof_is_refused() {
        let f = fixed();
        let fits = canonical(0b10, i32::MIN as i64, 1.0, 0, -5);
        assert!(pack(&f, &fits).is_some());
        for broken in [
            canonical(0, i32::MAX as i64 + 1, 1.0, 0, 0),
            canonical(0, i32::MIN as i64 - 1, 1.0, 0, 0),
            canonical(0x100, 0, 1.0, 0, 0),
            canonical(0, 0, 1.0, 1, 0),
        ] {
            assert_eq!(pack(&f, &broken), None, "{broken:?}");
        }
        assert_eq!(pack(&f, &fits[..fits.len() - 1]), None, "short");
        let mut long = fits.clone();
        long.push(0);
        assert_eq!(pack(&f, &long), None, "long");
    }

    #[test]
    fn a_column_of_words_puts_the_fields_its_keys_pack() {
        // A mask of 9 parts, 2 bytes, then a field of each width.
        let widths = [1, 2, 3, 4, 5, 6, 7, 8, 8];
        let f = Fixed::new(&[Segment {
            nullable: true,
            widths: &widths,
        }]);
        let mut rng = Rng::new(11);
        let n = 50;
        let words: Vec<Vec<u64>> = (0..n)
            .map(|_| {
                let mask = rng.next() & 0x1ff;
                let mut value = |w: u8| ((rng.next() as i64) >> (64 - 8 * u32::from(w))) as u64;
                core::iter::once(mask)
                    .chain(widths.iter().map(|&w| value(w)))
                    .collect()
            })
            .collect();
        let mut keys = vec![0; n * f.key_len()];
        for i in 0..f.fields().len() {
            let column: Vec<u64> = words.iter().map(|k| k[i]).collect();
            assert!(f.put_column(i, &column, &mut keys));
        }
        for (k, key) in words.iter().zip(keys.chunks(f.key_len())) {
            let mut canonical = (k[0] as u32).to_be_bytes().to_vec();
            k[1..]
                .iter()
                .for_each(|w| canonical.extend(w.to_be_bytes()));
            assert_eq!(pack(&f, &canonical).unwrap(), key);
        }
        for (i, wide) in [(0, 0x1_0000), (1, 0x80), (4, 1 << 31), (7, 1 << 55)] {
            let mut column = vec![0; n];
            column[n / 2] = wide;
            assert!(!f.put_column(i, &column, &mut keys), "field {i}: {wide:#x}");
        }
    }

    #[test]
    fn each_field_reads_back_its_word_in_keys_shorter_and_longer_than_a_word() {
        // Keys of 3, 7, 8 and 9 bytes: a field ending before the eighth byte, of a key shorter
        // or longer than 8, and one ending past it.
        for widths in [
            &[1, 1][..],
            &[2, 4],
            &[1, 2, 4],
            &[8],
            &[4, 4],
            &[2, 2, 2, 2],
        ] {
            let f = Fixed::new(&[Segment {
                nullable: true,
                widths,
            }]);
            let mut rng = Rng::new(widths.len() as u64);
            for _ in 0..200 {
                let mask = rng.next() & ((1 << widths.len()) - 1);
                let words: Vec<u64> = core::iter::once(mask)
                    .chain(
                        widths
                            .iter()
                            .map(|&w| ((rng.next() as i64) >> (64 - 8 * u32::from(w))) as u64),
                    )
                    .collect();
                let mut canonical = (mask as u32).to_be_bytes().to_vec();
                words[1..]
                    .iter()
                    .for_each(|w| canonical.extend(w.to_be_bytes()));
                let packed = pack(&f, &canonical).unwrap();
                for (i, &word) in words.iter().enumerate() {
                    assert_eq!(f.field(&packed, i), word, "{widths:?} field {i}");
                }
                let mut out = [0; MAX_FIXED];
                assert_eq!(
                    Packing::Fixed(f.clone()).unpack(&packed, &mut out),
                    canonical
                );
            }
        }
    }

    #[test]
    fn canonical_keys_are_stored_as_they_are() {
        let key = b"\0\0\0\0\0\0\0\x02ab";
        let mut out = [0; MAX_FIXED];
        assert_eq!(CANONICAL.unpack(key, &mut out), &key[..]);
        assert_eq!(CANONICAL.stored_len(&CANONICAL, key), key.len());
        CANONICAL.store(&CANONICAL, key, &mut out);
        assert_eq!(&out[..key.len()], key);
    }
}
