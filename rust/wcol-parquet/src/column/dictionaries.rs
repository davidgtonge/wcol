//! The scan's dictionaries: the room a row group's dictionary pages are decoded into, and each
//! entry's acceptance by its column's predicates.

use super::Problem;
use crate::alloc::zeroed;
use crate::encoding::{plain_bools, Physical};
use crate::page::{self, Out};
use crate::{Error, Malformed};
use wcol_data::Entries;
use wcol_predicate::integer::in_range;

/// The scan's dictionaries, filled during a row group and emptied at its end. Each takes the
/// larger of its page's decompressed size and 4 bytes an entry, from `bytes`: room for its
/// values, and, at that offset over 4 in `ends`, for a byte array's ends, which therefore never
/// run out before the bytes do. Numbers are kept as their PLAIN page, which is their values
/// little-endian; booleans one byte each; byte arrays back to back, with each one's end.
pub struct Dictionaries {
    bytes: Vec<u8>,
    ends: Vec<u32>,
    used: usize,
    /// One byte per dictionary entry, filled once when a fused dictionary is loaded. A
    /// dictionary of `n` entries takes at least `4 * n` of `bytes`, so a quarter of them holds
    /// every entry's byte.
    accept: Vec<u8>,
    accept_used: usize,
}

/// Where a chunk's dictionary is in [`Dictionaries`]: from `bytes[at..]`, and its ends, for
/// byte arrays, from `ends[at / 4..]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Dictionary {
    pub(super) entries: u32,
    at: usize,
    accept_at: usize,
    /// Whether every row of its ids pages fails the column's predicates: they are filtered by
    /// its acceptance ([`crate::PageKernel::DictFilter`]), which accepts no entry.
    /// Worked out once, as it loads.
    pub(super) fails_ids: bool,
}

impl Dictionaries {
    /// Room for `bytes` bytes of dictionaries, allocated here, once.
    pub fn new(bytes: usize) -> Result<Self, Error> {
        Ok(Self {
            bytes: zeroed(bytes)?,
            ends: zeroed(bytes / 4)?,
            used: 0,
            accept: zeroed(bytes / 4)?,
            accept_used: 0,
        })
    }

    /// What [`Self::new`] allocates.
    pub fn bytes_for(bytes: usize) -> usize {
        bytes
            .saturating_add(bytes / 4 * size_of::<u32>())
            .saturating_add(bytes / 4)
    }

    /// Room for `bytes` bytes of dictionaries in all, keeping those the row group holds where
    /// they are in it: a scan's host may grant more than its planner gave
    /// ([`crate::Scanner::grow`]).
    pub fn grow(&mut self, bytes: usize) -> Result<(), Error> {
        grow_to(&mut self.bytes, bytes)?;
        grow_to(&mut self.ends, bytes / 4)?;
        grow_to(&mut self.accept, bytes / 4)
    }

    /// Bytes of the room the row group's dictionaries take.
    pub fn used(&self) -> usize {
        self.used
    }

    /// Empty them, at the end of a row group. Its columns' dictionaries go with them, so its
    /// columns must not be filled again.
    pub fn clear(&mut self) {
        self.used = 0;
        self.accept_used = 0;
    }

    /// Decode a dictionary page of `entries` values into the free room.
    pub(super) fn add(
        &mut self,
        page: &[u8],
        physical: Physical,
        entries: u32,
    ) -> Result<Dictionary, Problem> {
        let n = entries as usize;
        let at = self.used;
        let needs = self.room_for(entries, page.len())?;
        let room = &mut self.bytes[at..at + needs];
        let copy = |room: &mut [u8], width: usize| {
            // `4 * n` fits `free`, so `width * n` cannot overflow.
            let values = page.get(..n * width).ok_or(Malformed::Truncated)?;
            room[..values.len()].copy_from_slice(values);
            Ok::<_, Malformed>(())
        };
        match physical {
            Physical::Boolean => plain_bools(page, &mut 0, page.len(), &mut room[..n])?,
            Physical::Int32 | Physical::Float => copy(room, 4)?,
            Physical::Int64 | Physical::Double => copy(room, 8)?,
            Physical::ByteArray | Physical::FixedLenByteArray(_) => {
                // `room` holds the page, so the values fit it.
                let out = Out::Bytes {
                    ends: &mut self.ends[at / 4..][..n],
                    data: room,
                    used: &mut 0,
                    previous: &mut [],
                };
                page::dictionary(page, physical, entries, out)?;
            }
        }
        // `n <= needs / 4`, so the acceptance bytes stay within a quarter of `used`.
        let accept_at = self.accept_used;
        self.accept_used = accept_at + n;
        self.used += needs;
        Ok(Dictionary {
            entries,
            at,
            accept_at,
            fails_ids: false,
        })
    }

    /// The room a dictionary page of `entries` entries decompressing to `size` bytes takes, if
    /// the free room holds it.
    pub(super) fn room_for(&self, entries: u32, size: usize) -> Result<usize, Problem> {
        let free = self.bytes.len() - self.used;
        let needs = (entries as usize).saturating_mul(4).max(size);
        match needs > free {
            true => Err(Problem::DictionaryTooLarge { needs, free }),
            false => Ok(needs),
        }
    }

    /// Acceptance bytes for `dictionary`, one per entry.
    pub(super) fn accept(&self, dictionary: Dictionary) -> &[u8] {
        &self.accept[dictionary.accept_at..][..dictionary.entries as usize]
    }

    /// A dictionary's entries, for a column of `physical` type.
    pub(super) fn entries(&self, dictionary: Dictionary, physical: Physical) -> Entries<'_> {
        entries_in(&self.bytes, &self.ends, dictionary, physical)
    }

    /// Whether each of `dictionary`'s entries passes every one of `preds`, and whether any does.
    pub(super) fn accept_entries(
        &mut self,
        dictionary: Dictionary,
        physical: Physical,
        preds: &[wcol_predicate::CompiledPredicate],
    ) -> bool {
        let entries = entries_in(&self.bytes, &self.ends, dictionary, physical);
        let accept = &mut self.accept[dictionary.accept_at..][..dictionary.entries as usize];
        fill_acceptance(accept, entries, preds);
        accept.contains(&1)
    }
}

/// `v` lengthened to `len` with zeros, if it is shorter.
fn grow_to<T: Clone + Default>(v: &mut Vec<T>, len: usize) -> Result<(), Error> {
    let more = len.saturating_sub(v.len());
    v.try_reserve_exact(more)?;
    v.resize(v.len() + more, T::default());
    Ok(())
}

/// `dictionary`'s entries in `bytes` (and, for byte arrays, their ends in `ends`).
fn entries_in<'a>(
    bytes: &'a [u8],
    ends: &'a [u32],
    dictionary: Dictionary,
    physical: Physical,
) -> Entries<'a> {
    let n = dictionary.entries as usize;
    let fixed = |width: usize| &bytes[dictionary.at..][..n * width];
    match physical {
        Physical::Boolean => Entries::Bools(fixed(1)),
        Physical::Int32 => Entries::Int32(fixed(4)),
        Physical::Int64 => Entries::Int64(fixed(8)),
        Physical::Float => Entries::Float(fixed(4)),
        Physical::Double => Entries::Double(fixed(8)),
        Physical::ByteArray | Physical::FixedLenByteArray(_) => {
            let ends = &ends[dictionary.at / 4..][..n];
            let len = ends.last().map_or(0, |&end| end as usize);
            Entries::Bytes(ends, &bytes[dictionary.at..][..len])
        }
    }
}

/// Each entry's acceptance, 1 when it passes every one of `preds`: one typed pass over the
/// entries per predicate. A predicate of another type than the entries rejects them all.
fn fill_acceptance(
    accept: &mut [u8],
    entries: Entries<'_>,
    preds: &[wcol_predicate::CompiledPredicate],
) {
    use wcol_predicate::CompiledPredicate::{Float, Int, Text};
    accept.fill(1);
    for pred in preds {
        match (pred, entries) {
            (Int { pred, negated }, Entries::Bools(e)) => {
                and_ints(accept, e.iter().map(|&b| i64::from(b)), pred, *negated)
            }
            (Int { pred, negated }, Entries::Int32(e)) => {
                let values = e.as_chunks::<4>().0.iter();
                let values = values.map(|&b| i64::from(i32::from_le_bytes(b)));
                and_ints(accept, values, pred, *negated)
            }
            (Int { pred, negated }, Entries::Int64(e)) => {
                let values = e.as_chunks::<8>().0.iter().map(|&b| i64::from_le_bytes(b));
                and_ints(accept, values, pred, *negated)
            }
            (Float { pred, negated }, Entries::Float(e)) => {
                let values = e.as_chunks::<4>().0.iter();
                let values = values.map(|&b| f64::from(f32::from_le_bytes(b)));
                and_each(accept, values, |v| pred.test(v) != *negated)
            }
            (Float { pred, negated }, Entries::Double(e)) => {
                let values = e.as_chunks::<8>().0.iter().map(|&b| f64::from_le_bytes(b));
                and_each(accept, values, |v| pred.test(v) != *negated)
            }
            (Text(pred), Entries::Bytes(ends, data)) => {
                let starts = std::iter::once(0).chain(ends.iter().copied());
                let values = starts
                    .zip(ends)
                    .map(|(start, &end)| &data[start as usize..end as usize]);
                and_each(accept, values, |v| {
                    wcol_predicate::text::test_bytes(pred, v)
                })
            }
            _ => accept.fill(0),
        }
    }
}

/// AND each entry's acceptance with whether its integer value passes `pred`, `negated`
/// inverting it. A range, as `=`, `<` and BETWEEN compile to, is matched once for all the
/// entries, so its test has no branch and they are tested in vector lanes: a dictionary of
/// millions, a filter's on an id, costs a few instructions an entry, not a call each.
fn and_ints(
    accept: &mut [u8],
    values: impl Iterator<Item = i64>,
    pred: &wcol_predicate::IntPred,
    negated: bool,
) {
    match *pred {
        wcol_predicate::IntPred::Range { lo, hi } => {
            and_each(accept, values, |v| in_range(lo, hi, v) != negated)
        }
        _ => and_each(accept, values, |v| pred.test(v) != negated),
    }
}

/// AND each entry's acceptance with whether its value passes.
fn and_each<T>(accept: &mut [u8], values: impl Iterator<Item = T>, pass: impl Fn(T) -> bool) {
    for (slot, value) in accept.iter_mut().zip(values) {
        *slot &= u8::from(pass(value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Narrow entries (a byte, a bit, nothing) are still charged 4 bytes each, so dictionaries
    /// that fill the room exactly also fill the acceptance quarter exactly, and no further.
    #[test]
    fn narrow_and_empty_entries_fill_the_room_and_its_acceptance_quarter_together() {
        let n = 16;
        let bools = [0b1010_1010u8, 0xff];
        let empty = [0u8; 64]; // 16 zero lengths
        let one_byte: Vec<u8> = (0..16).collect();
        let cases = [
            (&bools[..], Physical::Boolean),
            (&empty[..], Physical::ByteArray),
            (&one_byte[..], Physical::FixedLenByteArray(1)),
        ];
        let mut dictionaries = Dictionaries::new(cases.len() * 4 * n).unwrap();
        let added: Vec<Dictionary> = cases
            .iter()
            .map(|&(page, physical)| dictionaries.add(page, physical, n as u32).unwrap())
            .collect();
        assert_eq!(dictionaries.used, dictionaries.bytes.len());
        assert_eq!(dictionaries.accept_used, dictionaries.accept.len());
        assert!(added.iter().all(|&d| dictionaries.accept(d).len() == n));
        let bits: Vec<u8> = (0..n as u8)
            .map(|i| u8::from(i % 2 == 1 || i >= 8))
            .collect();
        assert_eq!(
            dictionaries.entries(added[0], Physical::Boolean),
            Entries::Bools(&bits)
        );
        assert_eq!(
            dictionaries.entries(added[1], Physical::ByteArray),
            Entries::Bytes(&[0; 16], &[])
        );
        let ends: Vec<u32> = (1..=16).collect();
        assert_eq!(
            dictionaries.entries(added[2], Physical::FixedLenByteArray(1)),
            Entries::Bytes(&ends, &one_byte)
        );
        assert!(matches!(
            dictionaries.add(&[1], Physical::Boolean, 1),
            Err(Problem::DictionaryTooLarge { needs: 4, free: 0 })
        ));
    }
}
