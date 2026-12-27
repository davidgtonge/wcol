//! A dictionary built for a column whose rows come as plain values, over the runs of them that a
//! row group gathers.

use wcol_data::catalog::PhysicalType;
use xxhash_rust::xxh3::xxh3_64;

use super::held::{Chunk, Values};
use super::ParquetSinkColumn;

/// The values between two looks at whether a dictionary pays: one of few repeats is given up
/// after the first.
const LOOK: usize = 4096;

/// The rows of a chunk so far, as ids of the distinct values among them.
pub(super) struct Dictionary {
    rows: usize,
    /// A bit a row, set where it has a value; none for a required column.
    present: Vec<u8>,
    entries: Values,
    ids: Vec<u32>,
    table: Table,
    /// Bytes the ids' values would take plain.
    plain: usize,
}

impl Dictionary {
    /// One with no rows yet; none for a type whose plain values are no longer than ids.
    pub(super) fn new(schema: &ParquetSinkColumn) -> Option<Self> {
        (schema.physical != PhysicalType::Boolean).then(|| Self {
            rows: 0,
            present: Vec::new(),
            entries: Values::new(schema.physical),
            ids: Vec::new(),
            table: Table::default(),
            plain: 0,
        })
    }

    /// Append `run`, a column's next rows of plain values. False, and without them, if the
    /// dictionary would then take more than `most` bytes or not pay.
    pub(super) fn extend(&mut self, run: &Chunk, most: usize) -> bool {
        let (entries, ids) = (self.entries.len(), self.ids.len());
        let values = run.values.len();
        for start in (0..values).step_by(LOOK) {
            let end = values.min(start + LOOK);
            self.plain += self.code(&run.values, start, end);
            if self.entries.encoded_bytes() > most || !self.pays() {
                self.entries.truncate(entries);
                self.ids.truncate(ids);
                return false;
            }
        }
        append_bits(&mut self.present, self.rows, &run.present);
        self.rows += run.rows;
        true
    }

    /// Whether the entries and the ids take less than half the values. Snappy shrinks values that
    /// repeat too: ids that save less, as of rows in the order of time, take more in the end.
    fn pays(&self) -> bool {
        let width = usize::BITS - self.entries.len().saturating_sub(1).leading_zeros();
        self.entries.encoded_bytes() + self.ids.len() * width as usize / 8 < self.plain / 2
    }

    /// Append the ids of `from`'s values `start..end`. Returns the bytes those take plain. The
    /// type is matched once for all of them, not for each.
    fn code(&mut self, from: &Values, start: usize, end: usize) -> usize {
        let (table, ids) = (&mut self.table, &mut self.ids);
        ids.reserve(end - start);
        match (&mut self.entries, from) {
            (Values::I32(to), Values::I32(from)) => {
                table.code(to, &from[start..end], |value| value as u32 as u64, ids)
            }
            (Values::I64(to), Values::I64(from)) => {
                table.code(to, &from[start..end], |value| value as u64, ids)
            }
            (Values::F32(to), Values::F32(from)) => {
                table.code(to, &from[start..end], |value| value.to_bits().into(), ids)
            }
            (Values::F64(to), Values::F64(from)) => {
                table.code(to, &from[start..end], f64::to_bits, ids)
            }
            (Values::Bytes { ends: to, bytes }, Values::Bytes { ends, bytes: from }) => {
                let first = start.checked_sub(1).map_or(0, |before| ends[before]);
                let mut at = first;
                for &end in &ends[start..end] {
                    let value = &from[at..end];
                    at = end;
                    let entry = |id: usize| &bytes[start_of(to, id)..to[id]];
                    let id = table.id(xxh3_64(value), |id| entry(id) == value);
                    if id == to.len() {
                        bytes.extend_from_slice(value);
                        to.push(bytes.len());
                    }
                    ids.push(id as u32);
                }
                at - first + (end - start) * size_of::<u32>()
            }
            _ => unreachable!("a column's values are of one type"),
        }
    }

    /// Bytes it holds.
    pub(super) fn held_bytes(&self) -> usize {
        self.present.capacity()
            + self.entries.held_bytes()
            + self.ids.capacity() * size_of::<u32>()
            + self.table.slots.capacity() * size_of::<Slot>()
    }

    /// The rows as they are encoded; none if there are no rows.
    pub(super) fn into_chunk(self) -> Option<Chunk> {
        (self.rows > 0).then(|| Chunk {
            rows: self.rows,
            present: self.present,
            // Rows that are all NULL have no entries, and a dictionary needs one.
            ids: (!self.ids.is_empty()).then_some(self.ids),
            values: self.entries,
        })
    }
}

/// Where the byte array `id` starts, by where each ends.
fn start_of(ends: &[usize], id: usize) -> usize {
    id.checked_sub(1).map_or(0, |before| ends[before])
}

/// Append `more`, whole bytes of bits, to the `len` bits of `bits`. Bits past a run's rows are 0.
fn append_bits(bits: &mut Vec<u8>, len: usize, more: &[u8]) {
    bits.truncate(len.div_ceil(8));
    match len % 8 {
        0 => bits.extend_from_slice(more),
        shift => {
            for &byte in more {
                if let Some(last) = bits.last_mut() {
                    *last |= byte << shift;
                }
                bits.push(byte >> (8 - shift));
            }
        }
    }
}

/// Half a value's hash, and its id.
type Slot = (u32, u32);
const FREE: u32 = u32::MAX;

/// Finds a value's id: open addressing, at most half full. A slot's hash places it again as the
/// table grows, without its value.
#[derive(Default)]
struct Table {
    slots: Vec<Slot>,
    used: usize,
}

impl Table {
    /// The ids of `from`'s values, new ones going to `entries`. Returns `from`'s bytes.
    fn code<T: Copy>(
        &mut self,
        entries: &mut Vec<T>,
        from: &[T],
        bits: impl Fn(T) -> u64,
        ids: &mut Vec<u32>,
    ) -> usize {
        for &value in from {
            let key = bits(value);
            let id = self.id(mixed(key), |id| bits(entries[id]) == key);
            if id == entries.len() {
                entries.push(value);
            }
            ids.push(id as u32);
        }
        size_of_val(from)
    }

    /// The id of the value that hashes to `hash` and that `is` tells: the next one if it is new.
    fn id(&mut self, hash: u64, is: impl Fn(usize) -> bool) -> usize {
        if self.used * 2 >= self.slots.len() {
            self.grow();
        }
        let hash = (hash >> 32) as u32;
        let mask = self.slots.len() - 1;
        let mut at = hash as usize & mask;
        loop {
            match self.slots[at] {
                (_, FREE) => {
                    self.slots[at] = (hash, self.used as u32);
                    self.used += 1;
                    return self.used - 1;
                }
                (other, id) if other == hash && is(id as usize) => return id as usize,
                _ => at = (at + 1) & mask,
            }
        }
    }

    fn grow(&mut self) {
        let len = (self.slots.len() * 2).max(256);
        let old = std::mem::replace(&mut self.slots, vec![(0, FREE); len]);
        for slot in old.into_iter().filter(|&(_, id)| id != FREE) {
            let mut at = slot.0 as usize & (len - 1);
            while self.slots[at].1 != FREE {
                at = (at + 1) & (len - 1);
            }
            self.slots[at] = slot;
        }
    }
}

/// `key`'s bits spread over all of them, the high half most.
fn mixed(key: u64) -> u64 {
    let key = (key ^ (key >> 32)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (key ^ (key >> 29)).wrapping_mul(0xbf58_476d_1ce4_e5b9)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bits_append_at_any_offset() {
        for (first, second) in [(0, 9), (3, 5), (8, 8), (13, 20)] {
            let set = |row: usize| row % 7 < 3;
            let pack = |rows: std::ops::Range<usize>| {
                let mut bits = vec![0; rows.len().div_ceil(8)];
                for (at, row) in rows.enumerate() {
                    bits[at / 8] |= u8::from(set(row)) << (at % 8);
                }
                bits
            };
            let mut bits = pack(0..first);
            append_bits(&mut bits, first, &pack(first..first + second));
            let rows = first + second;
            assert_eq!(bits[..rows.div_ceil(8)], pack(0..rows));
        }
    }

    #[test]
    fn a_table_keeps_its_ids_as_it_grows() {
        let mut table = Table::default();
        let (mut entries, mut ids) = (Vec::new(), Vec::new());
        let values: Vec<i64> = (0..10_000).map(|n| (n * 7919) % 3000 - 1500).collect();
        table.code(&mut entries, &values, |value| value as u64, &mut ids);
        assert_eq!(entries.len(), 3000);
        assert!((values.iter().zip(&ids)).all(|(value, &id)| entries[id as usize] == *value));
    }
}
