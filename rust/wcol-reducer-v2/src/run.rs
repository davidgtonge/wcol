//! Spill run records, and reading a run through a fixed block.
//!
//! A record is one group: its key's length (`u32`, little-endian), the key's canonical bytes,
//! the row's words (little-endian), then a check of all of those (`u32`, little-endian).
//! A record's length is [`record_len`] of its key's. Only keys are ever compared, so the
//! framing's byte order is free.
//!
//! The check catches a run whose bytes changed in storage before any of its records is used. It
//! guards against accidental corruption, not against deliberate tampering.
//!
//! A run is read through one block per merge input. [`next`] says what the block's unread bytes
//! hold: a whole record, the start of one whose rest is still in the run, nothing more, or
//! something no valid run holds. [`refill`] moves a record cut off at the block's end to the
//! block's start before the next read, so a block as long as the longest record holds a whole
//! record whenever its run has one left.

use core::ops::Range;

use crate::bytes::{le_u32, le_u64};

/// The length of a record whose key is `key_len` bytes and row `row_words` words; for the
/// longest key, the longest record.
pub fn record_len(key_len: usize, row_words: usize) -> usize {
    8 + key_len + 8 * row_words
}

/// Write a record of `key` and `row` at the start of `out`, returning its length, or `None`
/// when it does not fit.
pub fn put(out: &mut [u8], key: &[u8], row: &[u64]) -> Option<usize> {
    let len = record_len(key.len(), row.len());
    let (body, tail) = out.get_mut(..len)?.split_at_mut(len - 4);
    let (head, rest) = body.split_at_mut(4);
    // Keys are at most a frame payload long, so their length fits a `u32`.
    head.copy_from_slice(&(key.len() as u32).to_le_bytes());
    let (key_bytes, words) = rest.split_at_mut(key.len());
    key_bytes.copy_from_slice(key);
    for (bytes, w) in words.chunks_exact_mut(8).zip(row) {
        bytes.copy_from_slice(&w.to_le_bytes());
    }
    tail.copy_from_slice(&check(body).to_le_bytes());
    Some(len)
}

/// Where the key and the row of the whole record at `at` lie in `bytes`, and where the record
/// after it starts.
pub fn parts(bytes: &[u8], at: usize, row_words: usize) -> (Range<usize>, Range<usize>, usize) {
    let key = at + 4..at + 4 + key_len(&bytes[at..]);
    let row = key.end..key.end + 8 * row_words;
    let end = row.end + 4;
    (key, row, end)
}

/// A record's row words, from its row bytes.
pub fn get_row(bytes: &[u8], row: &mut [u64]) {
    for (i, w) in row.iter_mut().enumerate() {
        *w = le_u64(bytes, 8 * i);
    }
}

/// What a block's unread bytes start with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// A whole record.
    Record,
    /// The start of a record whose rest is still in the run, or nothing yet.
    Refill,
    /// Nothing, and the run has nothing more.
    Exhausted,
    /// A key longer than any group's, a record whose check does not match, or a record the run
    /// ends partway through.
    Corrupt,
}

/// What `unread` starts with; `more` when its run has bytes not yet read.
pub fn next(unread: &[u8], more: bool, row_words: usize, max_key: usize) -> Next {
    let whole = match unread.get(..4).map(|_| key_len(unread)) {
        Some(key) if key > max_key => return Next::Corrupt,
        Some(key) => unread.get(..record_len(key, row_words)),
        None => None,
    };
    match (whole, more, unread.is_empty()) {
        (Some(record), _, _) => {
            let (body, tail) = record.split_at(record.len() - 4);
            match check(body).to_le_bytes() == tail {
                true => Next::Record,
                false => Next::Corrupt,
            }
        }
        (None, true, _) => Next::Refill,
        (None, false, true) => Next::Exhausted,
        (None, false, false) => Next::Corrupt,
    }
}

/// A merge input's place in its run: `fetched` bytes of the run have been read, and its block
/// holds `pos..end` of them unread.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cursor {
    pub fetched: u64,
    pub pos: usize,
    pub end: usize,
}

/// Move `c`'s unread bytes to the start of `block` and say where the next read goes: after
/// those `keep` bytes, `len` bytes long (the rest of the block, or of the run if shorter).
pub fn refill(block: &mut [u8], c: Cursor, run_bytes: u64) -> (usize, usize) {
    block.copy_within(c.pos..c.end, 0);
    let keep = c.end - c.pos;
    let len = (run_bytes - c.fetched).min((block.len() - keep) as u64) as usize;
    (keep, len)
}

/// `c` once the read [`refill`] placed, after `keep` bytes, has filled `len` bytes.
pub fn after_read(c: Cursor, keep: usize, len: usize) -> Cursor {
    Cursor {
        fetched: c.fetched + len as u64,
        pos: 0,
        end: keep + len,
    }
}

/// A check of `bytes` as `n` little-endian `u32` words `w_i` (zero-padded to a whole number of
/// pairs, plus one more pair): the sum of each word weighted by the odd number `2(n - i) + 1`.
/// Changing one word by Δ changes the check by Δ times its odd weight, never 0 mod 2^32, so any
/// change within one word (any single changed bit or byte) is caught, and words that moved
/// almost always are.
///
/// That sum is `(2n + 1) Σ w_i − 2 Σ i·w_i`. Words are read in pairs, `2k` and `2k + 1`, so
/// both position weights take one multiply: `2k (w_2k + w_2k+1) + w_2k+1`.
fn check(bytes: &[u8]) -> u32 {
    let pairs = bytes.chunks_exact(8);
    let mut last = [0; 8];
    last[..pairs.remainder().len()].copy_from_slice(pairs.remainder());
    let (mut k, mut sum, mut by_position) = (0u32, 0u32, 0u32);
    let mut add = |pair: u64| {
        let (low, high) = (pair as u32, (pair >> 32) as u32);
        let both = low.wrapping_add(high);
        sum = sum.wrapping_add(both);
        by_position = by_position
            .wrapping_add(both.wrapping_mul(2 * k))
            .wrapping_add(high);
        k += 1;
    };
    for pair in pairs {
        add(le_u64(pair, 0));
    }
    add(u64::from_le_bytes(last));
    let n = 2 * k;
    sum.wrapping_mul(2 * n + 1)
        .wrapping_sub(by_position.wrapping_mul(2))
}

fn key_len(record: &[u8]) -> usize {
    le_u32(record, 0) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::Rng;

    const ROW_WORDS: usize = 2;
    const MAX_KEY: usize = 40;

    type Record = (Vec<u8>, [u64; ROW_WORDS]);

    /// Records with keys of every length up to [`MAX_KEY`], in a pseudo-random order.
    fn records(n: usize) -> Vec<Record> {
        let mut rng = Rng::new(0x5eed);
        (0..n)
            .map(|i| {
                let x = rng.next();
                let key = (0..x as usize % (MAX_KEY + 1))
                    .map(|b| (b + i) as u8)
                    .collect();
                (key, [x, u64::MAX - i as u64])
            })
            .collect()
    }

    fn run_of(records: &[Record]) -> Vec<u8> {
        let mut run = vec![0; records.len() * record_len(MAX_KEY, ROW_WORDS)];
        let mut at = 0;
        for (key, row) in records {
            at += put(&mut run[at..], key, row).unwrap();
        }
        run.truncate(at);
        run
    }

    /// Read `run` through a `block`-byte block as a merge input does, until it is exhausted or
    /// found corrupt.
    fn read(run: &[u8], block: usize) -> (Vec<Record>, Next) {
        let (mut buf, mut c, mut out) = (vec![0; block], Cursor::default(), Vec::new());
        loop {
            match next(
                &buf[c.pos..c.end],
                c.fetched < run.len() as u64,
                ROW_WORDS,
                MAX_KEY,
            ) {
                Next::Record => {
                    let (key, row, end) = parts(&buf, c.pos, ROW_WORDS);
                    let mut words = [0; ROW_WORDS];
                    get_row(&buf[row.clone()], &mut words);
                    out.push((buf[key].to_vec(), words));
                    c.pos = end;
                }
                Next::Refill => {
                    let (keep, len) = refill(&mut buf, c, run.len() as u64);
                    assert!(len > 0, "a refill that reads nothing");
                    let at = c.fetched as usize;
                    buf[keep..keep + len].copy_from_slice(&run[at..at + len]);
                    c = after_read(c, keep, len);
                }
                done => return (out, done),
            }
        }
    }

    #[test]
    fn records_round_trip_and_never_overrun() {
        for (key, row) in records(50) {
            let len = record_len(key.len(), ROW_WORDS);
            let mut out = vec![0xaa; len + 3];
            assert_eq!(put(&mut out[..len - 1], &key, &row), None);
            assert_eq!(put(&mut out, &key, &row), Some(len));
            assert_eq!(out[len..], [0xaa; 3]);
            let (k, r, end) = parts(&out, 0, ROW_WORDS);
            assert_eq!(end, len);
            let mut words = [0; ROW_WORDS];
            get_row(&out[r], &mut words);
            assert_eq!((&out[k], words), (&key[..], row));
        }
    }

    #[test]
    fn every_prefix_of_a_record_needs_more_or_is_corrupt() {
        let key = [7u8; 13];
        let mut rec = vec![0; record_len(key.len(), ROW_WORDS)];
        put(&mut rec, &key, &[1, 2]).unwrap();
        for len in 0..rec.len() {
            let unread = &rec[..len];
            assert_eq!(
                next(unread, true, ROW_WORDS, MAX_KEY),
                Next::Refill,
                "{len} bytes"
            );
            let ended = if len == 0 {
                Next::Exhausted
            } else {
                Next::Corrupt
            };
            assert_eq!(
                next(unread, false, ROW_WORDS, MAX_KEY),
                ended,
                "{len} bytes, run over"
            );
        }
        for more in [true, false] {
            assert_eq!(next(&rec, more, ROW_WORDS, MAX_KEY), Next::Record);
        }
    }

    #[test]
    fn any_changed_bit_of_a_record_is_corrupt() {
        // A 12-byte key puts the row's words on 8-byte boundaries of the record.
        let (key, row) = (b"twelve bytes", [0x0123_4567_89ab_cdef, 42]);
        let mut rec = vec![0; record_len(key.len(), ROW_WORDS)];
        put(&mut rec, key, &row).unwrap();
        assert_eq!(next(&rec, false, ROW_WORDS, MAX_KEY), Next::Record);
        for byte in 0..rec.len() {
            for bit in 0..8 {
                let mut changed = rec.clone();
                changed[byte] ^= 1 << bit;
                let got = next(&changed, false, ROW_WORDS, MAX_KEY);
                assert_eq!(got, Next::Corrupt, "byte {byte} bit {bit}");
            }
        }
        // Swapped words keep the plain sum, but not the sum weighted by position.
        for (at, width) in [(16, 8), (16, 4)] {
            let mut swapped = rec.clone();
            let (first, second) = swapped[at..at + 2 * width].split_at_mut(width);
            first.swap_with_slice(second);
            let got = next(&swapped, false, ROW_WORDS, MAX_KEY);
            assert_eq!(got, Next::Corrupt, "{width}-byte words swapped");
        }
    }

    #[test]
    fn a_key_longer_than_any_group_is_corrupt_from_its_length_alone() {
        let too_long = ((MAX_KEY + 1) as u32).to_le_bytes();
        assert_eq!(next(&too_long, true, ROW_WORDS, MAX_KEY), Next::Corrupt);
        let longest = (MAX_KEY as u32).to_le_bytes();
        assert_eq!(next(&longest, true, ROW_WORDS, MAX_KEY), Next::Refill);
    }

    #[test]
    fn a_run_reads_whole_through_any_block_that_holds_a_longest_record() {
        let records = records(300);
        let run = run_of(&records);
        let longest = record_len(MAX_KEY, ROW_WORDS);
        for block in (longest..3 * longest).chain([run.len(), run.len() + 1]) {
            assert_eq!(
                read(&run, block),
                (records.clone(), Next::Exhausted),
                "{block}"
            );
        }
        assert_eq!(read(&[], longest), (Vec::new(), Next::Exhausted));
    }

    #[test]
    fn a_run_cut_inside_a_record_is_corrupt() {
        let records = records(40);
        let run = run_of(&records);
        let ends: Vec<usize> = records
            .iter()
            .scan(0, |at, (key, _)| {
                *at += record_len(key.len(), ROW_WORDS);
                Some(*at)
            })
            .collect();
        for cut in 0..run.len() {
            let (got, done) = read(&run[..cut], record_len(MAX_KEY, ROW_WORDS));
            let whole = ends.iter().take_while(|&&end| end <= cut).count();
            assert_eq!(got, records[..whole], "cut at {cut}");
            let clean = cut == 0 || ends.contains(&cut);
            let expect = if clean {
                Next::Exhausted
            } else {
                Next::Corrupt
            };
            assert_eq!(done, expect, "cut at {cut}");
        }
    }
}
