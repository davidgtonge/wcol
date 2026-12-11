//! Spill run records, and reading a run through a fixed block.
//!
//! A record is one group: its key's length (`u32`, little-endian), the key's canonical bytes,
//! the row's words (little-endian), its sketches' encodings in aggregate order (the empty
//! sketch for an empty state), then a check of all of those (`u32`, little-endian). A
//! sketch's length follows from its first bytes ([`sketch::framed_len`]), so a record's length
//! is [`record_len`] of its key's and its sketches'. Only keys are ever compared, so the
//! framing's byte order is free. The row's sketch slots are left as they were: a reader points
//! them at the record's sketches ([`crate::agg::locate_sketches`]).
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
use crate::sketch;

/// What a run's records hold: rows of `row_words` words with `sketches` sketches, and keys of
/// at most `max_key` bytes.
#[derive(Clone, Copy, Debug)]
pub struct Shape {
    pub row_words: usize,
    pub sketches: usize,
    pub max_key: usize,
}

/// The length of a record whose key is `key_len` bytes, row `row_words` words and sketches
/// `sketch_bytes` bytes; for the longest key and sketches, the longest record.
pub fn record_len(key_len: usize, row_words: usize, sketch_bytes: usize) -> usize {
    8 + key_len + 8 * row_words + sketch_bytes
}

/// Write a record of `key`, `row` and `sketches` at the start of `out`, returning its length,
/// or `None` when it does not fit.
pub fn put<'a>(
    out: &mut [u8],
    key: &[u8],
    row: &[u64],
    sketches: impl Iterator<Item = &'a [u8]> + Clone,
) -> Option<usize> {
    let sketch_bytes = sketches.clone().map(<[u8]>::len).sum();
    let len = record_len(key.len(), row.len(), sketch_bytes);
    let (body, tail) = out.get_mut(..len)?.split_at_mut(len - 4);
    let (head, rest) = body.split_at_mut(4);
    // Keys are at most a frame payload long, so their length fits a `u32`.
    head.copy_from_slice(&(key.len() as u32).to_le_bytes());
    let (key_bytes, rest) = rest.split_at_mut(key.len());
    key_bytes.copy_from_slice(key);
    let (words, mut rest) = rest.split_at_mut(8 * row.len());
    for (bytes, w) in words.chunks_exact_mut(8).zip(row) {
        bytes.copy_from_slice(&w.to_le_bytes());
    }
    for sketch in sketches {
        let (into, after) = rest.split_at_mut(sketch.len());
        into.copy_from_slice(sketch);
        rest = after;
    }
    tail.copy_from_slice(&check(body).to_le_bytes());
    Some(len)
}

/// Where a whole record's parts lie in the bytes holding it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Parts {
    pub key: Range<usize>,
    pub row: Range<usize>,
    pub sketches: Range<usize>,
    /// Where the record after it starts.
    pub end: usize,
}

/// Where the parts of the whole record at `at` lie in `bytes`.
pub fn parts(bytes: &[u8], at: usize, shape: Shape) -> Parts {
    let key = at + 4..at + 4 + key_len(&bytes[at..]);
    let row = key.end..key.end + 8 * shape.row_words;
    let mut end = row.end;
    for _ in 0..shape.sketches {
        // A whole record's sketches are framed as `next` checked.
        end += sketch::len(&bytes[end..]);
    }
    Parts {
        key,
        row: row.clone(),
        sketches: row.end..end,
        end: end + 4,
    }
}

/// The key of the whole record at the start of `record`.
pub fn key(record: &[u8]) -> &[u8] {
    &record[4..][..key_len(record)]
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
pub fn next(unread: &[u8], more: bool, shape: Shape) -> Next {
    let whole = match record_end(unread, shape) {
        Ok(end) => end.and_then(|end| unread.get(..end)),
        Err(Corrupt) => return Next::Corrupt,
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

/// Framing no valid run holds.
struct Corrupt;

/// Where the record at the start of `bytes` ends, from its framing; `None` while the framing
/// is not all there.
fn record_end(bytes: &[u8], shape: Shape) -> Result<Option<usize>, Corrupt> {
    let Some(key) = bytes.get(..4).map(|_| key_len(bytes)) else {
        return Ok(None);
    };
    if key > shape.max_key {
        return Err(Corrupt);
    }
    let mut end = 4 + key + 8 * shape.row_words;
    for _ in 0..shape.sketches {
        let Some(head) = bytes.get(end..end + sketch::HEAD) else {
            return Ok(None);
        };
        end += sketch::framed_len(head).ok_or(Corrupt)?;
    }
    Ok(Some(end + 4))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::Rng;

    const ROW_WORDS: usize = 2;
    const MAX_KEY: usize = 40;
    const SHAPE: Shape = Shape {
        row_words: ROW_WORDS,
        sketches: 0,
        max_key: MAX_KEY,
    };
    const NONE: core::iter::Empty<&[u8]> = core::iter::empty();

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
        let mut run = vec![0; records.len() * record_len(MAX_KEY, ROW_WORDS, 0)];
        let mut at = 0;
        for (key, row) in records {
            at += put(&mut run[at..], key, row, NONE).unwrap();
        }
        run.truncate(at);
        run
    }

    /// Read `run` through a `block`-byte block as a merge input does, until it is exhausted or
    /// found corrupt.
    fn read(run: &[u8], block: usize) -> (Vec<Record>, Next) {
        let (mut buf, mut c, mut out) = (vec![0; block], Cursor::default(), Vec::new());
        loop {
            match next(&buf[c.pos..c.end], c.fetched < run.len() as u64, SHAPE) {
                Next::Record => {
                    let p = parts(&buf, c.pos, SHAPE);
                    let mut words = [0; ROW_WORDS];
                    get_row(&buf[p.row.clone()], &mut words);
                    out.push((buf[p.key].to_vec(), words));
                    c.pos = p.end;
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
            let len = record_len(key.len(), ROW_WORDS, 0);
            let mut out = vec![0xaa; len + 3];
            assert_eq!(put(&mut out[..len - 1], &key, &row, NONE), None);
            assert_eq!(put(&mut out, &key, &row, NONE), Some(len));
            assert_eq!(out[len..], [0xaa; 3]);
            let p = parts(&out, 0, SHAPE);
            assert_eq!((p.end, p.sketches.len()), (len, 0));
            let mut words = [0; ROW_WORDS];
            get_row(&out[p.row], &mut words);
            assert_eq!((&out[p.key], words), (&key[..], row));
        }
    }

    #[test]
    fn every_prefix_of_a_record_needs_more_or_is_corrupt() {
        let key = [7u8; 13];
        let mut rec = vec![0; record_len(key.len(), ROW_WORDS, 0)];
        put(&mut rec, &key, &[1, 2], NONE).unwrap();
        for len in 0..rec.len() {
            let unread = &rec[..len];
            assert_eq!(next(unread, true, SHAPE), Next::Refill, "{len} bytes");
            let ended = if len == 0 {
                Next::Exhausted
            } else {
                Next::Corrupt
            };
            assert_eq!(next(unread, false, SHAPE), ended, "{len} bytes, run over");
        }
        for more in [true, false] {
            assert_eq!(next(&rec, more, SHAPE), Next::Record);
        }
    }

    #[test]
    fn any_changed_bit_of_a_record_is_corrupt() {
        // A 12-byte key puts the row's words on 8-byte boundaries of the record.
        let (key, row) = (b"twelve bytes", [0x0123_4567_89ab_cdef, 42]);
        let mut rec = vec![0; record_len(key.len(), ROW_WORDS, 0)];
        put(&mut rec, key, &row, NONE).unwrap();
        assert_eq!(next(&rec, false, SHAPE), Next::Record);
        for byte in 0..rec.len() {
            for bit in 0..8 {
                let mut changed = rec.clone();
                changed[byte] ^= 1 << bit;
                let got = next(&changed, false, SHAPE);
                assert_eq!(got, Next::Corrupt, "byte {byte} bit {bit}");
            }
        }
        // Swapped words keep the plain sum, but not the sum weighted by position.
        for (at, width) in [(16, 8), (16, 4)] {
            let mut swapped = rec.clone();
            let (first, second) = swapped[at..at + 2 * width].split_at_mut(width);
            first.swap_with_slice(second);
            let got = next(&swapped, false, SHAPE);
            assert_eq!(got, Next::Corrupt, "{width}-byte words swapped");
        }
    }

    #[test]
    fn a_key_longer_than_any_group_is_corrupt_from_its_length_alone() {
        let too_long = ((MAX_KEY + 1) as u32).to_le_bytes();
        assert_eq!(next(&too_long, true, SHAPE), Next::Corrupt);
        let longest = (MAX_KEY as u32).to_le_bytes();
        assert_eq!(next(&longest, true, SHAPE), Next::Refill);
    }

    #[test]
    fn a_run_reads_whole_through_any_block_that_holds_a_longest_record() {
        let records = records(300);
        let run = run_of(&records);
        let longest = record_len(MAX_KEY, ROW_WORDS, 0);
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
                *at += record_len(key.len(), ROW_WORDS, 0);
                Some(*at)
            })
            .collect();
        for cut in 0..run.len() {
            let (got, done) = read(&run[..cut], record_len(MAX_KEY, ROW_WORDS, 0));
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

    /// A sparse sketch of `n` entries, and a dense one.
    fn sparse(n: u16) -> Vec<u8> {
        let mut out = vec![sketch::SPARSE];
        out.extend(u32::from(n).to_le_bytes());
        (0..n).for_each(|r| out.extend([(r * 3).to_le_bytes()[0], (r * 3).to_le_bytes()[1], 1]));
        out
    }

    fn dense() -> Vec<u8> {
        [vec![sketch::DENSE], vec![2; crate::agg::REGISTERS]].concat()
    }

    #[test]
    fn records_carry_their_sketches_and_read_whole_through_a_longest_records_block() {
        let shape = Shape {
            sketches: 2,
            ..SHAPE
        };
        let sketches = [
            (sparse(0), sparse(3)),
            (dense(), sparse(0)),
            (sparse(1), dense()),
            (sparse(sketch::SPARSE_MAX as u16), sparse(7)),
        ];
        let mut run = Vec::new();
        let mut expect = Vec::new();
        for (i, (key, row)) in records(40).into_iter().enumerate() {
            let (a, b) = &sketches[i % sketches.len()];
            let len = record_len(key.len(), ROW_WORDS, a.len() + b.len());
            let at = run.len();
            run.resize(at + len, 0);
            let both = [&a[..], &b[..]].into_iter();
            assert_eq!(put(&mut run[at..], &key, &row, both), Some(len));
            expect.push((key, row, [a.clone(), b.clone()].concat()));
        }
        let longest = record_len(MAX_KEY, ROW_WORDS, 2 * sketch::MAX_SKETCH);
        for block in [longest, longest + 1, 2 * longest + 7, run.len()] {
            let (mut buf, mut c, mut got) = (vec![0; block], Cursor::default(), Vec::new());
            loop {
                match next(&buf[c.pos..c.end], c.fetched < run.len() as u64, shape) {
                    Next::Record => {
                        let p = parts(&buf, c.pos, shape);
                        let mut words = [0; ROW_WORDS];
                        get_row(&buf[p.row], &mut words);
                        got.push((buf[p.key].to_vec(), words, buf[p.sketches].to_vec()));
                        c.pos = p.end;
                    }
                    Next::Refill => {
                        let (keep, len) = refill(&mut buf, c, run.len() as u64);
                        let at = c.fetched as usize;
                        buf[keep..keep + len].copy_from_slice(&run[at..at + len]);
                        c = after_read(c, keep, len);
                    }
                    done => {
                        assert_eq!(done, Next::Exhausted);
                        break;
                    }
                }
            }
            assert_eq!(got, expect, "{block}");
        }
    }

    #[test]
    fn a_sketch_framing_no_valid_sketch_is_corrupt_and_a_partial_one_needs_more() {
        let shape = Shape {
            sketches: 1,
            ..SHAPE
        };
        let record = |sketch: &[u8]| {
            let mut rec = vec![0; record_len(3, ROW_WORDS, sketch.len())];
            put(&mut rec, b"key", &[1, 2], [sketch].into_iter()).unwrap();
            rec
        };
        let good = record(&sparse(2));
        assert_eq!(next(&good, false, shape), Next::Record);
        for len in 0..good.len() {
            assert_eq!(next(&good[..len], true, shape), Next::Refill, "{len}");
        }
        let mut too_many = sparse(0);
        too_many[1..5].copy_from_slice(&(sketch::SPARSE_MAX as u32 + 1).to_le_bytes());
        let mut no_tag = sparse(0);
        no_tag[0] = 2;
        for bad in [too_many, no_tag] {
            assert_eq!(next(&record(&bad), true, shape), Next::Corrupt);
        }
    }
}
