use super::*;
use crate::transport::spill::Run;
use std::collections::HashMap;
use wcol_data::OwnedColumn;
use wcol_data::WcolColumn;

const KEY: u32 = 3;
const PLACE: u32 = 5;

/// Rows of KEY `key(place)`, NULL for a negative one, and PLACE, for each of `places`.
fn rows(places: std::ops::Range<i64>, key: impl Fn(i64) -> i64) -> OwnedWcolBatch {
    let mut columns = Vec::new();
    let keys: Vec<i64> = places.clone().map(key).collect();
    let present = keys.iter().map(|&key| u8::from(key >= 0)).collect();
    let n = keys.len();
    columns.push(OwnedColumn::i64(KEY, keys, present));
    columns.push(OwnedColumn::i64(PLACE, places.collect(), vec![1; n]));
    OwnedWcolBatch::of_columns(columns).unwrap()
}

/// Each row's KEY, -1 for NULL, and PLACE.
fn cells(batches: &[OwnedWcolBatch]) -> Vec<(i64, i64)> {
    let mut cells = Vec::new();
    for batch in batches {
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        let [WcolColumn::I64 {
            values: keys,
            present,
            ..
        }, WcolColumn::I64 { values: places, .. }] = *view.columns
        else {
            panic!("two integer columns");
        };
        cells.extend((0..view.row_count).map(|row| {
            let key = if present[row] == 0 { -1 } else { keys.get(row) };
            (key, places.get(row))
        }));
    }
    cells
}

/// Serve `spill`'s waiting operation, if any, from `runs`.
fn serve(spill: &mut RowSpill, runs: &mut HashMap<Run, Vec<u8>>) {
    match spill.host().op() {
        None => return,
        Some(HostOp::Put(put)) => {
            assert_eq!(spill.upload().len() as u64, put.byte_length);
            let run = runs.entry(put.run).or_default();
            run.extend_from_slice(spill.upload());
        }
        Some(HostOp::Read(read)) => {
            let from = &runs[&read.run][read.offset as usize..];
            let into = spill.read_into().unwrap();
            assert_eq!(into.len(), read.length as usize);
            into.copy_from_slice(&from[..into.len()]);
        }
        op => assert_eq!(op, Some(HostOp::Commit)),
    }
    spill.complete(RunOutcome::Done).unwrap();
}

/// Spill `held` whole.
fn spill_rows(spill: &mut RowSpill, held: Vec<OwnedWcolBatch>, runs: &mut HashMap<Run, Vec<u8>>) {
    spill.start(held).unwrap();
    while spill.write().unwrap() {
        serve(spill, runs);
    }
}

/// The next part, if one is left, all of its rows read back.
fn next_part(
    spill: &mut RowSpill,
    runs: &mut HashMap<Run, Vec<u8>>,
) -> Option<Vec<OwnedWcolBatch>> {
    let mut rows = Vec::new();
    spill.next_part().unwrap().then(|| loop {
        match spill.next_step().unwrap() {
            Step::Wait => serve(spill, runs),
            Step::Take(batches) => rows.extend(batches),
            Step::SpillRest | Step::Send => return rows,
        }
    })
}

/// Rows spilled in turns come back once each, those of one key in one part, in the order they
/// came; and so when a part is split again as it is read back, its rows by their next digit.
#[test]
fn a_part_holds_its_keys_rows_in_the_order_they_came() {
    let key = |place: i64| place * 31 % 1000 - 1;
    for deep in [false, true] {
        let (mut spill, mut runs) = (
            RowSpill::new(vec![vec![KEY]], First::Given, RunParts::Any),
            HashMap::new(),
        );
        assert!(matches!(spill.next_step().unwrap(), Step::Send));
        for turn in 0..3 {
            let held = (0..4).map(|at| {
                let from = (turn * 4 + at) * 5000;
                rows(from..from + 5000, key)
            });
            spill_rows(&mut spill, held.collect(), &mut runs);
        }
        assert!(matches!(spill.next_step().unwrap(), Step::SpillRest));
        let (mut parts, mut split) = (Vec::new(), 0);
        while let Some(held) = next_part(&mut spill, &mut runs) {
            if deep && spill.state.source().digit() == 1 {
                assert!(spill.splits());
                spill_rows(&mut spill, held, &mut runs);
                split += 1;
            } else {
                parts.push(cells(&held));
            }
        }
        assert_eq!(split, if deep { PARTS } else { 0 });
        assert!(parts.len() > split, "{} parts", parts.len());
        let mut seen = HashMap::new();
        for (part, rows) in parts.iter().enumerate() {
            let mut last = HashMap::new();
            for &(key, place) in rows {
                assert_eq!(*seen.entry(key).or_insert(part), part, "key {key}");
                assert!(last.insert(key, place) < Some(place), "key {key}");
            }
        }
        let mut all: Vec<(i64, i64)> = parts.concat();
        all.sort_unstable_by_key(|&(_, place)| place);
        let want: Vec<_> = (0..60_000).map(|place| (key(place), place)).collect();
        assert!(all == want, "every row once");
    }
}

/// A part of one key does not split; the input may, as only a spill tells its keys.
#[test]
fn a_part_of_one_key_does_not_split() {
    let (mut spill, mut runs) = (
        RowSpill::new(vec![vec![KEY]], First::Given, RunParts::Any),
        HashMap::new(),
    );
    assert!(spill.splits());
    spill_rows(&mut spill, vec![rows(0..100, |_| 7)], &mut runs);
    assert_eq!(next_part(&mut spill, &mut runs).unwrap().len(), 1);
    assert!(!spill.splits());
    assert!(next_part(&mut spill, &mut runs).is_none());
}

/// The block of a put or a read moves out whole, once, and goes back once; nothing else has one.
#[cfg(feature = "native")]
#[test]
fn an_operations_block_moves_out_and_back() {
    let (mut spill, mut runs) = (
        RowSpill::new(vec![vec![KEY]], First::Given, RunParts::Any),
        HashMap::new(),
    );
    assert!(spill.lend_block().is_none());
    let out_and_back = |spill: &mut RowSpill, len: usize| {
        let block = spill.lend_block().unwrap();
        assert_eq!(block.len(), len);
        assert!(spill.lend_block().is_none());
        spill.give_back_block(block.clone()).unwrap();
        assert!(spill.give_back_block(block).is_err());
    };
    spill.start(vec![rows(0..100, |place| place)]).unwrap();
    let mut puts = 0;
    while spill.write().unwrap() {
        if matches!(spill.host().op(), Some(HostOp::Put(_))) {
            let written = spill.upload().to_vec();
            out_and_back(&mut spill, written.len());
            assert_eq!(spill.upload(), written);
            puts += 1;
        } else {
            assert!(spill.lend_block().is_none());
        }
        serve(&mut spill, &mut runs);
    }
    assert!(puts > 0);
    assert!(spill.next_part().unwrap());
    assert!(matches!(spill.next_step().unwrap(), Step::Wait));
    let Some(HostOp::Read(read)) = spill.host().op() else {
        panic!("{:?}", spill.host().op());
    };
    out_and_back(&mut spill, read.length as usize);
}

/// A run the host fails to write, or to read, fails for a retry.
#[test]
fn a_failed_operation_may_be_retried() {
    let (mut spill, mut runs) = (
        RowSpill::new(vec![vec![KEY]], First::Given, RunParts::Any),
        HashMap::new(),
    );
    spill.start(vec![rows(0..100, |place| place)]).unwrap();
    assert!(spill.write().unwrap());
    let failed = spill.complete(RunOutcome::Failed).unwrap_err();
    assert_eq!(failed.class(), ErrorClass::Retryable);
    let mut spill = RowSpill::new(vec![vec![KEY]], First::Given, RunParts::Any);
    spill_rows(&mut spill, vec![rows(0..100, |place| place)], &mut runs);
    assert!(spill.next_part().unwrap());
    assert!(matches!(spill.next_step().unwrap(), Step::Wait));
    assert!(matches!(spill.host().op(), Some(HostOp::Read(_))));
    let failed = spill.complete(RunOutcome::Failed).unwrap_err();
    assert_eq!(failed.class(), ErrorClass::Retryable);
}

/// Each digit is four bits of the hash's low half, the lowest first.
#[test]
fn a_digit_picks_a_rows_part() {
    let hash = 0xffff_ffff_7654_3210;
    let parts: Vec<usize> = (0..DIGITS).map(|digit| part_of(hash, digit)).collect();
    assert_eq!(parts, [0, 1, 2, 3, 4, 5, 6, 7]);
}

/// Rows are written by part, a part's in the order they came, each part with its hashes' range.
#[test]
fn rows_are_ordered_by_part() {
    let split = by_part(&[0x21, 0x10, 0x31, 0x0f, 0x11], 0);
    assert_eq!(split.order, [1, 0, 2, 4, 3]);
    assert_eq!((split.ends[0], split.ends[1]), (1, 4));
    assert_eq!((split.ends[14], split.ends[15]), (4, 5));
    assert_eq!(split.hashes[0], Hashes(0x10, 0x10));
    assert_eq!(split.hashes[1], Hashes(0x11, 0x31));
    assert_eq!(split.hashes[2], Hashes::NONE);
    // By the next digit, the rows of parts 1, 2 and 3 above are apart.
    assert_eq!(by_part(&[0x21, 0x31, 0x11], 1).order, [2, 0, 1]);
}

/// A part's own parts are read back first, in order, then those that waited; and only those
/// with rows.
#[test]
fn a_parts_own_parts_are_read_back_before_the_rest() {
    let part = |digit, run| Part {
        extents: [vec![Extent { run, at: 0, end: 9 }], Vec::new()],
        ..Part::new(digit)
    };
    let mut split: Split = Box::new(std::array::from_fn(|_| Part::new(2)));
    (split[3], split[8]) = (part(2, 5), part(2, 6));
    let queue = queued(vec![part(1, 2), part(1, 1)], split);
    assert_eq!(queue, [part(1, 2), part(1, 1), part(2, 6), part(2, 5)]);
}

/// Rows split while a digit is left that their hashes may differ by: those of the first side, or
/// of either where either may come first.
#[test]
fn rows_split_until_one_hash_or_no_digit_is_left() {
    let part = |digit, hashes| Part {
        hashes,
        ..Part::new(digit)
    };
    let (many, one) = (Hashes(1, 2), Hashes(2, 2));
    for first in [First::Given, First::Smaller] {
        assert!(part(DIGITS - 1, [many, one]).splits(first));
        assert!(!part(DIGITS, [many, many]).splits(first));
        assert!(!part(1, [one, one]).splits(first));
    }
    assert!(!part(1, [one, many]).splits(First::Given));
    assert!(part(1, [one, many]).splits(First::Smaller));
}

/// The smaller side of a part comes first, the input's first of equals, unless that is given.
#[test]
fn a_parts_smaller_side_comes_first() {
    let first = |bytes: [u64; SIDES], first| {
        let part = Part {
            extents: bytes.map(|end| vec![Extent { run: 0, at: 0, end }]),
            ..Part::new(1)
        };
        part.first(first)
    };
    assert_eq!(first([9, 5], First::Smaller), 1);
    assert_eq!(first([5, 9], First::Smaller), 0);
    assert_eq!(first([5, 5], First::Smaller), 0);
    assert_eq!(first([9, 5], First::Given), 0);
}

/// A task asks for room once what it holds passes what it has: for its rows, which it spills if
/// refused, only once what cannot spill has room.
#[test]
fn a_task_needs_room_first_for_what_it_cannot_spill() {
    let needs = |held, besides, splits| {
        let holding = Holding {
            held,
            besides,
            room: 100,
            splits,
        };
        holding.needs()
    };
    assert_eq!(needs(100, 40, true), Needs::Nothing);
    assert_eq!(needs(101, 40, true), Needs::RoomOrSpill(101));
    assert_eq!(needs(300, 101, true), Needs::Room(101));
    assert_eq!(needs(101, 40, false), Needs::Room(101));
}
