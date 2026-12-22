use super::*;
use crate::transport::spill::{
    decode_run_put_open, decode_run_read_open, SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT,
    SPILL_OP_RUN_READ,
};
use std::collections::HashMap;
use wcol_data::WcolColumn;

const KEY: u32 = 3;
const PLACE: u32 = 5;

/// Rows of KEY `key(place)`, NULL for a negative one, and PLACE, for each of `places`.
fn rows(places: std::ops::Range<i64>, key: impl Fn(i64) -> i64) -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    let keys: Vec<i64> = places.clone().map(key).collect();
    let present = keys.iter().map(|&key| u8::from(key >= 0)).collect();
    let n = keys.len();
    batch.push_i64_column(KEY, keys, present);
    batch.push_i64_column(PLACE, places.collect(), vec![1; n]);
    batch.set_row_count(n).unwrap();
    batch
}

/// Each row's KEY, -1 for NULL, and PLACE.
fn cells(batches: &[OwnedWcolBatch]) -> Vec<(i64, i64)> {
    let mut cells = Vec::new();
    for batch in batches {
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        let [WcolColumn::I64 {
            values: keys,
            nulls,
            ..
        }, WcolColumn::I64 { values: places, .. }] = *view.columns
        else {
            panic!("two integer columns");
        };
        cells.extend((0..view.row_count).map(|row| {
            let key = if nulls[row] == 0 { -1 } else { keys.get(row) };
            (key, places.get(row))
        }));
    }
    cells
}

/// Serve `spill`'s waiting operation, if any, from `runs`.
fn serve(spill: &mut RowSpill, runs: &mut HashMap<String, Vec<u8>>) {
    match spill.host().op_code() {
        0 => return,
        SPILL_OP_RUN_PUT => {
            let put = decode_run_put_open(spill.host().plan()).unwrap();
            assert_eq!(spill.upload().len() as u64, put.byte_length);
            let run = runs.entry(put.object_key).or_default();
            run.extend_from_slice(spill.upload());
        }
        SPILL_OP_RUN_READ => {
            let read = decode_run_read_open(spill.host().plan()).unwrap();
            let from = &runs[&read.object_key][read.offset as usize..];
            let into = spill.read_into().unwrap();
            assert_eq!(into.len(), read.length as usize);
            into.copy_from_slice(&from[..into.len()]);
        }
        op => assert_eq!(op, SPILL_OP_RUN_COMMIT),
    }
    spill.complete(true).unwrap();
}

/// Spill `held` whole.
fn spill_rows(
    spill: &mut RowSpill,
    held: Vec<OwnedWcolBatch>,
    runs: &mut HashMap<String, Vec<u8>>,
) {
    spill.start(held).unwrap();
    while spill.write().unwrap() {
        serve(spill, runs);
    }
}

/// The rows of the part being read back.
fn load(spill: &mut RowSpill, runs: &mut HashMap<String, Vec<u8>>) -> Vec<OwnedWcolBatch> {
    let mut rows = Vec::new();
    while let Some(batches) = spill.load().unwrap() {
        rows.extend(batches);
        serve(spill, runs);
    }
    rows
}

/// Rows spilled in turns come back once each, those of one key in one part, in the order they
/// came; and so when a part is split again as it is read back, its rows by their next digit.
#[test]
fn a_part_holds_its_keys_rows_in_the_order_they_came() {
    let key = |place: i64| place * 31 % 1000 - 1;
    for deep in [false, true] {
        let (mut spill, mut runs) = (RowSpill::new(vec![KEY], RunParts::Any), HashMap::new());
        for turn in 0..3 {
            let held = (0..4).map(|at| {
                let from = (turn * 4 + at) * 5000;
                rows(from..from + 5000, key)
            });
            spill_rows(&mut spill, held.collect(), &mut runs);
        }
        assert!(spill.has_split());
        let (mut parts, mut split) = (Vec::new(), 0);
        while spill.next_part() {
            let held = load(&mut spill, &mut runs);
            if deep && spill.level == 1 {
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

/// A part of one key does not split; nor does any once its hash's digits have run out.
#[test]
fn rows_of_one_hash_do_not_split() {
    let (mut spill, mut runs) = (RowSpill::new(vec![KEY], RunParts::Any), HashMap::new());
    assert!(spill.splits());
    spill_rows(&mut spill, vec![rows(0..100, |_| 7)], &mut runs);
    assert!(spill.next_part());
    assert!(!spill.splits());
    assert_eq!(load(&mut spill, &mut runs).len(), 1);
    assert!(!spill.next_part());
    spill.level = LEVELS;
    assert!(!spill.splits());
}

/// A run the host fails to write, or to read, fails for a retry.
#[test]
fn a_failed_operation_may_be_retried() {
    let (mut spill, mut runs) = (RowSpill::new(vec![KEY], RunParts::Any), HashMap::new());
    spill.start(vec![rows(0..100, |place| place)]).unwrap();
    assert!(spill.write().unwrap());
    let failed = spill.complete(false).unwrap_err();
    assert_eq!(failed.class(), ErrorClass::Retryable);
    let mut spill = RowSpill::new(vec![KEY], RunParts::Any);
    spill_rows(&mut spill, vec![rows(0..100, |place| place)], &mut runs);
    assert!(spill.next_part());
    assert!(spill.load().unwrap().unwrap().is_empty());
    assert_eq!(spill.host().op_code(), SPILL_OP_RUN_READ);
    let failed = spill.complete(false).unwrap_err();
    assert_eq!(failed.class(), ErrorClass::Retryable);
}
