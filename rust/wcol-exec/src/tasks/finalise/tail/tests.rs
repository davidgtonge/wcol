use super::*;
use crate::program::types::{KeyOrder, SortKey, SortTarget};
use wcol_data::{utf8_span, WcolColumn};

const ID: u32 = 7;

/// A batch of one text column, `ID`.
fn texts(values: &[&str]) -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    let mut offsets = vec![0];
    for value in values {
        offsets.push(offsets[offsets.len() - 1] + value.len() as u32);
    }
    let bytes = values.concat().into_bytes();
    batch.push_utf8_column(ID, offsets, bytes, vec![1; values.len()]);
    batch.set_row_count(values.len()).unwrap();
    batch
}

/// A batch of one integer column, `ID`.
fn integers(values: &[i64]) -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(ID, values.to_vec(), vec![1; values.len()]);
    batch.set_row_count(values.len()).unwrap();
    batch
}

/// What a tail of `steps` sends on of `batches`: each row's `ID`, as text.
fn sent(steps: &[CoordinatorStep], batches: Vec<OwnedWcolBatch>) -> Vec<String> {
    let steps: Vec<&CoordinatorStep> = steps.iter().collect();
    let mut tail = Tail::open(&steps, Sees::Whole, 1 << 16).unwrap();
    for batch in batches {
        tail.push(batch).unwrap();
    }
    tail.end_now().unwrap();
    let RowSink::Coordinator(egress) = &mut tail.sink else {
        panic!("a tail without a sink step sends row frames");
    };
    let mut frames = RowBatchWcsIngress::new();
    frames.feed(&egress.drain_to_vec().unwrap()).unwrap();
    frames.finish_feed().unwrap();
    let mut rows = Vec::new();
    for mut batch in frames.take_batches() {
        batch.expand_dicts(&[ID]).unwrap();
        let mut view = Vec::new();
        let view = batch.view_with(&mut view);
        for row in 0..view.row_count {
            rows.push(match &view.columns[0] {
                WcolColumn::I64 { values, .. } => values.get(row).to_string(),
                WcolColumn::Utf8 {
                    offsets,
                    lengths,
                    bytes,
                    ..
                } => String::from_utf8(utf8_span(offsets, *lengths, bytes, row).to_vec()).unwrap(),
                _ => panic!("text or integers"),
            });
        }
    }
    rows
}

fn by_id() -> CoordinatorStep {
    CoordinatorStep::Sort(vec![SortKey {
        target: SortTarget::Column(ID),
        order: KeyOrder::ASCENDING,
    }])
}

/// `ORDER BY` a VARCHAR of digits orders it as bytes, as DuckDB does, though one value is
/// past `i64`.
#[test]
fn scanned_text_that_spells_integers_sorts_as_bytes() {
    let rows = sent(
        &[by_id()],
        vec![texts(&["9", "10", "99999999999999999999"])],
    );
    assert_eq!(rows, ["10", "9", "99999999999999999999"]);
}

/// A range sort parts its rows by their text's bytes, and each part sorts its own: one after
/// another they are in order, though only one part holds a value past `i64`.
#[test]
fn range_parts_of_text_that_spells_integers_are_in_order_together() {
    let mut all = vec!["2", "60", "10", "99999999999999999999", "9", "123"];
    let (low, high): (Vec<&str>, Vec<&str>) = all.iter().partition(|value| **value < "5");
    let mut rows = sent(&[by_id()], vec![texts(&low)]);
    rows.extend(sent(&[by_id()], vec![texts(&high)]));
    all.sort_unstable();
    assert_eq!(rows, all);
}

/// Window tasks send an integer sum as `i64`, or as exact text where one of theirs outgrew
/// it: the plan says the column is one, and the root orders it as integers.
#[test]
fn integer_sums_the_plan_names_sort_as_integers() {
    let steps = [CoordinatorStep::IntegerSums(vec![ID]), by_id()];
    let batches = vec![texts(&["99999999999999999999", "10"]), integers(&[9, -3])];
    let rows = sent(&steps, batches);
    assert_eq!(rows, ["-3", "9", "10", "99999999999999999999"]);
}
