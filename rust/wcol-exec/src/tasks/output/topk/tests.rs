use super::*;
use crate::kernels::filter::{mark_selected, BatchFilter};
use crate::kernels::sort::sort_rows;
use crate::program::types::KeyOrder;
use wcol_data::catalog::{CatalogColumn, ColumnKind, PhysicalType};

/// Rows of an id (column 0), a first key (1) and a second key (2), NULL where `None`.
fn batch(ids: &[i64], first: &[Option<i64>], second: &[Option<i64>]) -> OwnedWcolBatch {
    let split = |keys: &[Option<i64>]| -> (Vec<i64>, Vec<u8>) {
        keys.iter()
            .map(|key| (key.unwrap_or(0), u8::from(key.is_some())))
            .unzip()
    };
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, ids.to_vec(), vec![1; ids.len()]);
    let (values, nulls) = split(first);
    batch.push_i64_column(1, values, nulls);
    let (values, nulls) = split(second);
    batch.push_i64_column(2, values, nulls);
    batch.set_row_count(ids.len()).unwrap();
    batch
}

fn catalog() -> Vec<CatalogColumn> {
    ["id", "first", "second"]
        .iter()
        .map(|name| CatalogColumn {
            name: (*name).into(),
            kind: ColumnKind::Number,
            physical: PhysicalType::Int64,
            type_length: 0,
            logical: wcol_data::catalog::Logical::None,
            max_def: 1,
            max_rep: 0,
            null_free: false,
        })
        .collect()
}

fn key(column: u32, descending: bool, nulls_first: bool) -> RowSortKey {
    RowSortKey {
        column,
        order: KeyOrder {
            descending,
            nulls_first,
        },
    }
}

fn ids_of(batch: &OwnedWcolBatch) -> Vec<i64> {
    let mut room = Vec::new();
    match batch.view_with(&mut room).columns[0] {
        WcolColumn::I64 { values, .. } => values.iter().collect(),
        _ => panic!("ids are integers"),
    }
}

/// The top-k of `keys` after offering `batches`, whole.
fn offered(keys: &[RowSortKey], n: usize, batches: &[OwnedWcolBatch]) -> TopKOp {
    let mut op = TopKOp::new(keys.to_vec(), n);
    for batch in batches {
        let mut room = Vec::new();
        op.push_batch(&batch.view_with(&mut room), None, usize::MAX, 0)
            .unwrap();
    }
    op
}

fn compare(column: u32, op: CmpOp, value: i64) -> Predicate {
    Predicate::Compare {
        column,
        op,
        value: Literal::Int(value),
    }
}

#[test]
fn the_bound_is_the_worst_kept_first_key_once_n_are_kept() {
    let rows = [batch(
        &[0, 1, 2, 3, 4],
        &[Some(5), Some(1), Some(9), Some(3), Some(7)],
        &[None; 5],
    )];
    let bound = |keys: &[RowSortKey], n| offered(keys, n, &rows).bound();
    assert_eq!(
        bound(&[key(1, false, false)], 3),
        Some(compare(1, CmpOp::LtEq, 5))
    );
    assert_eq!(
        bound(&[key(1, true, false)], 3),
        Some(compare(1, CmpOp::GtEq, 5))
    );
    // Only the first key bounds: the second breaks ties on it.
    assert_eq!(
        bound(&[key(1, false, false), key(2, true, false)], 2),
        Some(compare(1, CmpOp::LtEq, 3))
    );
    assert_eq!(bound(&[key(1, false, false)], 6), None, "fewer than n kept");
    assert_eq!(bound(&[key(1, false, false)], 0), None, "nothing kept");
    // A comparison drops NULLs, which sort before every value here.
    assert_eq!(bound(&[key(1, false, true)], 3), None, "NULLs first");
}

#[test]
fn no_comparison_bounds_a_null_or_non_integer_first_key() {
    let nulls = [batch(&[0, 1, 2], &[Some(1), None, None], &[None; 3])];
    assert_eq!(offered(&[key(1, false, false)], 2, &nulls).bound(), None);
    let mut floats = OwnedWcolBatch::empty();
    floats.push_i64_column(0, vec![0, 1], vec![1, 1]);
    floats.push_f64_column(1, vec![0.5, 1.5], vec![1, 1]);
    floats.set_row_count(2).unwrap();
    let mut text = OwnedWcolBatch::empty();
    text.push_i64_column(0, vec![0, 1], vec![1, 1]);
    text.push_utf8_column(1, vec![0, 1, 2], b"ab".to_vec(), vec![1, 1]);
    text.set_row_count(2).unwrap();
    for rows in [floats, text] {
        assert_eq!(offered(&[key(1, false, false)], 1, &[rows]).bound(), None);
    }
}

/// A top-k offered only the rows its bound passes, the bound as it stood before each batch,
/// keeps the very rows, in the same order, that one offered every row keeps: ties on the first
/// key at the cut (values from a few), NULLs, either direction, one key or two.
#[test]
fn rows_the_bound_drops_are_never_kept() {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut below = |n: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % n
    };
    let catalog = catalog();
    let (mut dropped, mut offered_rows) = (0, 0);
    for seed in 0..400 {
        let value = |below: &mut dyn FnMut(u64) -> u64| match below(6) {
            0 => None,
            _ => Some(below(5) as i64 - 2),
        };
        let mut next_id = 0;
        let batches: Vec<OwnedWcolBatch> = (0..1 + below(6))
            .map(|_| {
                let rows = below(40) as usize;
                let ids: Vec<i64> = (next_id..next_id + rows as i64).collect();
                next_id += rows as i64;
                let first: Vec<_> = (0..rows).map(|_| value(&mut below)).collect();
                let second: Vec<_> = (0..rows).map(|_| value(&mut below)).collect();
                batch(&ids, &first, &second)
            })
            .collect();
        let mut keys = vec![key(1, below(2) == 1, below(4) == 0)];
        if below(2) == 1 {
            keys.push(key(2, below(2) == 1, below(2) == 1));
        }
        let n = below(12) as usize;
        let mut bounded = TopKOp::new(keys.clone(), n);
        for rows in &batches {
            let mut room = Vec::new();
            let view = rows.view_with(&mut room);
            let passed = bounded.bound().map(|bound| {
                let mut filter = BatchFilter::from_predicates(&[bound], &catalog, view.row_count)
                    .unwrap()
                    .unwrap();
                let mut mask = Vec::new();
                mark_selected(&mut mask, None, view.row_count);
                filter.retain(&view, &mut mask).unwrap();
                mask
            });
            let words = passed.as_deref();
            let kept = words.map_or(view.row_count, |w| {
                w.iter().map(|word| word.count_ones() as usize).sum()
            });
            dropped += view.row_count - kept;
            offered_rows += view.row_count;
            bounded.push_batch(&view, words, usize::MAX, 0).unwrap();
        }
        let every = offered(&keys, n, &batches).finish().unwrap();
        let got = bounded.finish().unwrap();
        assert_eq!(
            got.as_ref().map(ids_of),
            every.as_ref().map(ids_of),
            "seed {seed}: {keys:?}, n {n}"
        );
    }
    assert!(
        dropped * 4 > offered_rows,
        "the bound dropped {dropped} of {offered_rows} rows"
    );
}

/// A top-k stops at the row it cannot keep in its room, saying what it needs; offered the same
/// batch again with that room, it goes on from that row, and keeps the rows it would have kept
/// with room to spare.
#[test]
fn a_top_k_short_of_room_stops_and_goes_on_from_the_same_row() {
    let ids: Vec<i64> = (0..40).collect();
    let firsts: Vec<_> = ids.iter().map(|id| Some(id * 7 % 40)).collect();
    let rows = [batch(&ids, &firsts, &[None; 40])];
    let keys = [key(1, false, false)];
    let mut op = TopKOp::new(keys.to_vec(), 10);
    let (mut room, mut asks, mut from) = (0, 0, 0);
    let mut columns = Vec::new();
    let view = rows[0].view_with(&mut columns);
    while let Offered::Needs { bytes, row } = op.push_batch(&view, None, room, from).unwrap() {
        assert!(bytes > room, "{bytes} past {room}");
        assert!(row >= from, "row {row} from {from}");
        (room, asks, from) = (bytes, asks + 1, row);
    }
    assert!(asks >= 10, "each row kept grows its room: {asks} asks");
    let every = offered(&keys, 10, &rows).finish().unwrap();
    assert_eq!(
        op.finish().unwrap().as_ref().map(ids_of),
        every.as_ref().map(ids_of)
    );
}

#[test]
fn a_top_k_is_the_sort_then_the_limit_for_every_n() {
    let keys = [Some(5i64), None, Some(1), Some(5), Some(-2), Some(1), None];
    let batch = batch(&[0, 1, 2, 3, 4, 5, 6], &keys, &[None; 7]);
    let batches = std::slice::from_ref(&batch);
    let descending = [key(1, true, false)];
    let sorted = ids_of(&sort_rows(batches, &descending).unwrap());
    for n in 0..=keys.len() {
        let top = TopKOp::take(descending.to_vec(), n, batches).unwrap();
        assert_eq!(ids_of(&top), sorted[..n], "top {n}");
    }
}

#[test]
fn a_top_k_orders_strings_as_the_sort_does_across_batches() {
    let batch = |ids: &[i64], keys: &[Option<&str>]| {
        let (mut offsets, mut bytes) = (vec![0u32], Vec::new());
        for key in keys {
            bytes.extend_from_slice(key.unwrap_or("").as_bytes());
            offsets.push(bytes.len() as u32);
        }
        let nulls = keys.iter().map(|key| u8::from(key.is_some())).collect();
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, ids.to_vec(), vec![1; ids.len()]);
        batch.push_utf8_column(1, offsets, bytes, nulls);
        batch.set_row_count(ids.len()).unwrap();
        batch
    };
    // Bytes order ('ab' before 'b', 'Å' after 'z'), NULLs last, equal keys in arrival order.
    let batches = [
        batch(&[0, 1, 2], &[Some("b"), None, Some("ab")]),
        batch(
            &[3, 4, 5, 6],
            &[Some("Ålpha"), Some(""), Some("ab"), Some("z")],
        ),
    ];
    let ascending = [key(1, false, false)];
    let sorted = ids_of(&sort_rows(&batches, &ascending).unwrap());
    assert_eq!(sorted, [4, 2, 5, 0, 6, 3, 1]);
    for n in 0..=sorted.len() {
        let top = TopKOp::take(ascending.to_vec(), n, &batches).unwrap();
        assert_eq!(ids_of(&top), sorted[..n], "top {n}");
    }
}
