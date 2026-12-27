use super::*;
use crate::{DictEntries, DictRef, Entry, FloatValues, IntValues};
use std::sync::Arc;

/// A column of a row stream is a dictionary's ids in one frame and plain values in the next,
/// of another width: both join one batch, whichever comes first.
#[test]
fn a_dictionarys_rows_and_plain_ones_append_to_one_batch() {
    let nulls = || vec![1, 0, 1];
    let entries = [5i32, -6].iter().flat_map(|v| v.to_le_bytes()).collect();
    let dict = DictionaryValues {
        scope: 0,
        column: 7,
        entries: DictEntries::Int32(Arc::new(entries)),
    };
    let mut ids = OwnedWcolBatch::empty();
    ids.push_dict_id_column(7, vec![1, 9, 0], nulls(), dict);
    ids.set_row_count(3).unwrap();
    let mut plain = OwnedWcolBatch::empty();
    plain.push_i64_column(7, vec![1 << 40, 0, 3], nulls());
    plain.set_row_count(3).unwrap();
    let values = |batches: [&OwnedWcolBatch; 2]| {
        let mut all = batches[0].with_room(1).unwrap();
        for batch in batches {
            all.append(batch).unwrap();
        }
        assert_eq!(all.row_count(), 6);
        let column = all.into_columns().remove(0);
        match column.data {
            OwnedData::I64(values) => (values, column.nulls),
            _ => panic!("an integer column"),
        }
    };
    let present = [nulls(), nulls()].concat();
    let (small, large) = ([-6, 0, 5], [1 << 40, 0, 3]);
    let wide = |rows: [[i64; 3]; 2]| (IntVec::I64(rows.concat()), present.clone());
    assert_eq!(values([&ids, &plain]), wide([small, large]));
    assert_eq!(values([&plain, &ids]), wide([large, small]));
    // One width stays as it is.
    let narrow = IntVec::I32(vec![-6, 0, 5, -6, 0, 5]);
    assert_eq!(values([&ids, &ids]), (narrow, present.clone()));
}

/// A view that holds one column twice, as `SELECT a AS x, a AS y` does, gives both.
#[test]
fn a_column_held_twice_is_copied_twice() {
    let column = WcolColumn::I64 {
        column: 3,
        values: crate::IntValues::I32(&[5, 6, 7]),
        nulls: &[1, 0, 1],
    };
    let view = WcolBatch {
        row_count: 3,
        dict_scope: 0,
        columns: &[column, column],
    };
    let mut views = Vec::new();
    let rows = OwnedWcolBatch::from_view(&view, Some(&[0b110])).unwrap();
    let rows = OwnedWcolBatch::concat(&[&rows, &rows]).unwrap();
    for column in rows.view_with(&mut views).columns {
        let WcolColumn::I64 { values, nulls, .. } = *column else {
            panic!("an integer column")
        };
        assert_eq!(nulls, [0, 1, 0, 1]);
        assert_eq!((values.get(1), values.get(3)), (7, 7));
    }
    assert_eq!(views.len(), 2);
}

/// Rows copied from a view, all of them or the selected ones, keep their width, and a
/// numeric dictionary expands at its entries' width: an owned batch widens a column only to
/// hold rows of two widths.
#[test]
fn copies_and_expansions_keep_the_physical_width() {
    use crate::{DictEntries, FloatValues, IntValues};
    let int32 = [5i32, -6, 7];
    let float32 = [0.5f32, -1.0, 2.25];
    let bools = [1u8, 0, 1];
    let nulls = [1u8, 1, 0];
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I32(&int32),
            nulls: &nulls,
        },
        WcolColumn::F64 {
            column: 1,
            values: FloatValues::F32(&float32),
            nulls: &nulls,
        },
        WcolColumn::I64 {
            column: 2,
            values: IntValues::Bools(&bools),
            nulls: &nulls,
        },
    ];
    let view = WcolBatch {
        row_count: 3,
        dict_scope: 0,
        columns: &columns,
    };
    for (selected, rows) in [(None, 0..3), (Some(&[0b110][..]), 1..3)] {
        let out = OwnedWcolBatch::from_view(&view, selected).unwrap();
        let mut buf = Vec::new();
        let got = out.view_with(&mut buf);
        let want = columns.map(|column| match column {
            WcolColumn::I64 { column, values, .. } => WcolColumn::I64 {
                column,
                values: values.slice(rows.clone()),
                nulls: &nulls[rows.clone()],
            },
            WcolColumn::F64 { column, values, .. } => WcolColumn::F64 {
                column,
                values: values.slice(rows.clone()),
                nulls: &nulls[rows.clone()],
            },
            other => other,
        });
        assert_eq!(got.columns, want);
    }

    let entries: Vec<u8> = [10i32, -20].iter().flat_map(|v| v.to_le_bytes()).collect();
    let mut batch = OwnedWcolBatch::empty();
    let dict = DictionaryValues {
        scope: 0,
        column: 4,
        entries: DictEntries::Int32(Arc::new(entries)),
    };
    batch.push_dict_id_column(4, vec![1, 0, 1], nulls.to_vec(), dict);
    batch.set_row_count(3).unwrap();
    batch.expand_dicts(&[4]).unwrap();
    let mut buf = Vec::new();
    let WcolColumn::I64 { values, .. } = batch.view_with(&mut buf).columns[0] else {
        panic!("an expanded integer column");
    };
    assert_eq!(values, IntValues::I32(&[-20, 10, 0]));
}

/// A view's rows that mask words select are copied in order, text with its offsets, and a
/// shared dictionary is shared, not copied.
#[test]
fn from_view_copies_the_rows_its_words_select() {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, vec![10, 11, 12, 13], vec![1, 1, 0, 1]);
    let dictionary = DictionaryValues {
        scope: 2,
        column: 1,
        entries: DictEntries::byte_arrays(&[b"a", b"b"]),
    };
    batch.push_dict_id_column(1, vec![0, 1, 1, 0], vec![1; 4], dictionary);
    batch.push_utf8_column(
        2,
        vec![0, 1, 3, 6, 10],
        b"abbcccdddd".to_vec(),
        vec![1, 0, 1, 1],
    );
    batch.set_row_count(4).unwrap();
    let mut columns = Vec::new();
    let view = batch.view_with(&mut columns);
    let out = OwnedWcolBatch::from_view(&view, Some(&[0b1010])).unwrap();
    let mut out_columns = Vec::new();
    let out_view = out.view_with(&mut out_columns);
    assert_eq!(out_view.row_count, 2);
    let WcolColumn::I64 { values, .. } = out_view.columns[0] else {
        panic!("{:?}", out_view.columns[0]);
    };
    assert_eq!(values, crate::IntValues::I64(&[11, 13]));
    let WcolColumn::Utf8 {
        offsets,
        lengths: None,
        bytes,
        nulls,
        ..
    } = out_view.columns[2]
    else {
        panic!("{:?}", out_view.columns[2]);
    };
    assert_eq!(
        (offsets, bytes, nulls),
        (&[0, 2, 6][..], &b"bbdddd"[..], &[0, 1][..])
    );
    let (
        WcolColumn::DictId {
            dictionary: kept, ..
        },
        WcolColumn::DictId { dictionary, .. },
    ) = (out_view.columns[1], view.columns[1])
    else {
        panic!("dictionary columns");
    };
    let bytes = |dictionary: DictRef<'_>| match dictionary {
        DictRef::Shared(values) => match &values.entries {
            DictEntries::Bytes { bytes, .. } => Arc::as_ptr(bytes),
            _ => panic!("byte entries"),
        },
        DictRef::Lent { .. } => panic!("an owned batch shares its dictionaries"),
    };
    assert_eq!(bytes(kept), bytes(dictionary));
}

/// The text of a view's selected rows, counted before they are copied, is what their copy
/// holds of strings, exactly, lent from a page or packed, and what expanding its dictionary
/// ids to plain values adds.
#[test]
fn a_copy_holds_exactly_the_text_counted_before_it() {
    let page = b"https://example.com/onetwothree";
    let (starts, lengths) = ([0u32, 8, 20, 0], [8u32, 12, 11, 0]);
    let nulls = [1u8, 1, 1, 0];
    let dictionary = DictionaryValues {
        scope: 0,
        column: 1,
        entries: DictEntries::byte_arrays(&[&b"short"[..], &b"a longer entry"[..]]),
    };
    // A NULL row's id indexes nothing.
    let ids = [1u32, 0, 1, 7];
    let columns = [
        WcolColumn::Utf8 {
            column: 0,
            offsets: &starts,
            lengths: Some(&lengths),
            bytes: page,
            nulls: &nulls,
        },
        WcolColumn::DictId {
            column: 1,
            ids: &ids,
            nulls: &nulls,
            dictionary: DictRef::Shared(&dictionary),
        },
    ];
    let view = WcolBatch {
        row_count: 4,
        dict_scope: 0,
        columns: &columns,
    };
    let strings = |batch: &OwnedWcolBatch, at: usize| match &batch.columns[at].data {
        OwnedData::Utf8 { bytes, .. } => (bytes.len(), bytes.capacity()),
        _ => panic!("a string column"),
    };
    for (selected, text, entries) in [(None, 31, 33), (Some(&[0b0110][..]), 23, 19)] {
        assert_eq!(OwnedWcolBatch::text_bytes(&view, selected), text + entries);
        let mut copy = OwnedWcolBatch::from_view(&view, selected).unwrap();
        assert_eq!(strings(&copy, 0), (text, text));
        copy.expand_dicts(&[1]).unwrap();
        assert_eq!(strings(&copy, 1), (entries, entries));
    }
}

/// A refilled batch holds only its new rows, under their dictionary and scope. A column of
/// the same kind and width keeps its room; one whose kind changed is built again.
#[test]
fn a_refill_keeps_each_column_s_room_and_takes_the_new_dictionary() {
    let source = |scope: u32, words: &[&[u8]], text: bool| {
        let mut batch = OwnedWcolBatch::empty();
        batch.set_scope(scope);
        batch.push_i64_column(0, vec![10 + i64::from(scope), 20], vec![1, 0]);
        let dictionary = DictionaryValues {
            scope,
            column: 1,
            entries: DictEntries::byte_arrays(words),
        };
        batch.push_dict_id_column(1, vec![1, 0], vec![1, 1], dictionary);
        match text {
            true => batch.push_utf8_column(2, vec![0, 3, 5], b"abcde".to_vec(), vec![1, 1]),
            false => batch.push_i64_column(2, vec![7, 8], vec![1, 1]),
        }
        batch.set_row_count(2).unwrap();
        batch
    };
    let room = |batch: &OwnedWcolBatch| {
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        let WcolColumn::I64 { values, .. } = view.columns[0] else {
            panic!("{:?}", view.columns[0]);
        };
        let crate::IntValues::I64(values) = values else {
            panic!("{values:?}");
        };
        values.as_ptr()
    };
    let first = source(3, &[b"x", b"y"], true);
    let mut batch = OwnedWcolBatch::empty();
    batch
        .refill_from(&first.view_with(&mut Vec::new()), &[0])
        .unwrap();
    let kept = room(&batch);

    let second = source(4, &[b"p", b"q"], false);
    batch
        .refill_from(&second.view_with(&mut Vec::new()), &[1])
        .unwrap();
    assert_eq!(room(&batch), kept, "the same column keeps its room");
    assert_eq!((batch.row_count(), batch.dict_scope()), (1, 4));
    let mut columns = Vec::new();
    let view = batch.view_with(&mut columns);
    let WcolColumn::DictId {
        ids, dictionary, ..
    } = view.columns[1]
    else {
        panic!("{:?}", view.columns[1]);
    };
    assert_eq!(ids, &[0]);
    assert_eq!(dictionary.as_entries().get(0), Some(Entry::Bytes(b"p")));
    let WcolColumn::I64 { values, nulls, .. } = view.columns[2] else {
        panic!("text became numbers: {:?}", view.columns[2]);
    };
    assert_eq!((values, nulls), (crate::IntValues::I64(&[8]), &[1][..]));
    let WcolColumn::I64 { values, nulls, .. } = view.columns[0] else {
        panic!("{:?}", view.columns[0]);
    };
    assert_eq!((values, nulls), (crate::IntValues::I64(&[20]), &[0][..]));
}

/// An INT32 column's rows are held at 32 bits where a page had a dictionary and at 64 where
/// it had none, and a FLOAT's likewise: together they are at 64, whichever comes first.
#[test]
fn rows_with_a_dictionary_and_without_concatenate_at_64_bits() {
    let resolved = |entries: DictEntries| {
        let dict = DictionaryValues {
            scope: 1,
            column: 0,
            entries,
        };
        let mut ids = OwnedWcolBatch::empty();
        ids.push_dict_id_column(0, vec![1, 9, 0], vec![1, 0, 1], dict);
        ids.set_row_count(3).unwrap();
        let mut rows = OwnedWcolBatch::empty();
        rows.refill_resolved(&ids.view_with(&mut Vec::new()), &[0, 1, 2])
            .unwrap();
        rows
    };
    let plain = |push: &dyn Fn(&mut OwnedWcolBatch)| {
        let mut rows = OwnedWcolBatch::empty();
        push(&mut rows);
        rows.set_row_count(2).unwrap();
        rows
    };
    let both = |a: &OwnedWcolBatch, b: &OwnedWcolBatch| {
        [[a, b], [b, a]].map(|rows| OwnedWcolBatch::concat(&rows).unwrap())
    };
    let nulls: [&[u8]; 2] = [&[1, 0, 1, 1, 0], &[1, 0, 1, 0, 1]];

    let int32 = [7i32, -5].iter().flat_map(|v| v.to_le_bytes()).collect();
    let ints = both(
        &resolved(DictEntries::Int32(Arc::new(int32))),
        &plain(&|rows| rows.push_i64_column(0, vec![1 << 40, 0], vec![1, 0])),
    );
    let want = [[-5, 0, 7, 1 << 40, 0], [1 << 40, 0, -5, 0, 7]];
    for ((rows, want), nulls) in ints.iter().zip(&want).zip(nulls) {
        let want = WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(want),
            nulls,
        };
        assert_eq!(rows.view_with(&mut Vec::new()).columns, [want]);
    }

    let float = [2f32, 0.5].iter().flat_map(|v| v.to_le_bytes()).collect();
    let floats = both(
        &resolved(DictEntries::Float(Arc::new(float))),
        &plain(&|rows| rows.push_f64_column(0, vec![0.1, 0.0], vec![1, 0])),
    );
    let want = [[0.5, 0.0, 2.0, 0.1, 0.0], [0.1, 0.0, 0.5, 0.0, 2.0]];
    for ((rows, want), nulls) in floats.iter().zip(&want).zip(nulls) {
        let want = WcolColumn::F64 {
            column: 0,
            values: FloatValues::F64(want),
            nulls,
        };
        assert_eq!(rows.view_with(&mut Vec::new()).columns, [want]);
    }
}

/// A resolved refill copies its row out of the row's dictionary, keeping none alive, and
/// adds at most the row's bound to the heap; such rows concatenate into one plain batch, in
/// the order given, its room exact.
#[test]
fn resolved_rows_keep_no_dictionary_and_concatenate_in_order() {
    let dictionary = DictionaryValues {
        scope: 1,
        column: 1,
        entries: DictEntries::byte_arrays(&[&b"short"[..], b"a longer string"]),
    };
    let mut source = OwnedWcolBatch::empty();
    source.push_i64_column(0, vec![1, 2, 3], vec![1, 0, 1]);
    source.push_dict_id_column(1, vec![1, 0, 1], vec![1, 1, 0], dictionary);
    source.push_utf8_column(2, vec![0, 2, 2, 5], b"abcde".to_vec(), vec![1, 1, 1]);
    source.set_row_count(3).unwrap();
    let mut columns = Vec::new();
    let view = source.view_with(&mut columns);
    let rows: Vec<OwnedWcolBatch> = [2, 0, 1]
        .into_iter()
        .map(|row| {
            let mut kept = OwnedWcolBatch::empty();
            let before = kept.heap_bytes();
            kept.refill_resolved(&view, &[row]).unwrap();
            let grew = kept.heap_bytes() - before;
            assert!(
                grew <= OwnedWcolBatch::row_heap_bound(&view, row),
                "row {row}"
            );
            kept
        })
        .collect();
    let all = OwnedWcolBatch::concat(&rows.iter().collect::<Vec<_>>()).unwrap();
    // Refilled with a row that fits, a batch keeps each column's room.
    let mut kept = OwnedWcolBatch::empty();
    kept.refill_resolved(&view, &[0]).unwrap();
    let room = kept.heap_bytes();
    kept.refill_resolved(&view, &[1]).unwrap();
    assert_eq!(kept.heap_bytes(), room);

    let mut want = OwnedWcolBatch::empty();
    want.push_i64_column(0, vec![3, 1, 2], vec![1, 1, 0]);
    let strings = b"a longer stringshort".to_vec();
    want.push_utf8_column(1, vec![0, 0, 15, 20], strings, vec![0, 1, 1]);
    want.push_utf8_column(2, vec![0, 3, 5, 5], b"cdeab".to_vec(), vec![1, 1, 1]);
    want.set_row_count(3).unwrap();
    let (mut got_columns, mut want_columns) = (Vec::new(), Vec::new());
    assert_eq!(
        all.view_with(&mut got_columns).columns,
        want.view_with(&mut want_columns).columns
    );
    let plain = |col: &OwnedColumn| col.plain_bytes(all.row_count());
    let columns: usize = all.columns.iter().map(plain).sum();
    assert_eq!(all.heap_bytes(), all.heap_bytes_besides_columns() + columns);
    // Gathered, it holds the widest column's copy besides.
    let widest = all.columns.iter().map(plain).max().unwrap();
    assert_eq!(all.gather_bytes(|_| true), all.heap_bytes() + widest);
    let mut rest = all.clone();
    assert_eq!(rest.last_column(), want.last_column());
    rest.drop_last_column();
    let kept = rest.columns.len();
    assert_eq!(
        rest.view_with(&mut got_columns).columns,
        &want.view_with(&mut want_columns).columns[..kept]
    );
}

/// Text past the 4 GiB a column's offsets reach is WCOL's limit on valid rows, refused and
/// not a bug, before its room is asked for: a megabyte string, plain or a dictionary's,
/// gathered or joined 4097 times.
#[test]
fn text_past_4_gib_is_refused() {
    use crate::error::ErrorClass;
    let text = vec![b'a'; 1 << 20];
    let mut plain = OwnedWcolBatch::empty();
    plain.push_utf8_column(7, vec![0, 1 << 20], text.clone(), vec![1]);
    plain.set_row_count(1).unwrap();
    let dict = DictionaryValues {
        scope: 0,
        column: 7,
        entries: DictEntries::Bytes {
            ends: Arc::new(vec![1 << 20]),
            bytes: Arc::new(text),
        },
    };
    let mut ids = OwnedWcolBatch::empty();
    ids.push_dict_id_column(7, vec![0], vec![1], dict);
    ids.set_row_count(1).unwrap();
    let refused = |result: WcolResult<()>, what: &str| {
        let err = result.unwrap_err();
        assert_eq!((err.class(), err.as_str()), (ErrorClass::Refused, what));
    };
    let rows = vec![0; 4097];
    let mut views = Vec::new();
    for batch in [&plain, &ids] {
        let view = batch.view_with(&mut views);
        let mut out = OwnedWcolBatch::empty();
        refused(out.refill_resolved(&view, &rows), "utf8 gather overflow");
        let joined = OwnedWcolBatch::concat(&vec![batch; 4097]);
        refused(joined.map(drop), "a batch of text past 4 GiB");
        refused(
            batch.with_room(4097).map(drop),
            "a batch of text past 4 GiB",
        );
    }
    let mut out = OwnedWcolBatch::empty();
    let gathered = out.refill_from(&plain.view_with(&mut views), &rows);
    refused(gathered, "utf8 gather overflow");
}

/// The text of rows that share a dictionary entry is counted past 4 GiB without wrapping: a
/// megabyte entry that 4097 rows have, in two columns. Where `usize` is 32 bits the count is
/// the most it holds, so a copy asks for more room than there is instead of too little.
#[test]
fn text_counted_past_4_gib_does_not_wrap() {
    let dictionary = DictionaryValues {
        scope: 0,
        column: 7,
        entries: DictEntries::Bytes {
            ends: Arc::new(vec![1 << 20]),
            bytes: Arc::new(vec![b'a'; 1 << 20]),
        },
    };
    let (ids, nulls) = (vec![0; 4097], vec![1; 4097]);
    let column = WcolColumn::DictId {
        column: 7,
        ids: &ids,
        nulls: &nulls,
        dictionary: DictRef::Shared(&dictionary),
    };
    let view = WcolBatch {
        row_count: 4097,
        dict_scope: 0,
        columns: &[column, column],
    };
    let counted = |text: u64| usize::try_from(text).unwrap_or(usize::MAX);
    let all = OwnedWcolBatch::text_bytes(&view, None);
    assert_eq!(all, counted((2 * 4097) << 20));
    let but_one = [vec![u32::MAX; 128], vec![0]].concat();
    let selected = OwnedWcolBatch::text_bytes(&view, Some(&but_one));
    assert_eq!(selected, counted((2 * 4096) << 20));
}

/// Every kind of column must hold a value and a presence for each row, no rows included: a
/// batch of none used to take columns that had some, and a number's nulls were not counted.
#[test]
fn a_row_count_its_columns_do_not_hold_is_refused() {
    let dictionary = || DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::int64(&[5]),
    };
    // A column of `values` rows and `nulls` presences.
    type Push = fn(&mut OwnedWcolBatch, usize, usize, DictionaryValues);
    let kinds: [Push; 4] = [
        |batch, values, nulls, _| batch.push_i64_column(0, vec![0; values], vec![1; nulls]),
        |batch, values, nulls, _| batch.push_f64_column(0, vec![0.0; values], vec![1; nulls]),
        |batch, values, nulls, _| {
            batch.push_utf8_column(0, vec![0; values + 1], Vec::new(), vec![1; nulls])
        },
        |batch, values, nulls, dictionary| {
            batch.push_dict_id_column(0, vec![0; values], vec![1; nulls], dictionary)
        },
    ];
    for push in kinds {
        for (values, nulls, rows, aligned) in [
            (2, 2, 2, true),
            (0, 0, 0, true),
            (2, 2, 0, false),
            (2, 0, 2, false),
            (2, 1, 2, false),
            (1, 2, 2, false),
            (2, 2, 1, false),
        ] {
            let mut batch = OwnedWcolBatch::empty();
            push(&mut batch, values, nulls, dictionary());
            let set = batch.set_row_count(rows);
            assert_eq!(set.is_ok(), aligned, "{values} {nulls} {rows}");
            assert_eq!(batch.row_count(), if aligned { rows } else { 0 });
        }
    }
}
