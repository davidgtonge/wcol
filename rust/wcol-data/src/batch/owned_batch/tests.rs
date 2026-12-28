use super::*;
use crate::error::ErrorClass;
use crate::{DictEntries, DictRef, Entry, FloatValues, IntValues};
use std::sync::Arc;

/// A column of a row stream is a dictionary's ids in one frame and plain values in the next,
/// of another width: both join one batch, whichever comes first.
#[test]
fn a_dictionarys_rows_and_plain_ones_append_to_one_batch() {
    let present = || vec![1, 0, 1];
    let entries = [5i32, -6].iter().flat_map(|v| v.to_le_bytes()).collect();
    let dict = DictEntries::Int32(Arc::new(entries));
    let ids = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
        7,
        vec![1, 9, 0],
        present(),
        dict,
    )])
    .unwrap();
    let plain =
        OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(7, vec![1 << 40, 0, 3], present())])
            .unwrap();
    let values = |batches: [&OwnedWcolBatch; 2]| {
        let mut all = batches[0].with_room(1).unwrap();
        for batch in batches {
            all.append(batch).unwrap();
        }
        assert_eq!(all.row_count(), 6);
        let column = all.into_columns().remove(0);
        match column.data {
            OwnedData::I64(values) => (values, column.present),
            _ => panic!("an integer column"),
        }
    };
    let present = [present(), present()].concat();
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
        present: &[1, 0, 1],
    };
    let columns = [column, column];
    let view = WcolBatch::new(3, 0, &columns).unwrap();
    let mut views = Vec::new();
    let rows = OwnedWcolBatch::from_view(&view, Some(&[0b110])).unwrap();
    let rows = OwnedWcolBatch::concat(&[&rows, &rows]).unwrap();
    for column in rows.view_with(&mut views).columns {
        let WcolColumn::I64 {
            values, present, ..
        } = *column
        else {
            panic!("an integer column")
        };
        assert_eq!(present, [0, 1, 0, 1]);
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
    let present = [1u8, 1, 0];
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I32(&int32),
            present: &present,
        },
        WcolColumn::F64 {
            column: 1,
            values: FloatValues::F32(&float32),
            present: &present,
        },
        WcolColumn::I64 {
            column: 2,
            values: IntValues::Bools(&bools),
            present: &present,
        },
    ];
    let view = WcolBatch::new(3, 0, &columns).unwrap();
    for (selected, rows) in [(None, 0..3), (Some(&[0b110][..]), 1..3)] {
        let out = OwnedWcolBatch::from_view(&view, selected).unwrap();
        let mut buf = Vec::new();
        let got = out.view_with(&mut buf);
        let want = columns.map(|column| match column {
            WcolColumn::I64 { column, values, .. } => WcolColumn::I64 {
                column,
                values: values.slice(rows.clone()),
                present: &present[rows.clone()],
            },
            WcolColumn::F64 { column, values, .. } => WcolColumn::F64 {
                column,
                values: values.slice(rows.clone()),
                present: &present[rows.clone()],
            },
            other => other,
        });
        assert_eq!(got.columns, want);
    }

    let entries: Vec<u8> = [10i32, -20].iter().flat_map(|v| v.to_le_bytes()).collect();
    let dict = DictEntries::Int32(Arc::new(entries));
    let mut batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
        4,
        vec![1, 0, 1],
        present.to_vec(),
        dict,
    )])
    .unwrap();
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
    let mut columns = vec![OwnedColumn::i64(0, vec![10, 11, 12, 13], vec![1, 1, 0, 1])];
    let dictionary = DictEntries::byte_arrays(&[b"a", b"b"]);
    columns.push(OwnedColumn::dict_id(
        1,
        vec![0, 1, 1, 0],
        vec![1; 4],
        dictionary,
    ));
    columns.push(OwnedColumn::utf8(
        2,
        vec![0, 1, 3, 6, 10],
        b"abbcccdddd".to_vec(),
        vec![1, 0, 1, 1],
    ));
    let batch = OwnedWcolBatch::of_columns(columns).unwrap();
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
        present,
        ..
    } = out_view.columns[2]
    else {
        panic!("{:?}", out_view.columns[2]);
    };
    assert_eq!(
        (offsets, bytes, present),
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
        DictRef::Shared(values) => match values {
            DictEntries::Bytes { bytes, .. } => Arc::as_ptr(bytes),
            _ => panic!("byte entries"),
        },
        DictRef::Lent(_) => panic!("an owned batch shares its dictionaries"),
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
    let present = [1u8, 1, 1, 0];
    let dictionary = DictEntries::byte_arrays(&[&b"short"[..], &b"a longer entry"[..]]);
    // A NULL row's id indexes nothing.
    let ids = [1u32, 0, 1, 7];
    let columns = [
        WcolColumn::Utf8 {
            column: 0,
            offsets: &starts,
            lengths: Some(&lengths),
            bytes: page,
            present: &present,
        },
        WcolColumn::DictId {
            column: 1,
            ids: &ids,
            present: &present,
            dictionary: DictRef::Shared(&dictionary),
        },
    ];
    let view = WcolBatch::new(4, 0, &columns).unwrap();
    let strings = |batch: &OwnedWcolBatch, at: usize| match &batch.columns[at].data {
        OwnedData::Utf8 { bytes, .. } => (bytes.len(), bytes.capacity()),
        _ => panic!("a string column"),
    };
    for (selected, text, entries) in [(None, 31, 33), (Some(&[0b0110][..]), 23, 19)] {
        assert_eq!(view.text_bytes(selected), text + entries);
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
        let mut columns = vec![OwnedColumn::i64(
            0,
            vec![10 + i64::from(scope), 20],
            vec![1, 0],
        )];
        let dictionary = DictEntries::byte_arrays(words);
        columns.push(OwnedColumn::dict_id(1, vec![1, 0], vec![1, 1], dictionary));
        match text {
            true => columns.push(OwnedColumn::utf8(
                2,
                vec![0, 3, 5],
                b"abcde".to_vec(),
                vec![1, 1],
            )),
            false => columns.push(OwnedColumn::i64(2, vec![7, 8], vec![1, 1])),
        }
        let mut batch = OwnedWcolBatch::of_columns(columns).unwrap();
        batch.set_scope(scope);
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
    let WcolColumn::I64 {
        values, present, ..
    } = view.columns[2]
    else {
        panic!("text became numbers: {:?}", view.columns[2]);
    };
    assert_eq!((values, present), (crate::IntValues::I64(&[8]), &[1][..]));
    let WcolColumn::I64 {
        values, present, ..
    } = view.columns[0]
    else {
        panic!("{:?}", view.columns[0]);
    };
    assert_eq!((values, present), (crate::IntValues::I64(&[20]), &[0][..]));
}

/// An INT32 column's rows are held at 32 bits where a page had a dictionary and at 64 where
/// it had none, and a FLOAT's likewise: together they are at 64, whichever comes first.
#[test]
fn rows_with_a_dictionary_and_without_concatenate_at_64_bits() {
    let resolved = |dict: DictEntries| {
        let ids = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
            0,
            vec![1, 9, 0],
            vec![1, 0, 1],
            dict,
        )])
        .unwrap();
        let mut rows = OwnedWcolBatch::empty();
        rows.refill_resolved(&ids.view_with(&mut Vec::new()), &[0, 1, 2])
            .unwrap();
        rows
    };
    let plain = |column| OwnedWcolBatch::of_columns(vec![column]).unwrap();
    let both = |a: &OwnedWcolBatch, b: &OwnedWcolBatch| {
        [[a, b], [b, a]].map(|rows| OwnedWcolBatch::concat(&rows).unwrap())
    };
    let present: [&[u8]; 2] = [&[1, 0, 1, 1, 0], &[1, 0, 1, 0, 1]];

    let int32 = [7i32, -5].iter().flat_map(|v| v.to_le_bytes()).collect();
    let ints = both(
        &resolved(DictEntries::Int32(Arc::new(int32))),
        &plain(OwnedColumn::i64(0, vec![1 << 40, 0], vec![1, 0])),
    );
    let want = [[-5, 0, 7, 1 << 40, 0], [1 << 40, 0, -5, 0, 7]];
    for ((rows, want), present) in ints.iter().zip(&want).zip(present) {
        let want = WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(want),
            present,
        };
        assert_eq!(rows.view_with(&mut Vec::new()).columns, [want]);
    }

    let float = [2f32, 0.5].iter().flat_map(|v| v.to_le_bytes()).collect();
    let floats = both(
        &resolved(DictEntries::Float(Arc::new(float))),
        &plain(OwnedColumn::f64(0, vec![0.1, 0.0], vec![1, 0])),
    );
    let want = [[0.5, 0.0, 2.0, 0.1, 0.0], [0.1, 0.0, 0.5, 0.0, 2.0]];
    for ((rows, want), present) in floats.iter().zip(&want).zip(present) {
        let want = WcolColumn::F64 {
            column: 0,
            values: FloatValues::F64(want),
            present,
        };
        assert_eq!(rows.view_with(&mut Vec::new()).columns, [want]);
    }
}

/// A resolved refill copies its row out of the row's dictionary, keeping none alive, and
/// adds at most the row's bound to the heap; such rows concatenate into one plain batch, in
/// the order given, its room exact.
#[test]
fn resolved_rows_keep_no_dictionary_and_concatenate_in_order() {
    let dictionary = DictEntries::byte_arrays(&[&b"short"[..], b"a longer string"]);
    let source = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::i64(0, vec![1, 2, 3], vec![1, 0, 1]),
        OwnedColumn::dict_id(1, vec![1, 0, 1], vec![1, 1, 0], dictionary),
        OwnedColumn::utf8(2, vec![0, 2, 2, 5], b"abcde".to_vec(), vec![1, 1, 1]),
    ])
    .unwrap();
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
                grew <= OwnedWcolBatch::refill_bytes(&view, row),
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

    let mut columns = vec![OwnedColumn::i64(0, vec![3, 1, 2], vec![1, 1, 0])];
    let strings = b"a longer stringshort".to_vec();
    columns.push(OwnedColumn::utf8(
        1,
        vec![0, 0, 15, 20],
        strings,
        vec![0, 1, 1],
    ));
    columns.push(OwnedColumn::utf8(
        2,
        vec![0, 3, 5, 5],
        b"cdeab".to_vec(),
        vec![1, 1, 1],
    ));
    let want = OwnedWcolBatch::of_columns(columns).unwrap();
    let (mut got_columns, mut want_columns) = (Vec::new(), Vec::new());
    assert_eq!(
        all.view_with(&mut got_columns).columns,
        want.view_with(&mut want_columns).columns
    );
    let plain = |col: &OwnedColumn| col.plain_bytes(all.row_count());
    let columns: usize = all.columns.iter().map(plain).sum();
    assert_eq!(all.heap_bytes(), all.list_bytes() + columns);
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
    let plain = OwnedWcolBatch::of_columns(vec![OwnedColumn::utf8(
        7,
        vec![0, 1 << 20],
        text.clone(),
        vec![1],
    )])
    .unwrap();
    let dict = DictEntries::Bytes {
        ends: Arc::new(vec![1 << 20]),
        bytes: Arc::new(text),
    };
    let ids =
        OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(7, vec![0], vec![1], dict)]).unwrap();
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
    // A page's rows may share their bytes: 4097 rows of the one megabyte.
    let (offsets, lengths) = (vec![0; 4097], vec![1 << 20; 4097]);
    let (bytes, present) = (vec![b'a'; 1 << 20], vec![1; 4097]);
    let columns = [WcolColumn::Utf8 {
        column: 7,
        offsets: &offsets,
        lengths: Some(&lengths),
        bytes: &bytes,
        present: &present,
    }];
    let view = WcolBatch::new(4097, 0, &columns).unwrap();
    let copied = OwnedWcolBatch::from_view(&view, None);
    refused(copied.map(drop), "a batch of text past 4 GiB");
}

/// The text of rows that share a dictionary entry is counted past 4 GiB without wrapping: a
/// megabyte entry that 4097 rows have, in two columns. Where `usize` is 32 bits the count is
/// the most it holds, so a copy asks for more room than there is instead of too little.
#[test]
fn text_counted_past_4_gib_does_not_wrap() {
    let dictionary = DictEntries::Bytes {
        ends: Arc::new(vec![1 << 20]),
        bytes: Arc::new(vec![b'a'; 1 << 20]),
    };
    let (ids, present) = (vec![0; 4097], vec![1; 4097]);
    let column = WcolColumn::DictId {
        column: 7,
        ids: &ids,
        present: &present,
        dictionary: DictRef::Shared(&dictionary),
    };
    let columns = [column, column];
    let view = WcolBatch::new(4097, 0, &columns).unwrap();
    let counted = |text: u64| usize::try_from(text).unwrap_or(usize::MAX);
    let all = view.text_bytes(None);
    assert_eq!(all, counted((2 * 4097) << 20));
    let but_one = [vec![u32::MAX; 128], vec![0]].concat();
    let selected = view.text_bytes(Some(&but_one));
    assert_eq!(selected, counted((2 * 4096) << 20));
    assert_eq!(column.text_len(&[0; 4097]), 4097 << 20);
    let copy = OwnedWcolBatch::from_view(&view, None).unwrap();
    // Each column's offsets and presence besides.
    let beside = 4097 * 5 + 4;
    assert_eq!(copy.plain_bytes(), counted(2 * (beside + (4097 << 20))));
}

/// A plain text column's rows are all of its bytes, in order: one whose offsets start past 0 or
/// end before its bytes do is a bug, as joining it to another would misread it. A lent one's may.
#[test]
fn an_owned_text_columns_rows_are_all_of_its_bytes() {
    let column = |offsets: &[u32]| {
        let present = vec![1; offsets.len() - 1];
        OwnedColumn::utf8(0, offsets.to_vec(), b"abcdefgh".to_vec(), present)
    };
    for offsets in [&[0, 8][..], &[0, 3, 3, 8]] {
        assert!(OwnedWcolBatch::of_columns(vec![column(offsets)]).is_ok());
    }
    for offsets in [&[5, 8][..], &[0, 5], &[0], &[0, 9]] {
        let column = column(offsets);
        assert!(WcolBatch::new(offsets.len() - 1, 0, &[column.view()]).is_ok());
        let made = OwnedWcolBatch::of_columns(vec![column]).map(drop);
        let error = made.unwrap_err();
        assert_eq!(
            (error.class(), error.as_str()),
            (ErrorClass::Bug, "misaligned batch columns"),
            "{offsets:?}"
        );
    }
}

/// A batch, owned or lent, is made of columns that each hold a value and a presence for each of
/// its rows, or not at all: one that has fewer or more of either is a bug, not a batch.
#[test]
fn a_batch_of_rows_its_columns_do_not_hold_is_refused() {
    fn check(made: WcolResult<usize>, rows: usize, aligned: bool, what: &str) {
        let expected = if aligned {
            Ok(rows)
        } else {
            Err(ErrorClass::Bug)
        };
        assert_eq!(made.map_err(|error| error.class()), expected, "{what}");
    }
    let lent = |rows, columns: &[WcolColumn<'_>]| {
        WcolBatch::new(rows, 0, columns).map(|batch| batch.row_count)
    };
    // The values and the presences of a column, a batch's rows, and whether they agree.
    let cases = [
        (0, 0, 0, true),
        (2, 2, 2, true),
        (1, 2, 2, false),
        (3, 2, 2, false),
        (2, 1, 2, false),
        (2, 3, 2, false),
        (2, 0, 2, false),
        (2, 2, 0, false),
        (2, 2, 1, false),
        (2, 2, 3, false),
    ];
    type Column = fn(usize, Vec<u8>) -> OwnedColumn;
    let kinds: [(&str, Column); 4] = [
        ("integers", |values, present| {
            OwnedColumn::i64(0, vec![0; values], present)
        }),
        ("floats", |values, present| {
            OwnedColumn::f64(0, vec![0.0; values], present)
        }),
        ("packed text", |values, present| {
            OwnedColumn::utf8(0, vec![0; values + 1], Vec::new(), present)
        }),
        ("dictionary ids", |values, present| {
            OwnedColumn::dict_id(0, vec![0; values], present, DictEntries::int64(&[5]))
        }),
    ];
    for (values, present, rows, aligned) in cases {
        for (kind, column) in kinds {
            let what = format!("{kind}: {values} values, {present} presences, {rows} rows");
            let column = column(values, vec![1; present]);
            check(lent(rows, &[column.view()]), rows, aligned, &what);
            let first = OwnedColumn::i64(1, vec![0; rows], vec![1; rows]);
            for made in [
                OwnedWcolBatch::of_rows(rows, vec![column.clone()]),
                OwnedWcolBatch::of_columns(vec![first, column]),
            ] {
                check(made.map(|batch| batch.row_count()), rows, aligned, &what);
            }
        }
        // Text lent by its starts and lengths: a column of `values` starts has as many lengths.
        for lengths in [values, values + 1] {
            let what = format!("{values} starts, {lengths} lengths, {present} presences");
            let text = WcolColumn::Utf8 {
                column: 0,
                offsets: &vec![0; values],
                lengths: Some(&vec![0; lengths]),
                bytes: &[],
                present: &vec![1; present],
            };
            let aligned = aligned && lengths == values;
            check(lent(rows, &[text]), rows, aligned, &what);
        }
    }
    let no_offsets = OwnedColumn::utf8(0, Vec::new(), Vec::new(), Vec::new());
    check(lent(0, &[no_offsets.view()]), 0, false, "text of no offset");
    for rows in [0, 3] {
        check(lent(rows, &[]), rows, true, "no column");
        let owned = OwnedWcolBatch::of_rows(rows, Vec::new()).unwrap();
        assert_eq!(owned.row_count(), rows);
    }
}
