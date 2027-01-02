use super::*;
use crate::program::types::{
    KeyOrder, SortKey, SortTarget,
    WindowAggregate::{self, *},
};
use std::num::NonZeroU64;
use wcol_data::{OwnedColumn, OwnedWcolBatch, WcolColumn};

/// A batch of integer columns `0..`, each a list of values, `None` a NULL.
fn batch(columns: &[&[Option<i64>]]) -> OwnedWcolBatch {
    let mut made = Vec::new();
    for (id, values) in columns.iter().enumerate() {
        let present = values.iter().map(|v| u8::from(v.is_some())).collect();
        let values = values.iter().map(|v| v.unwrap_or(0)).collect();
        made.push(OwnedColumn::i64(id as u32, values, present));
    }
    OwnedWcolBatch::of_columns(made).unwrap()
}

/// Column `column` of `batch`, each value printed, NULL as "NULL".
fn cells(batch: &OwnedWcolBatch, column: u32) -> Vec<String> {
    let mut buf = Vec::new();
    let view = batch.view_with(&mut buf);
    let col = view.columns.iter().find(|c| c.column() == column).unwrap();
    (0..view.row_count)
        .map(|row| match *col {
            WcolColumn::I64 { present, .. }
            | WcolColumn::F64 { present, .. }
            | WcolColumn::Utf8 { present, .. }
                if present[row] == 0 =>
            {
                "NULL".to_string()
            }
            WcolColumn::I64 { values, .. } => values.get(row).to_string(),
            WcolColumn::F64 { values, .. } => values.get(row).to_string(),
            WcolColumn::Utf8 { .. } => String::from_utf8(col.text(row).to_vec()).unwrap(),
            WcolColumn::DictId { .. } => panic!("plain columns only"),
        })
        .collect()
}

fn key(column: u32, descending: bool) -> SortKey {
    SortKey {
        target: SortTarget::Column(column),
        order: KeyOrder {
            descending,
            nulls_first: false,
        },
    }
}

fn window(function: WindowFunction, partition: &[u32], order: &[SortKey]) -> Window {
    Window {
        column: 9,
        function,
        partition: partition.to_vec(),
        order: order.to_vec(),
    }
}

/// `rank` of every row.
fn ranked(rank: Rank) -> WindowFunction {
    WindowFunction::Rank {
        rank,
        at_most: None,
    }
}

/// `rank` of the rows it ranks no further than `most`.
fn first(rank: Rank, most: u64) -> WindowFunction {
    WindowFunction::Rank {
        rank,
        at_most: Some(most),
    }
}

fn aggregate(of: WindowAggregate, frame: Frame) -> WindowFunction {
    WindowFunction::Aggregate { of, frame }
}

/// `batches`' rows, each with a column for each of `windows`, as one batch.
fn window_rows(batches: &[OwnedWcolBatch], windows: &[Window]) -> WcolResult<OwnedWcolBatch> {
    let mut rows = GatheredRows::gather(batches.to_vec(), &[])?;
    add_windows(&mut rows, windows)?;
    Ok(rows.next_batch(usize::MAX)?.unwrap_or_default())
}

/// Window `w`'s column over `batches`, with column 0 beside it.
fn run(batches: &[OwnedWcolBatch], w: Window) -> (Vec<String>, Vec<String>) {
    let out = window_rows(batches, &[w]).unwrap();
    (cells(&out, 0), cells(&out, 9))
}

const P: &[Option<i64>] = &[Some(1), Some(2), Some(1), None, Some(1), Some(2), None];
const O: &[Option<i64>] = &[Some(5), Some(3), Some(7), Some(1), Some(7), None, Some(2)];

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| v.to_string()).collect()
}

#[test]
fn ranks_number_peers_alike_in_each_partition_nulls_last() {
    let rows = [batch(&[P, O])];
    // Partition 1 ordered by O descending: 7, 7, 5; partition 2: 3, then NULL last; the NULL
    // partition: 2, 1.
    let by = |function| run(&rows, window(function, &[0], &[key(1, true)])).1;
    assert_eq!(
        by(ranked(Rank::RowNumber)),
        strings(&["3", "1", "1", "2", "2", "2", "1"])
    );
    assert_eq!(
        by(ranked(Rank::Rank)),
        strings(&["3", "1", "1", "2", "1", "2", "1"])
    );
    assert_eq!(
        by(ranked(Rank::DenseRank)),
        strings(&["2", "1", "1", "2", "1", "2", "1"])
    );
}

#[test]
fn percent_ranks_and_cumulative_shares_follow_peers_in_each_partition() {
    let rows = [batch(&[P, O])];
    let by = |function, order: &[SortKey]| run(&rows, window(function, &[0], order)).1;
    let ordered = [key(1, true)];
    assert_eq!(
        by(WindowFunction::PercentRank, &ordered),
        strings(&["1", "0", "0", "1", "0", "1", "0"])
    );
    let third = "0.6666666666666666";
    assert_eq!(
        by(WindowFunction::CumeDist, &ordered),
        strings(&["1", "0.5", third, "1", third, "1", "0.5"])
    );
    // Without ORDER BY every row is a peer; a partition of one row has no other to rank by.
    assert_eq!(by(WindowFunction::PercentRank, &[]), strings(&["0"; 7]));
    assert_eq!(by(WindowFunction::CumeDist, &[]), strings(&["1"; 7]));
    let one = [batch(&[&[Some(1)]])];
    let rank = window(WindowFunction::PercentRank, &[], &[key(0, false)]);
    assert_eq!(run(&one, rank).1, strings(&["0"]));
}

#[test]
fn ntile_cuts_each_partition_into_runs_the_larger_first() {
    let values: Vec<_> = (1..=7).map(Some).collect();
    let rows = [batch(&[&values])];
    let by = |buckets| {
        let buckets = NonZeroU64::new(buckets).unwrap();
        let ntile = window(WindowFunction::Ntile { buckets }, &[], &[key(0, false)]);
        run(&rows, ntile).1
    };
    assert_eq!(by(1), strings(&["1"; 7]));
    assert_eq!(by(3), strings(&["1", "1", "1", "2", "2", "3", "3"]));
    assert_eq!(by(5), strings(&["1", "1", "2", "2", "3", "4", "5"]));
    // Of as many buckets as rows or more, each row is its own.
    let each = strings(&["1", "2", "3", "4", "5", "6", "7"]);
    assert_eq!(by(7), each);
    assert_eq!(by(u64::MAX), each);
}

#[test]
fn rows_go_on_in_the_order_they_came() {
    let rows = [batch(&[P, O])];
    let out = window_rows(&rows, &[window(ranked(Rank::RowNumber), &[0], &[])]).unwrap();
    assert_eq!(cells(&out, 1), cells(&rows[0], 1));
    assert_eq!(cells(&out, 0), cells(&rows[0], 0));
}

/// Windows beside each other, with the same keys as the last or not: each as it is alone.
#[test]
fn windows_that_share_keys_have_the_values_each_has_alone() {
    let rows = [batch(&[P, O])];
    let by = [key(1, false)];
    let running = Frame::Rows {
        start: None,
        end: Some(0),
    };
    let windows = [
        window(ranked(Rank::RowNumber), &[0], &by),
        window(aggregate(Sum(1), running), &[0], &by),
        window(ranked(Rank::RowNumber), &[0], &[key(1, true)]),
        window(ranked(Rank::Rank), &[], &by),
        window(ranked(Rank::DenseRank), &[0], &by),
    ];
    let beside: Vec<Window> = (10..)
        .zip(&windows)
        .map(|(column, window)| Window {
            column,
            ..window.clone()
        })
        .collect();
    let out = window_rows(&rows, &beside).unwrap();
    for (window, beside) in windows.into_iter().zip(&beside) {
        assert_eq!(cells(&out, beside.column), run(&rows, window).1);
    }
}

/// A limit keeps the rows a rank numbers up to it: ROW_NUMBER as many as it says, of rows tied
/// on the order those that came first; RANK every row tied with the last; DENSE_RANK every row
/// of as many values. NULLs are tied, and last, in a partition of their own too. Cut as the
/// rows come, a batch or several at a time, or each batch by itself before any is copied, they
/// are the rows kept of them all at once, ranked alike.
#[test]
fn a_limit_keeps_the_first_rows_of_each_partition() {
    // Partition 1: 7 three times, 5 twice, NULL twice; partition 2: NULL twice; NULL's: 1.
    let n = None;
    let p = [
        Some(1),
        Some(1),
        Some(2),
        Some(1),
        n,
        Some(1),
        Some(1),
        Some(1),
        Some(2),
        Some(1),
    ];
    let o = [
        Some(5),
        Some(7),
        n,
        n,
        Some(1),
        Some(7),
        Some(5),
        n,
        n,
        Some(7),
    ];
    let id: Vec<_> = (0..10).map(Some).collect();
    let rows =
        |range: std::ops::Range<usize>| batch(&[&p[range.clone()], &o[range.clone()], &id[range]]);
    let kept = |batches: &[OwnedWcolBatch], window: &Window| {
        let out = window_rows(batches, std::slice::from_ref(window)).unwrap();
        let (ids, ranks) = (cells(&out, 2), cells(&out, 9));
        ids.into_iter().zip(ranks).collect::<Vec<_>>()
    };
    let expected: [(_, &[(&str, &str)]); 7] = [
        (
            first(Rank::RowNumber, 2),
            &[("1", "1"), ("5", "2"), ("2", "1"), ("8", "2"), ("4", "1")],
        ),
        (
            first(Rank::RowNumber, 6),
            &[
                ("1", "1"),
                ("5", "2"),
                ("9", "3"),
                ("0", "4"),
                ("6", "5"),
                ("3", "6"),
                ("2", "1"),
                ("8", "2"),
                ("4", "1"),
            ],
        ),
        (
            first(Rank::Rank, 1),
            &[
                ("1", "1"),
                ("5", "1"),
                ("9", "1"),
                ("2", "1"),
                ("8", "1"),
                ("4", "1"),
            ],
        ),
        // Its fourth row is tied with its fifth; no row is second or third.
        (
            first(Rank::Rank, 4),
            &[
                ("1", "1"),
                ("5", "1"),
                ("9", "1"),
                ("0", "4"),
                ("6", "4"),
                ("2", "1"),
                ("8", "1"),
                ("4", "1"),
            ],
        ),
        (
            first(Rank::DenseRank, 1),
            &[
                ("1", "1"),
                ("5", "1"),
                ("9", "1"),
                ("2", "1"),
                ("8", "1"),
                ("4", "1"),
            ],
        ),
        (
            first(Rank::DenseRank, 2),
            &[
                ("1", "1"),
                ("5", "1"),
                ("9", "1"),
                ("0", "2"),
                ("6", "2"),
                ("2", "1"),
                ("8", "1"),
                ("4", "1"),
            ],
        ),
        (
            first(Rank::DenseRank, 3),
            &[
                ("1", "1"),
                ("5", "1"),
                ("9", "1"),
                ("0", "2"),
                ("6", "2"),
                ("3", "3"),
                ("7", "3"),
                ("2", "1"),
                ("8", "1"),
                ("4", "1"),
            ],
        ),
    ];
    for (function, expected) in expected {
        let limited = window(function, &[0], &[key(1, true)]);
        let expected: Vec<_> = (expected.iter())
            .map(|(id, rank)| (id.to_string(), rank.to_string()))
            .collect();
        assert_eq!(kept(&[rows(0..10)], &limited), expected, "{limited:?}");
        for step in 1..10 {
            let mut held = Vec::new();
            for at in (0..10).step_by(step) {
                held.push(rows(at..(at + step).min(10)));
                held = vec![cut(held, &limited).unwrap()];
            }
            assert_eq!(kept(&held, &limited), expected, "{limited:?} by {step}");
            let firsts: Vec<_> = (0..10)
                .step_by(step)
                .map(|at| firsts(&rows(at..(at + step).min(10)), None, &limited))
                .collect();
            assert_eq!(kept(&firsts, &limited), expected, "{limited:?} each {step}");
        }
    }
}

/// `column` after `rows`' own.
fn add(rows: &mut OwnedWcolBatch, column: OwnedColumn) {
    rows.append_columns(OwnedWcolBatch::of_columns(vec![column]).unwrap())
        .unwrap();
}

/// A column of texts, `None` a NULL.
fn text(column: u32, values: &[Option<impl AsRef<str>>]) -> OwnedColumn {
    let (mut offsets, mut bytes) = (vec![0], Vec::new());
    for value in values {
        bytes.extend(value.iter().flat_map(|value| value.as_ref().bytes()));
        offsets.push(bytes.len() as u32);
    }
    let present = values.iter().map(|v| u8::from(v.is_some())).collect();
    OwnedColumn::utf8(column, offsets, bytes, present)
}

/// The rows of `batch` [`first_rows`] keeps, copied.
fn firsts(batch: &OwnedWcolBatch, selected: Option<&[u32]>, window: &Window) -> OwnedWcolBatch {
    let mut buf = Vec::new();
    let view = batch.view_with(&mut buf);
    let first = first_rows(&view, selected, window).unwrap();
    OwnedWcolBatch::from_view(&view, first.words()).unwrap()
}

/// A rank of a batch's rows is of those its selection keeps, in partitions of text too: a row it
/// drops takes no other's place, and stays dropped.
#[test]
fn the_first_rows_are_of_those_selected() {
    let mut rows = batch(&[&[Some(4), Some(1), Some(3), Some(2), Some(9)]]);
    let text = b"abaabb".to_vec();
    add(
        &mut rows,
        OwnedColumn::utf8(1, vec![0, 1, 2, 3, 4, 6], text, vec![1; 5]),
    );
    let limited = window(first(Rank::RowNumber, 1), &[1], &[key(0, false)]);
    // "a" has 4, 3 and 2, "b" 1 and "bb" 9.
    let all = firsts(&rows, None, &limited);
    assert_eq!(cells(&all, 0), strings(&["1", "2", "9"]));
    let mut selected = SelectionMask::with_rows(5);
    for row in [0, 2, 4] {
        selected.set_selected(row, true);
    }
    let some = firsts(&rows, selected.words(), &limited);
    assert_eq!(cells(&some, 0), strings(&["3", "9"]));
    let none = SelectionMask::with_rows(5);
    assert_eq!(firsts(&rows, none.words(), &limited).row_count(), 0);
}

/// A rank beside a limited one, of its partition and order, ranks the rows it keeps as it does
/// among all, and a cut keeps every column of them. Text orders as text, even where all of it
/// that has come spells integers, one past `i64`.
#[test]
fn a_cut_keeps_its_rows_whole_and_text_as_text() {
    let mut rows = batch(&[&[Some(1); 5]]);
    let text = |out: &mut OwnedWcolBatch, column, values: [&str; 5], present| {
        let ends = values.iter().scan(0, |end, value| {
            *end += value.len() as u32;
            Some(*end)
        });
        let offsets = std::iter::once(0).chain(ends).collect();
        add(
            out,
            OwnedColumn::utf8(column, offsets, values.concat().into_bytes(), present),
        );
    };
    let past = "99999999999999999999";
    text(&mut rows, 1, ["9", "10", past, "8", "8"], vec![1; 5]);
    text(
        &mut rows,
        2,
        ["a", "bc", "", "def", "g"],
        vec![1, 1, 0, 1, 1],
    );
    let limited = window(first(Rank::RowNumber, 3), &[0], &[key(1, true)]);
    let rank = Window {
        column: 10,
        ..window(ranked(Rank::Rank), &[0], &[key(1, true)])
    };
    let rows = cut(vec![rows], &limited).unwrap();
    let mut rows = GatheredRows::gather(vec![rows], &[]).unwrap();
    add_windows(&mut rows, &[rank, limited]).unwrap();
    let out = rows.next_batch(usize::MAX).unwrap().unwrap();
    assert_eq!(cells(&out, 1), strings(&[past, "9", "8"]));
    assert_eq!(cells(&out, 2), strings(&["NULL", "a", "def"]));
    assert_eq!(cells(&out, 9), strings(&["1", "2", "3"]));
    assert_eq!(cells(&out, 10), strings(&["1", "2", "3"]));
}

#[test]
fn without_order_every_row_is_a_peer() {
    let rows = [batch(&[P, O])];
    let rank = run(&rows, window(ranked(Rank::Rank), &[0], &[])).1;
    assert_eq!(rank, strings(&["1"; 7]));
}

#[test]
fn sums_and_counts_end_at_the_partition_the_peers_or_the_row() {
    // Values: NULL in one row of partition 1.
    let v: &[Option<i64>] = &[Some(10), Some(20), None, Some(4), Some(1), Some(2), Some(8)];
    let rows = [batch(&[P, O, v])];
    let sum =
        |frame, order: &[SortKey]| run(&rows, window(aggregate(Sum(2), frame), &[0], order)).1;
    assert_eq!(
        sum(Frame::PARTITION, &[]),
        strings(&["11", "22", "11", "12", "11", "22", "12"])
    );
    // Partition 1 by O ascending: 5 (10), then the peers 7 (NULL) and 7 (1).
    let up = [key(1, false)];
    assert_eq!(
        sum(Frame::Peers, &up),
        strings(&["10", "20", "11", "4", "11", "22", "12"])
    );
    // Row by row the tied 7s keep the order they came: NULL, then 1.
    assert_eq!(
        sum(
            Frame::Rows {
                start: None,
                end: Some(0)
            },
            &up
        ),
        strings(&["10", "20", "10", "4", "11", "22", "12"])
    );
    let count = |of| {
        let function = aggregate(
            of,
            Frame::Rows {
                start: None,
                end: Some(0),
            },
        );
        run(&rows, window(function, &[0], &up)).1
    };
    assert_eq!(
        count(CountStar),
        strings(&["1", "1", "2", "1", "3", "2", "2"])
    );
    assert_eq!(
        count(Count(2)),
        strings(&["1", "1", "1", "1", "2", "2", "2"])
    );
}

#[test]
fn a_frame_of_nulls_sums_to_null_and_averages_to_null() {
    let v: &[Option<i64>] = &[None, Some(3), None, Some(4)];
    let p: &[Option<i64>] = &[Some(1), Some(1), Some(2), Some(2)];
    let rows = [batch(&[p, v])];
    let over = |of| {
        let function = aggregate(
            of,
            Frame::Rows {
                start: None,
                end: Some(0),
            },
        );
        run(&rows, window(function, &[0], &[])).1
    };
    assert_eq!(over(Sum(1)), strings(&["NULL", "3", "NULL", "4"]));
    assert_eq!(
        over(Avg {
            column: 1,
            scale: 0
        }),
        strings(&["NULL", "3", "NULL", "4"])
    );
    let avg = aggregate(
        Avg {
            column: 1,
            scale: 0,
        },
        Frame::PARTITION,
    );
    assert_eq!(
        run(&rows, window(avg, &[], &[])).1,
        strings(&["3.5", "3.5", "3.5", "3.5"])
    );
}

#[test]
fn an_integer_sum_past_i64_is_exact_text() {
    let v: &[Option<i64>] = &[Some(i64::MAX), Some(i64::MAX)];
    let rows = [batch(&[v])];
    let sum = aggregate(Sum(0), Frame::PARTITION);
    assert_eq!(
        run(&rows, window(sum, &[], &[])).1,
        strings(&["18446744073709551614"; 2])
    );
}

/// A DECIMAL's column holds its units: its SUM is of them, and its AVG is a double of its
/// values, the units' average over 10^scale, in a sliding frame too.
#[test]
fn a_decimals_sum_is_of_its_units_and_its_average_of_its_values() {
    let v: &[Option<i64>] = &[Some(-250), Some(100), None, Some(i64::MAX), Some(i64::MAX)];
    let rows = [batch(&[v])];
    let over = |of| {
        let frame = Frame::Rows {
            start: Some(-1),
            end: Some(0),
        };
        run(&rows, window(aggregate(of, frame), &[], &[])).1
    };
    assert_eq!(
        over(Sum(0)),
        strings(&[
            "-250",
            "-150",
            "100",
            "9223372036854775807",
            "18446744073709551614"
        ])
    );
    let past = (i64::MAX as f64 / 100.0).to_string();
    assert_eq!(
        over(Avg {
            column: 0,
            scale: 2
        }),
        strings(&["-2.5", "-0.75", "1", &past, &past])
    );
}

#[test]
fn partitions_of_one_row_and_rows_over_batches() {
    let a = batch(&[&[Some(1), Some(2)], &[Some(5), Some(6)]]);
    let b = batch(&[&[Some(3), Some(1)], &[Some(7), Some(4)]]);
    let (ids, numbers) = run(
        &[a, b],
        window(ranked(Rank::RowNumber), &[0], &[key(1, false)]),
    );
    assert_eq!(ids, strings(&["1", "2", "3", "1"]));
    assert_eq!(numbers, strings(&["2", "1", "1", "1"]));
}

#[test]
fn a_batch_of_no_rows_gives_no_row() {
    let rows = batch(&[&[]]);
    let out = window_rows(&[rows], &[window(ranked(Rank::Rank), &[0], &[])]).unwrap();
    assert_eq!(out.row_count(), 0);
}

#[test]
fn a_sum_of_text_is_refused() {
    let rows = OwnedWcolBatch::of_columns(vec![OwnedColumn::utf8(
        0,
        vec![0, 1],
        b"a".to_vec(),
        vec![1],
    )])
    .unwrap();
    let sum = aggregate(Sum(0), Frame::PARTITION);
    assert!(window_rows(std::slice::from_ref(&rows), &[window(sum, &[], &[])]).is_err());
    let count = aggregate(Count(0), Frame::PARTITION);
    assert_eq!(run(&[rows], window(count, &[], &[])).1, strings(&["1"]));
}

/// A LAG or LEAD reads the row `k` places back or on in its partition, in the window's order,
/// ties broken by a second key; NULL past the partition's first or last row, and where that
/// row's value is NULL.
#[test]
fn a_shift_reads_another_row_of_its_partition() {
    let v: &[Option<i64>] = &[Some(10), Some(20), None, Some(4), Some(1), Some(2), Some(8)];
    let rows = [batch(&[P, O, v])];
    let shift = |column, by| {
        let function = WindowFunction::Shift {
            column,
            by,
            default: None,
        };
        run(
            &rows,
            window(function, &[0], &[key(1, false), key(2, true)]),
        )
        .1
    };
    // By O, then V descending: partition 1 is rows 0, 4, 2 (O 5, 7, 7; V 10, 1, NULL);
    // partition 2 rows 1, 5 (O 3, NULL); the NULL partition rows 3, 6.
    assert_eq!(
        shift(2, -1),
        strings(&["NULL", "NULL", "1", "NULL", "10", "20", "4"])
    );
    assert_eq!(
        shift(2, 1),
        strings(&["1", "2", "NULL", "8", "NULL", "NULL", "NULL"])
    );
    assert_eq!(
        shift(1, 2),
        strings(&["7", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"])
    );
    assert_eq!(
        shift(1, -2),
        strings(&["NULL", "NULL", "5", "NULL", "NULL", "NULL", "NULL"])
    );
    assert_eq!(shift(1, 0), cells(&rows[0], 1));
}

/// Past its partition a LAG or LEAD is its default's value at the row itself, if it has one; a
/// row it reaches is that row's value, NULL or not.
#[test]
fn a_shift_past_its_partition_reads_its_default() {
    let v: &[Option<i64>] = &[Some(10), Some(20), None, Some(4), Some(1), Some(2), Some(8)];
    let rows = [batch(&[P, O, v])];
    let shift = |by| WindowFunction::Shift {
        column: 2,
        by,
        default: Some(1),
    };
    let run = |by| {
        run(
            &rows,
            window(shift(by), &[0], &[key(1, false), key(2, true)]),
        )
        .1
    };
    // Partition 1 is rows 0, 4, 2, partition 2 rows 1, 5, and the NULL one rows 3, 6.
    assert_eq!(run(-1), strings(&["5", "3", "1", "1", "10", "20", "4"]));
    assert_eq!(run(1), strings(&["1", "2", "7", "8", "NULL", "NULL", "2"]));
    assert_eq!(run(i64::MAX), cells(&rows[0], 1));

    let mut mixed = batch(&[O]);
    add(
        &mut mixed,
        OwnedColumn::f64(1, vec![0.5; O.len()], vec![1; O.len()]),
    );
    let function = WindowFunction::Shift {
        column: 0,
        by: 1,
        default: Some(1),
    };
    let refused = window_rows(&[mixed], &[window(function, &[], &[])]);
    assert!((refused.err()).is_some_and(|err| err.as_str().contains("not of its column's type")));
}

/// A window of texts holds which row's each row has, not the texts, and those of its default
/// are the row's own. A window, a sort and a hash of it read the texts, and its rows leave a
/// batch at a time by what they take written out.
#[test]
fn a_window_of_texts_holds_none() {
    let long = "x".repeat(1000);
    let name = [Some("b"), None, Some(&*long), Some("a")];
    let other = [Some("own"), Some(""), None, Some("a")];
    let id = [Some(0), Some(1), Some(2), Some(3)];
    let mut batch = batch(&[&id]);
    add(&mut batch, text(1, &name));
    add(&mut batch, text(2, &other));
    let shift = |column, by, default| WindowFunction::Shift {
        column,
        by,
        default,
    };
    let greatest = WindowFunction::Pick {
        column: 1,
        row: Pick::Greatest,
        frame: Frame::PARTITION,
    };
    let windows = [
        (5, shift(1, -1, Some(2))),
        (6, greatest),
        // Of a window's texts, and one ordered by them.
        (7, shift(5, 1, Some(6))),
    ]
    .map(|(column, function)| Window {
        column,
        ..window(function, &[], &[key(0, false)])
    });
    let by_lag = Window {
        column: 8,
        ..window(ranked(Rank::Rank), &[], &[key(5, true)])
    };
    let mut rows = GatheredRows::gather(vec![batch], &[]).unwrap();
    add_windows(&mut rows, &windows).unwrap();
    add_windows(&mut rows, &[by_lag]).unwrap();
    for column in &rows.columns[3..6] {
        assert!(matches!(column.data, ColData::Picked { .. }));
    }
    let hashes = |column| rows.hashes(&[column]).unwrap();
    assert_eq!(hashes(5)[1], hashes(1)[0]);
    assert_eq!(hashes(6)[0], hashes(1)[2]);

    let (mut lag, mut lead, mut ranks, mut batches) = (Vec::new(), Vec::new(), Vec::new(), 0);
    while let Some(out) = rows.next_batch(2500).unwrap() {
        lag.extend(cells(&out, 5));
        lead.extend(cells(&out, 7));
        ranks.extend(cells(&out, 8));
        assert_eq!(cells(&out, 6), vec![long.clone(); out.row_count()]);
        batches += 1;
    }
    assert_eq!(lag, strings(&["own", "b", "NULL", &long]));
    assert_eq!(lead, strings(&["b", "NULL", &long, &long]));
    assert_eq!(ranks, strings(&["2", "3", "4", "1"]));
    // Each row takes over 1,000 bytes, though the columns read hold them once.
    assert_eq!(batches, 3);
}

/// Rows that leave after their windows have the values they would in the order they came, in the
/// first window's order; and those that came in it, that a limit cuts, or of which the windows
/// read few columns, are not copied.
#[test]
fn rows_that_leave_are_put_in_the_first_windows_order_once() {
    let n: i64 = 500;
    let ids: Vec<_> = (0..n).map(|at| Some(at * 263 % n)).collect();
    let of = |value: fn(i64) -> Option<i64>| -> Vec<_> {
        (ids.iter()).map(|id| value(id.unwrap())).collect()
    };
    let names: Vec<_> = (ids.iter())
        .map(|id| (id.unwrap() % 7 != 0).then(|| "n".repeat(id.unwrap() as usize % 11)))
        .collect();
    let names: Vec<_> = names.iter().map(Option::as_deref).collect();
    let part = of(|id| (id % 5 != 0).then_some(id % 13));
    let mut rows = batch(&[&ids, &part, &of(|id| Some(id * id % 17))]);
    add(&mut rows, text(3, &names));

    let lag = WindowFunction::Shift {
        column: 3,
        by: -1,
        default: None,
    };
    let sum = aggregate(Sum(2), Frame::PARTITION);
    let windows = [
        (4, window(ranked(Rank::RowNumber), &[1], &[key(0, true)])),
        (5, window(lag, &[1], &[key(0, true)])),
        (6, window(sum, &[2], &[])),
        (7, window(lag, &[], &[key(2, false), key(0, false)])),
    ]
    .map(|(column, window)| Window { column, ..window });
    let first = |most| Window {
        column: 4,
        ..window(first(Rank::RowNumber, most), &[1], &[key(0, true)])
    };

    let values = |rows: &mut GatheredRows| match &rows.columns[0].data {
        ColData::I64(values) => values.as_ptr(),
        _ => panic!("integers"),
    };
    let run = |rows: &OwnedWcolBatch, windows: &[Window], add: Add| {
        let mut rows = GatheredRows::gather(vec![rows.clone()], &[]).unwrap();
        let came = values(&mut rows);
        add(&mut rows, windows).unwrap();
        let copied = values(&mut rows) != came;
        (rows.next_batch(usize::MAX).unwrap().unwrap(), copied)
    };
    type Add = fn(&mut GatheredRows, &[Window]) -> WcolResult<()>;
    let by_id = |batch: &OwnedWcolBatch, columns: std::ops::Range<u32>| {
        let mut rows = vec![Vec::new(); batch.row_count()];
        for column in columns {
            for (row, cell) in rows.iter_mut().zip(cells(batch, column)) {
                row.push(cell);
            }
        }
        rows.sort();
        rows
    };

    let (plain, copied) = run(&rows, &windows, add_windows);
    assert!(!copied);
    let (arranged, copied) = run(&rows, &windows, add_last_windows);
    assert!(copied);
    assert_eq!(by_id(&arranged, 0..8), by_id(&plain, 0..8));

    let mut in_order = arranged.clone();
    for _ in &windows {
        in_order.drop_last_column();
    }
    let (again, copied) = run(&in_order, &windows, add_last_windows);
    assert!(!copied);
    assert_eq!(cells(&again, 0), cells(&arranged, 0));

    let (few, copied) = run(&rows, &windows[..1], add_last_windows);
    assert!(!copied);
    assert_eq!(cells(&few, 0), cells(&plain, 0));

    let (cut, copied) = run(&rows, &[first(2)], add_last_windows);
    assert!(!copied);
    let kept: Vec<_> = (by_id(&plain, 0..5).into_iter())
        .filter(|row| ["1", "2"].contains(&row[4].as_str()))
        .collect();
    assert_eq!(by_id(&cut, 0..5), kept);
}

#[test]
fn rows_kept_are_arranged_though_they_lie_in_order() {
    let mut rows = GatheredRows::gather(vec![batch(&[P, O])], &[]).unwrap();
    rows.keep(vec![0, 2, 5]);
    rows.arrange(&rows.order()).unwrap();
    let out = rows.next_batch(usize::MAX).unwrap().unwrap();
    assert_eq!(cells(&out, 0), strings(&["1", "1", "2"]));
    assert_eq!(cells(&out, 1), strings(&["5", "7", "NULL"]));
}

/// The bounds of ROWS frames before, around and after a row, and past its partition's edges.
const BOUNDS: [Option<i64>; 8] = [
    None,
    Some(-6),
    Some(-1),
    Some(0),
    Some(1),
    Some(3),
    Some(50),
    Some(i64::MAX),
];

/// The rows of `row`'s frame `ROWS BETWEEN start AND end`, by brute force: its partition's rows
/// (`p`) in order (`o`), then the slice.
fn framed(
    (p, o): (&[Option<i64>], &[Option<i64>]),
    (start, end): (Option<i64>, Option<i64>),
    row: usize,
) -> Vec<usize> {
    let mut peers: Vec<usize> = (0..p.len()).filter(|&r| p[r] == p[row]).collect();
    peers.sort_by_key(|&r| o[r]);
    let k = peers.iter().position(|&r| r == row).unwrap() as i64;
    let len = peers.len() as i64;
    let first = start.map_or(0, |by| k.saturating_add(by).clamp(0, len));
    let last = end.map_or(len, |by| (k + 1).saturating_add(by).clamp(0, len));
    peers[first as usize..last.max(first) as usize].to_vec()
}

/// A ROWS frame's SUM, COUNT and AVG are those of the rows it holds, counted afresh at each
/// row: frames before, around and after the row, empty ones, and ones past the partition's
/// edges, in three partitions of 40 rows, a tenth of their values NULL.
#[test]
fn a_rows_frame_slides_as_its_rows_add_up() {
    let n = 120;
    let p: Vec<_> = (0..n).map(|i| Some(i % 3)).collect();
    let o: Vec<_> = (0..n).map(|i| Some((i * 7) % n)).collect();
    let v: Vec<_> = (0..n)
        .map(|i| (i % 10 != 4).then_some(i * i - 50))
        .collect();
    let mut rows = batch(&[&p, &o, &v]);
    let floats = v.iter().map(|v| v.unwrap_or(0) as f64).collect();
    add(
        &mut rows,
        OwnedColumn::f64(3, floats, v.iter().map(|v| u8::from(v.is_some())).collect()),
    );
    let rows = [rows];
    for start in BOUNDS {
        for end in BOUNDS {
            let frame = Frame::Rows { start, end };
            let over = |of| run(&rows, window(aggregate(of, frame), &[0], &[key(1, false)])).1;
            let expect = |f: &dyn Fn(i64, &[i64]) -> String| {
                (0..n as usize)
                    .map(|row| {
                        let rows = framed((&p, &o), (start, end), row);
                        let values: Vec<_> = rows.iter().filter_map(|&r| v[r]).collect();
                        f(rows.len() as i64, &values)
                    })
                    .collect::<Vec<_>>()
            };
            let null = |values: &[i64], f: &dyn Fn(i64) -> String| match values {
                [] => "NULL".to_string(),
                _ => f(values.iter().sum()),
            };
            let label = format!("{start:?}..{end:?}");
            // Whole numbers sum exactly as floats too, and print alike.
            for column in [2, 3] {
                assert_eq!(
                    over(Sum(column)),
                    expect(&|_, values| null(values, &|sum| sum.to_string())),
                    "{label} of column {column}"
                );
            }
            assert_eq!(
                over(Avg {
                    column: 2,
                    scale: 0
                }),
                expect(
                    &|_, values| null(values, &|sum| (sum as f64 / values.len() as f64)
                        .to_string())
                ),
                "{label}"
            );
            assert_eq!(
                over(Count(2)),
                expect(&|_, values| values.len().to_string()),
                "{label}"
            );
            assert_eq!(
                over(CountStar),
                expect(&|len, _| len.to_string()),
                "{label}"
            );
        }
    }
}

/// The first and last row of a ROWS frame, its least and greatest value, and its first and last,
/// are those a scan of the frame finds: NULLs are rows, but no value, and NULL without a row.
#[test]
fn a_pick_is_a_row_of_its_frame() {
    let n = 120;
    let p: Vec<_> = (0..n).map(|i| Some(i % 3)).collect();
    let o: Vec<_> = (0..n).map(|i| Some((i * 7) % n)).collect();
    // Runs up and down, ties, and a tenth of them NULL.
    let v: Vec<_> = (0..n)
        .map(|i| (i % 10 != 4).then_some((i * i) % 17 - 5))
        .collect();
    let mut rows = batch(&[&p, &o, &v]);
    let floats = v.iter().map(|v| v.unwrap_or(99) as f64).collect();
    add(
        &mut rows,
        OwnedColumn::f64(3, floats, v.iter().map(|v| u8::from(v.is_some())).collect()),
    );
    // As texts of one length, whose bytes order as the numbers do.
    let padded = |value: i64| format!("{:03}", value + 100);
    let texts: Vec<_> = v.iter().map(|v| v.map(padded)).collect();
    add(&mut rows, text(4, &texts));
    let rows = [rows];
    for start in BOUNDS {
        for end in BOUNDS {
            for (pick, column) in [
                Pick::First,
                Pick::Last,
                Pick::Least,
                Pick::Greatest,
                Pick::FirstPresent,
                Pick::LastPresent,
            ]
            .into_iter()
            .flat_map(|pick| [(pick, 2), (pick, 3), (pick, 4)])
            {
                let expect: Vec<String> = (0..n as usize)
                    .map(|row| {
                        let frame = framed((&p, &o), (start, end), row);
                        let mut values = frame.iter().map(|&r| v[r]);
                        let value = match pick {
                            Pick::First => values.next().flatten(),
                            Pick::Last => values.next_back().flatten(),
                            Pick::Least => values.flatten().min(),
                            Pick::Greatest => values.flatten().max(),
                            Pick::FirstPresent => values.flatten().next(),
                            Pick::LastPresent => values.flatten().next_back(),
                        };
                        let print = |value: i64| match column {
                            4 => padded(value),
                            _ => value.to_string(),
                        };
                        value.map_or("NULL".to_string(), print)
                    })
                    .collect();
                let function = WindowFunction::Pick {
                    column,
                    row: pick,
                    frame: Frame::Rows { start, end },
                };
                assert_eq!(
                    run(&rows, window(function, &[0], &[key(1, false)])).1,
                    expect,
                    "{pick:?} of column {column} over {start:?}..{end:?}"
                );
            }
        }
    }
}

/// The default frame ends at the row's last peer, so its last row is that peer; NaN is the
/// greatest of floats.
#[test]
fn a_pick_to_the_peers_reads_the_last_of_them() {
    let id: &[Option<i64>] = &[Some(0), Some(1), Some(2), Some(3), Some(4)];
    let o: &[Option<i64>] = &[Some(2), Some(1), Some(2), None, Some(1)];
    let mut rows = batch(&[id, o]);
    add(
        &mut rows,
        OwnedColumn::f64(2, vec![1.5, f64::NAN, -2.0, 0.0, 3.0], vec![1; 5]),
    );
    let rows = [rows];
    let pick = |column, row| {
        let function = WindowFunction::Pick {
            column,
            row,
            frame: Frame::Peers,
        };
        run(&rows, window(function, &[], &[key(1, false)])).1
    };
    // In order: rows 1, 4 (O 1), 0, 2 (O 2), 3 (NULL).
    assert_eq!(pick(0, Pick::Last), strings(&["2", "4", "2", "3", "4"]));
    assert_eq!(pick(0, Pick::First), strings(&["1", "1", "1", "1", "1"]));
    assert_eq!(pick(2, Pick::Greatest), strings(&["NaN"; 5]));
    assert_eq!(pick(2, Pick::Least), strings(&["-2", "3", "-2", "-2", "3"]));
}

#[test]
fn a_float_sum_keeps_nothing_of_the_rows_that_left_its_frame() {
    let order: Vec<_> = (0..8).map(Some).collect();
    let mut rows = batch(&[&order]);
    let values = vec![1e17, 1.0, 1.0, f64::INFINITY, f64::NAN, 2.0, 0.0, 3.0];
    add(
        &mut rows,
        OwnedColumn::f64(1, values, vec![1, 1, 1, 1, 1, 1, 0, 1]),
    );
    let frame = Frame::Rows {
        start: Some(-1),
        end: Some(0),
    };
    let sum = window(aggregate(Sum(1), frame), &[], &[key(0, false)]);
    assert_eq!(
        run(&[rows], sum).1,
        strings(&[
            "100000000000000000",
            "100000000000000000",
            "2",
            "inf",
            "NaN",
            "NaN",
            "2",
            "3"
        ])
    );
}

/// A value written to a column that has no room for it fails: it would be a zero.
#[test]
fn a_value_goes_only_in_a_column_of_its_type() {
    let of = |function| {
        let window = window(function, &[], &[]);
        Values::of(function, &Reads::of(&[], &window).unwrap(), 1).unwrap()
    };
    let mut ranks = of(ranked(Rank::Rank));
    assert!(ranks.set_int(0, 2).is_ok() && ranks.set_float(0, 0.5, 1).is_err());
    let mut shares = of(WindowFunction::CumeDist);
    assert!(shares.set_float(0, 0.5, 1).is_ok() && shares.set_int(0, 2).is_err());
}

/// An aggregate goes only in a column that has room for its values: it would be a count or a sum.
#[test]
fn an_aggregate_goes_only_in_a_column_of_its_type() {
    let columns = || {
        [
            Values::Int(vec![0]),
            Values::Wide(vec![0], vec![0]),
            Values::Float(vec![0.0], vec![0]),
        ]
    };
    let fits = |of| columns().map(|mut to| to.set_aggregate(0, of, &super::Sum::default()).is_ok());
    assert_eq!(fits(CountStar), [true, false, false]);
    assert_eq!(fits(Count(0)), [true, false, false]);
    assert_eq!(fits(Sum(0)), [false, true, true]);
    assert_eq!(
        fits(Avg {
            column: 0,
            scale: 0
        }),
        [false, false, true]
    );
}
