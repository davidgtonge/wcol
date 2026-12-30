use wcol_aggregate::agg::AggError;
use wcol_aggregate::frame;
use wcol_aggregate::frame::Origin;
use wcol_aggregate::pack::CANONICAL;
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::{FrameKind, MAX_PAYLOAD};
use wcol_aggregate::table::Batch;
use wcol_data::{utf8_span, OwnedColumn, OwnedWcolBatch, RowBatchWcsEgress, WcolColumn};

use super::{
    frame_bytes, push_computed, sort_room, ColData, FinalValues, GroupOrder, PlainCol, ValuesError,
};
use crate::program::types::{
    AddMultiple, AggExpr, AggKind, GroupValue, KeyOrder, SortKey, SortTarget,
};
use crate::tasks::finalise::coordinator::CoordinatorStep;
use crate::tasks::reduce::schema;
use crate::testutil::{
    aggregates, catalog, scan, stream_of, wcs_frames, Query, GROUPS, REGION, URL, USER,
};

/// The final values of `payloads`, partial frames of GROUPS, pushed in that order.
fn values_of<'a>(payloads: impl Iterator<Item = &'a [u8]>) -> OwnedWcolBatch {
    let schema = schema(GROUPS.group_by, &(GROUPS.aggregates)(), &catalog()).unwrap();
    let mut values = FinalValues::new(schema, Vec::new(), super::GroupOrder::KEYS).unwrap();
    for payload in payloads {
        values.push(payload, Origin::Outside).unwrap();
    }
    let batch = values.take().unwrap();
    assert_eq!(values.take().unwrap().row_count(), 0, "take starts again");
    batch
}

fn frames(batch: &OwnedWcolBatch) -> Vec<u8> {
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch.clone()).unwrap();
    egress.push_end().unwrap();
    egress.drain_to_vec().unwrap()
}

#[test]
fn rows_are_in_key_order_however_the_groups_were_split_across_frames() {
    // 2,000 rows of distinct values, so about as many groups, each in one frame.
    let stream = scan(GROUPS, 0, 1, 2000);
    let partials: Vec<&[u8]> = wcs_frames(&stream)
        .filter(|(kind, _)| *kind == FrameKind::Partial)
        .map(|(_, payload)| payload)
        .collect();
    assert!(partials.len() > 1, "the groups span several frames");
    let forward = values_of(partials.iter().copied());
    assert!(forward.row_count() > 1000);
    let backward = values_of(partials.iter().rev().copied());
    assert_eq!(frames(&backward), frames(&forward));
    // The first key part, URL: NULL first, then by value.
    let mut storage = Vec::new();
    let view = forward.view_with(&mut storage);
    let WcolColumn::Utf8 {
        offsets,
        lengths,
        bytes,
        present,
        ..
    } = &view.columns[0]
    else {
        panic!("URL is text");
    };
    let urls: Vec<Option<&[u8]>> = (0..view.row_count)
        .map(|row| (present[row] != 0).then(|| utf8_span(offsets, *lengths, bytes, row)))
        .collect();
    assert!(urls[0].is_none());
    assert!(urls.windows(2).all(|pair| pair[0] <= pair[1]));
}

/// A free order leaves a frame's groups as they landed; under a sort of the plan's it changes
/// nothing, so ties are in key order there.
#[test]
fn a_free_order_leaves_groups_as_they_landed_unless_the_plan_sorts_them() {
    let query = Query {
        group_by: &[USER],
        aggregates: || vec![AggExpr::CountStar],
    };
    let schema = schema(query.group_by, &(query.aggregates)(), &catalog()).unwrap();
    let stream = scan(query, 0, 1, 500);
    let mut partials = wcs_frames(&stream).filter(|(kind, _)| *kind == FrameKind::Partial);
    let (_, payload) = partials.next().unwrap();
    let users = |order: GroupOrder| {
        let mut values = FinalValues::new(schema.clone(), Vec::new(), order).unwrap();
        values.push(payload, Origin::Outside).unwrap();
        let mut storage = Vec::new();
        let batch = values.take().unwrap();
        let view = batch.view_with(&mut storage);
        let WcolColumn::I64 {
            values, present, ..
        } = &view.columns[0]
        else {
            panic!("a user is an integer");
        };
        (0..view.row_count)
            .map(|row| (present[row] != 0).then(|| values.get(row)))
            .collect::<Vec<_>>()
    };
    let (by_key, mut landed) = (users(GroupOrder::KEYS), users(GroupOrder::KEYS.free()));
    assert!(by_key.is_sorted());
    assert!(!landed.is_sorted());
    landed.sort_unstable();
    assert_eq!(landed, by_key);

    let by_count = || {
        let key = SortKey {
            target: SortTarget::Column(1),
            order: KeyOrder::DESCENDING,
        };
        GroupOrder::split(&[CoordinatorStep::Sort(vec![key])])
            .unwrap()
            .0
    };
    assert_eq!(users(by_count().free()), users(by_count()));
}

/// One frame's final values, held and then taken, stay within [`frame_bytes`] at both of its
/// edges: the most groups a frame holds, each with the shortest key, and one group whose text
/// fills the frame.
#[test]
fn a_frames_final_values_stay_within_their_bound() {
    let count = || vec![AggExpr::CountStar];
    let queries = [
        GROUPS,
        Query {
            group_by: &[REGION],
            aggregates: count,
        },
        Query {
            group_by: &[URL],
            aggregates: count,
        },
    ];
    for query in queries {
        let schema = schema(query.group_by, &(query.aggregates)(), &catalog()).unwrap();
        let schema = schema.output().clone();
        let most = frame::max_rows(&schema, MAX_PAYLOAD);
        let longest = MAX_PAYLOAD - frame::bytes(&schema, 1, schema.min_stored_key_bytes(), 0);
        let texts = schema.string_keys() != 0;
        for (rows, text) in [(most, 0)].into_iter().chain(texts.then_some((1, longest))) {
            let (offsets, keys, words) = groups(&schema, rows, text);
            assert!(frame::fits(&schema, MAX_PAYLOAD, rows, keys.len(), 0));
            let mut values =
                FinalValues::new(schema.clone(), Vec::new(), GroupOrder::KEYS).unwrap();
            assert!(values.streams());
            let hashes = vec![0; rows];
            let groups = Batch {
                key_offsets: &offsets,
                keys: &keys,
                hashes: &hashes,
                rows: &words,
                sketches: &[],
            };
            values.push_groups(groups).unwrap();
            let held: usize = values.columns.iter().map(capacity_bytes).sum();
            let batch = values.take().unwrap();
            assert_eq!(batch.row_count(), rows);
            let taken = rows * size_of::<usize>() + batch_bytes(&batch);
            let bound = frame_bytes(&schema, 0);
            assert!(
                held + taken <= bound,
                "{rows} rows of {text} text bytes: {held} held and {taken} taken, past {bound}"
            );
        }
    }
}

/// A sort holds groups across frames, which its floor does not count: once each frame lands,
/// what its columns hold stays within what they held before ([`FinalValues::held_bytes`]) and
/// the frame's own bound ([`frame_bytes`]), as does the take with them; with a limit or
/// without, and whether its passes drop groups or not.
#[test]
fn a_sorts_held_groups_stay_within_what_they_held_and_a_frame() {
    // GROUP BY URL, REGION: about 17,000 groups over many frames.
    let stream = scan(GROUPS, 0, 8, 20_000);
    let partials: Vec<&[u8]> = wcs_frames(&stream)
        .filter(|(kind, _)| *kind == FrameKind::Partial)
        .map(|(_, payload)| payload)
        .collect();
    assert!(partials.len() > 10, "{} frames", partials.len());
    let schema = schema(GROUPS.group_by, &(GROUPS.aggregates)(), &catalog()).unwrap();
    let frame = frame_bytes(&schema, 0);
    let by_count = SortKey {
        target: SortTarget::Column(2),
        order: KeyOrder::DESCENDING,
    };
    for (skip, fetch) in [(0, None), (1000, Some(10)), (0, Some(5000))] {
        let steps = [
            CoordinatorStep::Sort(vec![by_count.clone()]),
            CoordinatorStep::Limit { skip, fetch },
        ];
        let (order, _) = GroupOrder::split(&steps).unwrap();
        let mut values = FinalValues::new(schema.clone(), Vec::new(), order).unwrap();
        assert!(!values.streams());
        let mut before = values.held_bytes();
        for payload in &partials {
            values.push(payload, Origin::Outside).unwrap();
            let held: usize = values.columns.iter().map(capacity_bytes).sum();
            assert!(held <= before + frame, "{held} past {before} and {frame}");
            before = values.held_bytes();
        }
        assert!(before > frame, "past a frame: {before}");
        let held: usize = values.columns.iter().map(capacity_bytes).sum();
        let ordered = values.rows * size_of::<usize>();
        let batch = values.take().unwrap();
        let taken = held + ordered + batch_bytes(&batch);
        assert!(taken <= before, "{taken} past {before}");
    }
}

/// Under a limit, the rows a sort holds between frames, but for their text, stay within the
/// room its merge's floor starts with ([`sort_room`]): a sort without text asks its host for
/// none, however many rows its limit holds.
#[test]
fn a_limited_sorts_rows_stay_within_the_room_its_floor_holds() {
    // GROUP BY USER, REGION, with no text: about 17,000 groups over many frames.
    const NUMBERS: Query = Query {
        group_by: &[USER, REGION],
        aggregates,
    };
    let stream = scan(NUMBERS, 0, 8, 20_000);
    let partials: Vec<&[u8]> = wcs_frames(&stream)
        .filter(|(kind, _)| *kind == FrameKind::Partial)
        .map(|(_, payload)| payload)
        .collect();
    let schema = schema(NUMBERS.group_by, &(NUMBERS.aggregates)(), &catalog()).unwrap();
    let by_count = SortKey {
        target: SortTarget::Column(2),
        order: KeyOrder::DESCENDING,
    };
    for (skip, fetch) in [(0, 10), (1000, 10), (6000, 1)] {
        let steps = [
            CoordinatorStep::Sort(vec![by_count.clone()]),
            CoordinatorStep::Limit {
                skip,
                fetch: Some(fetch),
            },
        ];
        let (order, _) = GroupOrder::split(&steps).unwrap();
        let room = sort_room(&schema, 0, &order).unwrap();
        let mut values = FinalValues::new(schema.clone(), Vec::new(), order).unwrap();
        let mut most = 0;
        for payload in &partials {
            values.push(payload, Origin::Outside).unwrap();
            most = most.max(values.held_bytes());
            assert!(
                values.held_bytes() <= room,
                "{skip}: {} past {room}",
                values.held_bytes()
            );
        }
        if skip == 6000 {
            assert!(most > frame_bytes(&schema, 0), "held past a frame: {most}");
        }
    }
    let (every, _) = GroupOrder::split(&[CoordinatorStep::Sort(vec![by_count])]).unwrap();
    assert_eq!(
        sort_room(&schema, 0, &every),
        Some(0),
        "a sort of every group"
    );
}

/// `rows` groups of `schema`, every number part 0, the first string part `text` bytes long and
/// any other empty, their states empty: a frame's keys, as the schema's tables store them, its
/// key offsets and its rows.
fn groups(schema: &Schema, rows: usize, text: usize) -> (Vec<u32>, Vec<u8>, Vec<u64>) {
    let strings = schema.string_keys().count_ones() as usize;
    let numbers = schema.key_parts() - strings;
    let mut key = vec![0; 4 + 8 * numbers];
    for part in 0..strings {
        let len = if part == 0 { text } else { 0 };
        key.extend_from_slice(&(len as u32).to_be_bytes());
        key.resize(key.len() + len, b'a');
    }
    let canonical = std::mem::take(&mut key);
    key.resize(schema.packing().stored_len(&CANONICAL, &canonical), 0);
    schema.packing().store(&CANONICAL, &canonical, &mut key);
    let mut offsets = vec![0];
    let mut keys = Vec::with_capacity(rows * key.len());
    for _ in 0..rows {
        keys.extend_from_slice(&key);
        offsets.push(keys.len() as u32);
    }
    (offsets, keys, vec![0; rows * schema.row_words()])
}

/// What a column of final values holds: its vectors' capacities.
fn capacity_bytes(column: &PlainCol) -> usize {
    column.present.capacity()
        + match &column.data {
            ColData::I64(values) => values.capacity() * size_of::<i64>(),
            ColData::F64(values) => values.capacity() * size_of::<f64>(),
            ColData::Wide(values) => values.capacity() * size_of::<i128>(),
            ColData::Bytes { offsets, bytes } => {
                offsets.capacity() * size_of::<u32>() + bytes.capacity()
            }
            ColData::Picked { rows, .. } => rows.capacity() * size_of::<u32>(),
        }
}

/// What a batch of final values' rows holds, each of its vectors sized to them.
fn batch_bytes(batch: &OwnedWcolBatch) -> usize {
    let mut storage = Vec::new();
    let view = batch.view_with(&mut storage);
    let bytes = |column: &WcolColumn| match column {
        WcolColumn::I64 {
            values, present, ..
        } => values.len() * size_of::<i64>() + present.len(),
        WcolColumn::F64 {
            values, present, ..
        } => values.len() * size_of::<f64>() + present.len(),
        WcolColumn::Utf8 {
            offsets,
            bytes,
            present,
            ..
        } => size_of_val(*offsets) + bytes.len() + present.len(),
        _ => panic!("final values write no dictionaries"),
    };
    view.columns.iter().map(bytes).sum()
}

/// A computed value adds a multiple of a count to an integer SUM, as `SUM(x + k)` is
/// `SUM(x) + k * COUNT(x)`: exactly past `i64`, and NULL where every input is NULL.
#[test]
fn a_computed_value_adds_a_multiple_of_a_count_to_a_sum() {
    let sum_and_count = || {
        vec![
            AggExpr::of(AggKind::Sum, USER),
            AggExpr::of(AggKind::Count, USER),
        ]
    };
    let query = Query {
        group_by: &[REGION],
        aggregates: sum_and_count,
    };
    let mut columns = vec![OwnedColumn::i64(
        REGION,
        vec![0, 0, 0, 1, 1, 2, 2],
        vec![1; 7],
    )];
    let users = vec![5, 0, 7, 0, 0, i64::MAX, i64::MAX];
    columns.push(OwnedColumn::i64(USER, users, vec![1, 0, 1, 0, 0, 1, 1]));
    let batch = OwnedWcolBatch::of_columns(columns).unwrap();
    let stream = stream_of(query, [batch].into_iter());
    let schema = schema(query.group_by, &(query.aggregates)(), &catalog()).unwrap();
    let computed = [3, -1000].map(|factor| {
        GroupValue::AddMultiple(AddMultiple {
            base: 0,
            times: 1,
            factor,
        })
    });
    let mut values = FinalValues::new(schema, computed.to_vec(), GroupOrder::KEYS).unwrap();
    for (_, payload) in wcs_frames(&stream).filter(|(kind, _)| *kind == FrameKind::Partial) {
        values.push(payload, Origin::Outside).unwrap();
    }
    let batch = values.take().unwrap();
    let mut storage = Vec::new();
    let view = batch.view_with(&mut storage);
    let cell = |column: &WcolColumn, row: usize| match column {
        WcolColumn::I64 { present, .. } | WcolColumn::Utf8 { present, .. } if present[row] == 0 => {
            "NULL".to_string()
        }
        WcolColumn::I64 { values, .. } => values.get(row).to_string(),
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            ..
        } => String::from_utf8(utf8_span(offsets, *lengths, bytes, row).to_vec()).unwrap(),
        _ => panic!("final values are numbers or text"),
    };
    let rows: Vec<Vec<String>> = (0..view.row_count)
        .map(|row| view.columns.iter().map(|c| cell(c, row)).collect())
        .collect();
    // 2 * i64::MAX, plus 3 and less 1000 times 2.
    let (sum, plus, less) = (
        "18446744073709551614",
        "18446744073709551620",
        "18446744073709549614",
    );
    assert_eq!(
        rows,
        [
            ["0", "12", "2", "18", "-1988"],
            ["1", "NULL", "0", "NULL", "NULL"],
            ["2", sum, "2", plus, less],
        ]
    );
}

/// A key left out of the group key is the key it reads plus an integer, NULL where that key
/// is; past `i64` it fails, as a sum past `i128` does.
#[test]
fn a_computed_key_adds_an_integer_to_its_key() {
    let count = || vec![AggExpr::CountStar];
    let query = Query {
        group_by: &[USER],
        aggregates: count,
    };
    let schema = schema(query.group_by, &count(), &catalog()).unwrap();
    let minus_three = |users: Vec<i64>| {
        let present = users.iter().map(|&u| u8::from(u != 0)).collect();
        let _rows = users.len();
        let batch =
            OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(USER, users, present)]).unwrap();
        let stream = stream_of(query, [batch].into_iter());
        let computed = vec![GroupValue::KeyPlus { key: 0, delta: -3 }];
        let mut values = FinalValues::new(schema.clone(), computed, GroupOrder::KEYS).unwrap();
        for (_, payload) in wcs_frames(&stream).filter(|(kind, _)| *kind == FrameKind::Partial) {
            values.push(payload, Origin::Outside)?;
        }
        let batch = values.take()?;
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let WcolColumn::I64 {
            values, present, ..
        } = view.columns[2]
        else {
            panic!("a computed key is an integer");
        };
        Ok::<_, ValuesError>(
            (0..view.row_count)
                .map(|row| (present[row] != 0).then(|| values.get(row)))
                .collect::<Vec<_>>(),
        )
    };
    // User 0 stands for NULL here.
    assert_eq!(
        minus_three(vec![7, 0, 7, 2]),
        Ok(vec![None, Some(-1), Some(4)])
    );
    let overflow = ValuesError::Aggregate(AggError::Overflow);
    assert_eq!(minus_three(vec![7, i64::MIN]), Err(overflow));
    let bad = vec![GroupValue::KeyPlus { key: 1, delta: 1 }];
    assert!(FinalValues::new(schema, bad, GroupOrder::KEYS).is_err());
}

/// A computed value past `i128` is the overflow error a sum's state past it is.
#[test]
fn a_computed_value_past_i128_overflows() {
    let column = |data| PlainCol {
        id: 0,
        data,
        present: vec![1],
    };
    let states = [
        column(ColData::Wide(vec![i128::MAX - 1])),
        column(ColData::I64(vec![1])),
    ];
    let add = |factor| {
        let computed = AddMultiple {
            base: 0,
            times: 1,
            factor,
        };
        let mut out = PlainCol {
            present: Vec::new(),
            ..column(ColData::Wide(Vec::new()))
        };
        push_computed(&mut out, computed, &states).map(|()| out.data)
    };
    assert!(matches!(add(-1), Ok(ColData::Wide(v)) if v == [i128::MAX - 2]));
    let overflow = ValuesError::Aggregate(AggError::Overflow);
    assert_eq!(add(2).err(), Some(overflow));
}

/// A value over a group's final values computes as DuckDB's SQL does: `/` a float, by zero
/// too; integers exact past `i64`; NULL where a side is; a comparison a truth. A keep drops the
/// groups whose truth is not true before the order sees them, sorted or streamed under a limit.
#[test]
fn values_over_aggregates_compute_and_keep_groups_before_the_limit() {
    use crate::program::types::{Apply, Operand, ValueOp};
    use wcol_predicate::CmpOp;
    let sum_and_count = || {
        vec![
            AggExpr::of(AggKind::Sum, USER),
            AggExpr::of(AggKind::Count, USER),
        ]
    };
    let query = Query {
        group_by: &[REGION],
        aggregates: sum_and_count,
    };
    // A stream a region, region 1 landing first.
    let region = |region: i64, users: Vec<i64>| {
        let mut columns = Vec::new();
        let rows = users.len();
        columns.push(OwnedColumn::i64(REGION, vec![region; rows], vec![1; rows]));
        let present = users.iter().map(|&user| u8::from(user != 0)).collect();
        columns.push(OwnedColumn::i64(USER, users, present));
        let batch = OwnedWcolBatch::of_columns(columns).unwrap();
        stream_of(query, [batch].into_iter())
    };
    let streams = [
        region(1, vec![0, 0]),
        region(0, vec![5, 0, 7]),
        region(2, vec![i64::MAX, i64::MAX]),
    ];
    let apply = |op, left, right| GroupValue::Apply(Apply { op, left, right });
    let (sum, count) = (Operand::Aggregate(0), Operand::Aggregate(1));
    // Columns 3 to 6, after the key, the sum and the count.
    let computed = vec![
        apply(ValueOp::Div, sum, count),
        apply(ValueOp::Mul, sum, Operand::Int(2)),
        apply(ValueOp::Div, count, Operand::Int(0)),
        apply(ValueOp::Compare(CmpOp::Gt), count, Operand::Int(0)),
    ];
    let rows = |keep: Option<u32>, steps: &[CoordinatorStep]| {
        let schema = schema(query.group_by, &(query.aggregates)(), &catalog()).unwrap();
        let (order, _) = GroupOrder::split(steps).unwrap();
        let mut values = FinalValues::new(schema, computed.clone(), order.keeping(keep)).unwrap();
        for stream in &streams {
            for (kind, payload) in wcs_frames(stream) {
                if kind == FrameKind::Partial {
                    values.push(payload, Origin::Outside).unwrap();
                }
            }
        }
        let batch = values.take().unwrap();
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let cell = |column: &WcolColumn, row: usize| match column {
            WcolColumn::I64 { present, .. }
            | WcolColumn::F64 { present, .. }
            | WcolColumn::Utf8 { present, .. }
                if present[row] == 0 =>
            {
                "NULL".to_string()
            }
            WcolColumn::I64 { values, .. } => values.get(row).to_string(),
            WcolColumn::F64 { values, .. } => values.get(row).to_string(),
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                ..
            } => String::from_utf8(utf8_span(offsets, *lengths, bytes, row).to_vec()).unwrap(),
            _ => panic!("final values are numbers or text"),
        };
        (0..view.row_count)
            .map(|row| view.columns.iter().map(|c| cell(c, row)).collect())
            .collect::<Vec<Vec<String>>>()
    };
    let (twice_max, four_max) = ("18446744073709551614", "36893488147419103228");
    let first = ["0", "12", "2", "6", "24", "inf", "1"];
    let last = [
        "2",
        twice_max,
        "2",
        "9223372036854776000",
        four_max,
        "inf",
        "1",
    ];
    let nan = ["1", "NULL", "0", "NULL", "NULL", "NaN", "0"];
    assert_eq!(rows(None, &[]), [first, nan, last]);
    // The last computed is the truth.
    let keep = Some(3);
    assert_eq!(rows(keep, &[]), [first, last]);
    // The second group kept, though the first that landed is dropped.
    let limit = CoordinatorStep::Limit {
        skip: 1,
        fetch: Some(1),
    };
    assert_eq!(rows(keep, &[limit]), [last]);
    let first_mean = CoordinatorStep::Sort(vec![SortKey {
        target: SortTarget::Column(3),
        order: KeyOrder {
            descending: false,
            nulls_first: true,
        },
    }]);
    let one = CoordinatorStep::Limit {
        skip: 0,
        fetch: Some(1),
    };
    assert_eq!(rows(None, &[first_mean.clone(), one.clone()]), [nan]);
    assert_eq!(rows(keep, &[first_mean, one]), [first]);
}

/// A float rounds to places before its point. An integer does not: ROUND of one is itself.
#[test]
fn only_a_float_rounds_before_its_point() {
    use crate::program::types::{Apply, Operand, ValueOp};
    let round = |kind| {
        let schema = schema(&[REGION], &[AggExpr::of(kind, USER)], &catalog()).unwrap();
        let tens = GroupValue::Apply(Apply {
            op: ValueOp::Round,
            left: Operand::Aggregate(0),
            right: Operand::Int(-1),
        });
        FinalValues::new(schema, vec![tens], GroupOrder::KEYS).err()
    };
    assert_eq!(round(AggKind::Avg), None);
    assert!(round(AggKind::Count).is_some_and(|err| err.as_str().contains("reads no number")));
}
