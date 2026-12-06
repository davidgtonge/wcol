use super::*;
use std::collections::BTreeMap;
use std::sync::Arc;

use wcol_engine::for_v2::ir::ColumnKind;
use wcol_engine::for_v2::program::{AggExpr, AggKind};
use wcol_engine::for_v2::query::PartialKeyPart;
use wcol_engine::for_v2::stream::DictionaryValues;
use wcol_reducer_v2::schema::read_key;

use crate::reducer_v2::frames::snapshot_of;

const INT64: i32 = 2;
const DOUBLE: i32 = 5;
const BYTE_ARRAY: i32 = 6;
const SLOT: usize = 32 << 10;

fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, kind, physical| CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
    };
    vec![
        column("g", ColumnKind::Number, INT64),
        column("f", ColumnKind::Number, DOUBLE),
        column("s", ColumnKind::Text, BYTE_ARRAY),
    ]
}

fn agg(kind: AggKind, column: Option<u32>, offset: i8) -> AggExpr {
    AggExpr {
        kind,
        column,
        offset,
    }
}

fn combine(group_by: Vec<u32>, aggregates: Vec<AggExpr>, table_bytes: u64) -> Combine {
    Combine {
        group_by,
        aggregates,
        partitions: 2,
        table_bytes,
    }
}

#[test]
fn values_are_read_in_every_column_shape() {
    let nulls = [1, 0];
    let ints = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::Int(Arc::new(vec![7, 9])),
    };
    let floats = DictionaryValues {
        entries: DictEntries::Float(Arc::new(vec![0.5])),
        ..ints.clone()
    };
    let bytes = DictionaryValues {
        entries: DictEntries::Bytes {
            offsets: Arc::new(vec![0, 2, 5]),
            bytes: Arc::new(b"abcde".to_vec()),
        },
        ..ints.clone()
    };
    let ids = |dictionary| WcolColumn::DictId {
        column: 0,
        ids: &[1, 0],
        nulls: &nulls,
        dictionary,
    };
    let cases = [
        (
            WcolColumn::I64 {
                column: 0,
                values: &[-3, 4],
                nulls: &nulls,
            },
            Value::Int(-3),
        ),
        (
            WcolColumn::F64 {
                column: 0,
                values: &[1.5, 2.0],
                nulls: &nulls,
            },
            Value::Float(1.5),
        ),
        (
            WcolColumn::Utf8 {
                column: 0,
                offsets: &[0, 3, 3],
                bytes: b"xyz",
                nulls: &nulls,
            },
            Value::Bytes(b"xyz"),
        ),
        (ids(&ints), Value::Int(9)),
        (ids(&bytes), Value::Bytes(b"cde")),
    ];
    for (column, first) in cases {
        assert_eq!(value(&column, 0), first, "{column:?}");
        assert_eq!(value(&column, 1), Value::Null, "{column:?}");
    }
    let one = WcolColumn::DictId {
        column: 0,
        ids: &[0],
        nulls: &[1],
        dictionary: &floats,
    };
    assert_eq!(value(&one, 0), Value::Float(0.5));
}

/// A row's partial is what the engine's kernels make of one row.
#[test]
fn a_rows_partial_is_the_engines_for_one_row() {
    let null = Some(Value::Null);
    assert_eq!(state(Agg::Count, None, 0), Ok((State::Count(1), None)));
    assert_eq!(state(Agg::Count, null, 0), Ok((State::Count(0), None)));
    assert_eq!(
        state(Agg::Count, Some(Value::Bytes(b"")), 0),
        Ok((State::Count(1), None))
    );
    // The offset of `SUM(c + 3)`, past what an i64 holds.
    assert_eq!(
        state(Agg::SumInt, Some(Value::Int(i64::MAX)), 3),
        Ok((
            State::Int {
                count: 1,
                value: i128::from(i64::MAX) + 3
            },
            None
        ))
    );
    assert_eq!(
        state(Agg::MinInt, null, 3),
        Ok((State::Int { count: 0, value: 0 }, None))
    );
    assert_eq!(
        state(Agg::MaxFloat, Some(Value::Float(1.5)), -1),
        Ok((
            State::Float {
                count: 1,
                value: 0.5
            },
            None
        ))
    );
    assert_eq!(
        state(Agg::SumFloat, null, 1),
        Ok((
            State::Float {
                count: 0,
                value: 0.0
            },
            None
        ))
    );
    assert_eq!(
        state(Agg::Sketch, Some(Value::Int(-4)), 9),
        Ok((State::Count(1), Some(-4)))
    );
    assert_eq!(
        state(Agg::Sketch, Some(Value::Float(-0.0)), 0),
        Ok((State::Count(1), Some(float_key(0.0) as i64)))
    );
    assert_eq!(state(Agg::Sketch, null, 0), Ok((State::Count(0), None)));
    assert!(state(Agg::SumInt, Some(Value::Float(1.0)), 0).is_err());
    assert!(state(Agg::Sketch, Some(Value::Bytes(b"a")), 0).is_err());
}

#[test]
fn text_is_keyed_by_its_hash_only_when_hashed() {
    assert_eq!(part(Value::Bytes(b"ab"), false), Part::Bytes(b"ab"));
    assert_eq!(part(Value::Bytes(b"ab"), true), Part::Int(text_hash(b"ab")));
    assert_eq!(part(Value::Null, true), Part::Null);
    assert_eq!(part(Value::Float(2.5), false), Part::Float(2.5));
}

#[test]
fn groups_go_by_their_group_and_keyless_partials_by_the_whole_key() {
    assert_eq!(route(&[3]), Route::Group);
    assert_eq!(route(&[]), Route::Key);
}

#[test]
fn a_frame_is_at_most_a_slot_and_a_slot_too_small_is_refused() {
    let count = combine(vec![0], vec![agg(AggKind::CountStar, None, 0)], 4 << 20);
    assert_eq!(frame_bytes(32 << 10), 32 << 10);
    assert_eq!(frame_bytes(1 << 20), MAX_FRAME);
    let config = config(&count, &catalog(), SLOT).unwrap();
    assert_eq!(config.frame_bytes, SLOT);
    assert!(matches!(
        super::config(&count, &catalog(), 16),
        Err(Unsupported::Config(_))
    ));
}

/// The batch a test takes: `g` the row, `f` a half more, `s` a word, every fifth row NULL.
struct Rows {
    ints: Vec<i64>,
    floats: Vec<f64>,
    offsets: Vec<u32>,
    bytes: Vec<u8>,
    nulls: Vec<u8>,
}

impl Rows {
    fn new(n: usize) -> Self {
        let words: Vec<String> = (0..n).map(|r| format!("w{}", r % 7)).collect();
        let mut offsets = vec![0];
        for word in &words {
            offsets.push(offsets.last().unwrap() + word.len() as u32);
        }
        Self {
            ints: (0..n as i64).collect(),
            floats: (0..n).map(|r| r as f64 + 0.5).collect(),
            offsets,
            bytes: words.concat().into_bytes(),
            nulls: (0..n).map(|r| u8::from(r % 5 != 4)).collect(),
        }
    }

    fn columns(&self) -> [WcolColumn<'_>; 3] {
        [
            WcolColumn::I64 {
                column: 0,
                values: &self.ints,
                nulls: &self.nulls,
            },
            WcolColumn::F64 {
                column: 1,
                values: &self.floats,
                nulls: &self.nulls,
            },
            WcolColumn::Utf8 {
                column: 2,
                offsets: &self.offsets,
                bytes: &self.bytes,
                nulls: &self.nulls,
            },
        ]
    }
}

/// Rows `r` with `r % 3 != 1`.
fn every_third_dropped(n: usize) -> SelectionMask {
    let mut selection = SelectionMask::with_rows(n);
    for r in 0..n {
        selection.set_selected(r, r % 3 != 1);
    }
    selection
}

#[test]
fn a_build_takes_kept_rows_until_it_is_full() {
    let catalog = catalog();
    let job = combine(
        vec![2],
        vec![
            agg(AggKind::CountStar, None, 0),
            agg(AggKind::Sum, Some(0), 1),
            agg(AggKind::ApproxDistinct, Some(1), 0),
        ],
        4 << 20,
    );
    let config = config(&job, &catalog, SLOT).unwrap();
    let schema = config.schema.clone();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let mut built = Built::new(&schema, &config, 3);
    let rows = Rows::new(10);
    let columns = rows.columns();
    let batch = WcolBatch {
        row_count: 10,
        dict_scope: 0,
        columns: &columns,
    };
    let mut places = Places::default();
    place(&mut places, &inputs, &batch).unwrap();
    let columns = Columns {
        batch: batch.columns,
        places: &places,
    };
    let selection = every_third_dropped(10);
    let partials = Partials::of(&schema, &inputs);
    assert!(
        matches!(partials, Partials::Rows),
        "approx distinct keeps a partial a row"
    );
    // Kept: 0, 2, 3, then 5 waits for the next build.
    let next = build(
        &mut built,
        &schema,
        &inputs,
        &partials,
        columns,
        Some(&selection),
        0..10,
    )
    .unwrap();
    assert_eq!((next, built.rows), (5, 3));
    assert_eq!(built.from[..3], [0, 2, 3]);
    let batch = built.batch();
    for (i, &row) in built.from[..3].iter().enumerate() {
        let key: Vec<Part> = read_key(&schema, batch.key(i)).collect();
        let word = format!("w{}", row % 7);
        assert_eq!(key, [Part::Bytes(word.as_bytes())]);
        let words = &batch.rows[i * schema.row_words()..][..schema.row_words()];
        let spans: Vec<_> = agg::spans(schema.aggs()).collect();
        let read = |a: usize| agg::read(spans[a].0, &words[spans[a].1.clone()]);
        assert_eq!(read(0), State::Count(1));
        assert_eq!(
            read(1),
            State::Int {
                count: 1,
                value: i128::from(row) + 1
            }
        );
        let sketch = agg::sketch_in(&words[spans[2].1.clone()], batch.sketches);
        let value = float_key(row as f64 + 0.5) as i64;
        assert_eq!(sketch, sketch::of_value(value), "row {row}");
    }
    // From 5: 5, 6, 8; 9 is NULL in every column but still a row.
    let next = build(
        &mut built,
        &schema,
        &inputs,
        &partials,
        columns,
        Some(&selection),
        5..10,
    )
    .unwrap();
    assert_eq!((next, built.from[..3].to_vec()), (9, vec![5, 6, 8]));
    let next = build(
        &mut built,
        &schema,
        &inputs,
        &partials,
        columns,
        Some(&selection),
        9..10,
    )
    .unwrap();
    assert_eq!((next, built.rows), (10, 1));
    let batch = built.batch();
    assert_eq!(
        read_key(&schema, batch.key(0)).collect::<Vec<_>>(),
        [Part::Null]
    );
}

#[test]
fn a_key_longer_than_a_frame_holds_is_an_error() {
    let catalog = catalog();
    let job = combine(vec![2], vec![agg(AggKind::CountStar, None, 0)], 4 << 20);
    let config = config(&job, &catalog, SLOT).unwrap();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let mut built = Built::new(&config.schema, &config, 2);
    let long = vec![b'x'; SLOT];
    let column = [WcolColumn::Utf8 {
        column: 2,
        offsets: &[0, 1, 1 + SLOT as u32],
        bytes: &[b"a".as_slice(), &long].concat(),
        nulls: &[1, 1],
    }];
    let places = Places {
        keys: vec![0],
        aggs: vec![None],
    };
    let columns = Columns {
        batch: &column,
        places: &places,
    };
    let partials = Partials::of(&config.schema, &inputs);
    let mut build_to = |end| {
        build(
            &mut built,
            &config.schema,
            &inputs,
            &partials,
            columns,
            None,
            0..end,
        )
    };
    assert_eq!(build_to(1), Ok(1));
    let err = build_to(2).unwrap_err();
    assert!(err.contains("longer than a frame holds"), "{err}");
}

/// What a group's frames add up to: its COUNT(*), SUM(f + 1), and values approx distinct saw.
type Merged = BTreeMap<i64, (u64, f64, u64)>;

/// Take `batch` as the scan task does, flushes and all: each frame's partition and payload,
/// and how many takes the batch needed.
fn run(
    output: &mut CombineOutput,
    batch: &WcolBatch<'_>,
    selection: &SelectionMask,
) -> (Vec<(u32, Vec<u8>)>, usize) {
    let mut frames = Vec::new();
    let mut slot = vec![0; SLOT];
    let mut drain = |output: &mut CombineOutput| {
        while let Some(port) = output.combiner.next_partition() {
            assert_eq!(output.pending_port(), Some(port));
            assert_eq!(output.write(port, &mut slot[..SLOT - 1]), Ok(0));
            let n = output.write(port, &mut slot).unwrap();
            assert!((1..=SLOT).contains(&n));
            frames.push((port, slot[HEADER_BYTES..n].to_vec()));
        }
    };
    let mut takes = 0;
    loop {
        output.take(batch, Some(selection)).unwrap();
        takes += 1;
        drain(output);
        if !output.resuming() {
            break;
        }
    }
    output.end();
    drain(output);
    // Then each port's End frame, in port order.
    let mut ended = Vec::new();
    while let Some(port) = output.pending_port() {
        assert_eq!(output.write(port, &mut slot[..HEADER_BYTES - 1]), Ok(0));
        assert_eq!(output.write(port, &mut slot), Ok(HEADER_BYTES));
        assert_eq!(slot[5], 5, "an End frame");
        ended.push(port);
    }
    assert_eq!(ended, [0, 1]);
    (frames, takes)
}

/// A combiner that fills mid-batch flushes, and takes the rest of the batch after: every kept
/// row is in the frames once, each group on one partition, and the passed rows add up. Keys
/// come in runs of two, folded unless approx distinct keeps a partial a row.
#[test]
fn a_full_combiner_flushes_mid_batch_and_takes_the_rest() {
    let catalog = catalog();
    let job = |table_bytes, sketched: bool| {
        let mut aggregates = vec![
            agg(AggKind::CountStar, None, 0),
            agg(AggKind::Sum, Some(1), 1),
        ];
        if sketched {
            aggregates.push(agg(AggKind::ApproxDistinct, Some(0), 0));
        }
        combine(vec![0], aggregates, table_bytes)
    };
    let mut rows = Rows::new(2000);
    rows.ints = (0..2000).map(|r| r / 2).collect();
    let columns = rows.columns();
    let batch = WcolBatch {
        row_count: 2000,
        dict_scope: 0,
        columns: &columns,
    };
    let selection = every_third_dropped(2000);
    for sketched in [true, false] {
        let mut expected = Merged::new();
        for r in (0..2000).filter(|r| r % 3 != 1) {
            let (key, sum, seen) = match r % 5 {
                4 => (i64::MIN, 0.0, 0),
                _ => (r as i64 / 2, r as f64 + 1.5, u64::from(sketched)),
            };
            let entry = expected.entry(key).or_default();
            *entry = (entry.0 + 1, entry.1 + sum, entry.2 + seen);
        }
        let small = config(&job(0, sketched), &catalog, SLOT).err();
        let Some(Unsupported::Budget(least)) = small else {
            panic!("{small:?}");
        };
        for (table_bytes, flushes) in [(4 << 20, false), (least as u64 + 4096, true)] {
            let at = format!("{table_bytes} bytes, sketched {sketched}");
            let job = job(table_bytes, sketched);
            let mut output = CombineOutput::open(&job, &catalog, SLOT, 2000).unwrap();
            let schema = output.schema.clone();
            let (frames, takes) = run(&mut output, &batch, &selection);
            assert_eq!(takes > 1, flushes, "{at}: {takes} takes");
            let (mut merged, mut passed) = (Merged::new(), 0);
            let mut partition_of = BTreeMap::new();
            for (port, payload) in &frames {
                let snapshot = snapshot_of(&schema, payload).unwrap();
                passed += snapshot.passed_rows;
                for group in snapshot.groups {
                    let key = match group.key[..] {
                        [PartialKeyPart::Int(v)] => v as i64,
                        [PartialKeyPart::Null] => i64::MIN,
                        ref other => panic!("{other:?}"),
                    };
                    assert_eq!(*partition_of.entry(key).or_insert(*port), *port, "{key}");
                    let [count, sum, sketch @ ..] = &group.stats[..] else {
                        panic!("{:?}", group.stats);
                    };
                    let seen = sketch.first().map_or(0, |s| s.count);
                    let entry = merged.entry(key).or_default();
                    *entry = (entry.0 + count.count, entry.1 + sum.sum_f, entry.2 + seen);
                }
            }
            assert_eq!(passed, selection.selected_count(), "{at}");
            assert_eq!(merged, expected, "{at}");
            let ports = partition_of.values();
            assert!(ports.clone().any(|&p| p == 0) && ports.clone().any(|&p| p == 1));
        }
    }
}

/// With no key, a build folds its kept rows into one partial: the one their partials merge
/// to, word for word, offsets, NULLs and all. Each range is folded as one build.
#[test]
fn a_keyless_build_folds_its_rows_into_the_partial_they_merge_to() {
    use AggKind::{Avg, Count, CountStar, Max, Min, Sum};
    let catalog = catalog();
    let job = combine(
        vec![],
        vec![
            agg(CountStar, None, 0),
            agg(Count, Some(2), 0),
            agg(Sum, Some(0), 0),
            agg(Sum, Some(0), 3),
            agg(Sum, Some(0), -7),
            agg(Min, Some(0), -2),
            agg(Max, Some(0), 5),
            agg(Avg, Some(0), 0),
            agg(Sum, Some(1), 1),
            agg(Min, Some(1), 0),
            agg(Max, Some(1), 2),
            agg(Avg, Some(1), -1),
        ],
        4 << 20,
    );
    let config = config(&job, &catalog, SLOT).unwrap();
    let schema = config.schema.clone();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let runs = Partials::of(&schema, &inputs);
    assert!(matches!(runs, Partials::Runs(_)), "a keyless combine folds");
    let rows = Rows::new(2000);
    let columns = rows.columns();
    let batch = WcolBatch {
        row_count: 2000,
        dict_scope: 0,
        columns: &columns,
    };
    let mut places = Places::default();
    place(&mut places, &inputs, &batch).unwrap();
    let columns = Columns {
        batch: batch.columns,
        places: &places,
    };
    let filtered = every_third_dropped(2000);
    let none = SelectionMask::with_rows(2000);
    let rw = schema.row_words();
    for (selection, range) in [
        (None, 0..2000),
        (Some(&filtered), 0..2000),
        (Some(&filtered), 5..1234),
        // Row 9 is NULL in every column: COUNT(*) alone counts it.
        (None, 9..10),
    ] {
        let mut rows_built = Built::new(&schema, &config, 2000);
        let next = build(
            &mut rows_built,
            &schema,
            &inputs,
            &Partials::Rows,
            columns,
            selection,
            range.clone(),
        );
        assert_eq!(next, Ok(range.end));
        let mut merged = vec![0; rw];
        let mut arena = sketch::Arena::new(0).unwrap();
        for words in rows_built.words[..rows_built.rows * rw].chunks(rw) {
            agg::merge_row(schema.aggs(), &mut merged, &mut arena, words, &[]).unwrap();
        }
        let mut folded = Built::new(&schema, &config, 1);
        let next = build(
            &mut folded,
            &schema,
            &inputs,
            &runs,
            columns,
            selection,
            range.clone(),
        );
        assert_eq!(next, Ok(range.end));
        assert_eq!((folded.rows, folded.from[0]), (1, range.start as u32));
        assert_eq!(
            folded.batch().key(0),
            rows_built.batch().key(0),
            "{range:?}"
        );
        assert_eq!(folded.words[..rw], merged[..], "{range:?}");
    }
    // A build that keeps no row adds nothing.
    let mut folded = Built::new(&schema, &config, 1);
    let next = build(
        &mut folded,
        &schema,
        &inputs,
        &runs,
        columns,
        Some(&none),
        0..2000,
    );
    assert_eq!((next, folded.rows), (Ok(2000), 0));
}

/// Each partial's run, and its states: its key's first row, the row after its last, then
/// each aggregate's state.
type Partial = (u32, u32, Vec<State>);

fn partials_of(built: &Built, schema: &Schema) -> Vec<Partial> {
    let rw = schema.row_words();
    (0..built.rows)
        .map(|i| {
            let words = &built.words[i * rw..][..rw];
            let states = agg::spans(schema.aggs())
                .map(|(agg, span)| agg::read(agg, &words[span]))
                .collect();
            (built.from[i], built.ends[i], states)
        })
        .collect()
}

/// Kept rows with equal keys, one after another, make one partial, across the rows dropped
/// between them: NULL equals NULL and -0.0 equals 0.0; a NaN equals nothing. A row joining a
/// run needs no room, and one starting a run waits for the next build when there is none.
#[test]
fn kept_rows_with_equal_keys_one_after_another_make_one_partial() {
    let catalog = catalog();
    let job = combine(
        vec![0, 1],
        vec![
            agg(AggKind::CountStar, None, 0),
            agg(AggKind::Sum, Some(0), 0),
        ],
        4 << 20,
    );
    let config = config(&job, &catalog, SLOT).unwrap();
    let schema = config.schema.clone();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let partials = Partials::of(&schema, &inputs);
    let nan = f64::NAN;
    // Row 1 and every third after it are dropped when filtered.
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: &[7, 9, 7, 0, 0, 0, 7, 7, 7],
            nulls: &[1, 1, 1, 0, 0, 0, 1, 1, 1],
        },
        WcolColumn::F64 {
            column: 1,
            values: &[0.0, 9.0, -0.0, 1.0, 1.0, 1.0, nan, nan, nan],
            nulls: &[1; 9],
        },
    ];
    let batch = WcolBatch {
        row_count: 9,
        dict_scope: 0,
        columns: &columns,
    };
    let mut places = Places::default();
    place(&mut places, &inputs, &batch).unwrap();
    let columns = Columns {
        batch: batch.columns,
        places: &places,
    };
    let filtered = every_third_dropped(9);
    let built_to = |end, capacity, selection: Option<&SelectionMask>| {
        let mut built = Built::new(&schema, &config, capacity);
        let rows = 0..end;
        let next = build(
            &mut built, &schema, &inputs, &partials, columns, selection, rows,
        );
        (next.unwrap(), partials_of(&built, &schema))
    };
    let built = |capacity, selection| built_to(9, capacity, selection);
    let count = |n| State::Count(n);
    let sum = |count, value| State::Int { count, value };
    let one = |from, g| (from, from + 1, vec![count(1), sum(1, g)]);
    assert_eq!(
        built(9, None),
        (
            9,
            vec![
                one(0, 7),
                one(1, 9),
                one(2, 7),
                (3, 6, vec![count(3), sum(0, 0)]),
                one(6, 7),
                one(7, 7),
                one(8, 7),
            ]
        )
    );
    let filtered_runs = vec![
        (0, 3, vec![count(2), sum(2, 14)]),
        (3, 6, vec![count(2), sum(0, 0)]),
        one(6, 7),
        one(8, 7),
    ];
    assert_eq!(built(9, Some(&filtered)), (9, filtered_runs.clone()));
    // Runs of a row each, their states taken a row at a time.
    assert_eq!(
        built_to(3, 9, None),
        (3, vec![one(0, 7), one(1, 9), one(2, 7)])
    );
    // Row 6 starts a run, with no room left for it.
    assert_eq!(built(2, Some(&filtered)), (6, filtered_runs[..2].to_vec()));
    // Rows 4 and 5 join the last partial a full build holds.
    let (next, runs) = built(4, None);
    assert_eq!((next, runs[3].0, runs[3].1), (6, 3, 6));
    // A run's key is its first row's: -0.0 is written as 0.0.
    let mut built = Built::new(&schema, &config, 9);
    build(
        &mut built,
        &schema,
        &inputs,
        &partials,
        columns,
        Some(&filtered),
        0..9,
    )
    .unwrap();
    let batch = built.batch();
    let key = |i| read_key(&schema, batch.key(i)).collect::<Vec<_>>();
    assert_eq!(key(0), [Part::Int(7), Part::Float(0.0)]);
    assert_eq!(key(1), [Part::Null, Part::Float(1.0)]);
}

/// A keyed build's partials, a run each, merge to what its rows' partials merge to, group by
/// group, word for word: runs broken by either key part, NULLs, signed zeros, NaNs and dropped
/// rows, with every aggregate folds.
#[test]
fn a_keyed_build_folds_each_run_into_the_partial_its_rows_merge_to() {
    use AggKind::{Avg, Count, CountStar, Max, Min, Sum};
    let catalog = catalog();
    let job = combine(
        vec![0, 1],
        vec![
            agg(CountStar, None, 0),
            agg(Count, Some(2), 0),
            agg(Sum, Some(0), 3),
            agg(Min, Some(0), -2),
            agg(Max, Some(0), 5),
            agg(Avg, Some(0), 0),
            agg(Min, Some(1), 0),
            agg(Max, Some(1), 2),
        ],
        4 << 20,
    );
    let config = config(&job, &catalog, SLOT).unwrap();
    let schema = config.schema.clone();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let runs = Partials::of(&schema, &inputs);
    let n = 2000;
    // Runs of 20 and 8 rows; 0.0 then -0.0 is one run, and the NaNs a partial each.
    let floats = [0.0, -0.0, 2.5, f64::NAN, 1.5, 0.0, 3.5, 4.5];
    let words: Vec<String> = (0..n).map(|r| format!("w{}", r / 4 % 3)).collect();
    let mut offsets = vec![0];
    for word in &words {
        offsets.push(offsets.last().unwrap() + word.len() as u32);
    }
    let ints: Vec<i64> = (0..n).map(|r| (r / 20 % 4) as i64).collect();
    let int_nulls: Vec<u8> = (0..n).map(|r| u8::from(r / 20 % 6 != 5)).collect();
    let floats: Vec<f64> = (0..n).map(|r| floats[r / 8 % 8]).collect();
    let float_nulls: Vec<u8> = (0..n).map(|r| u8::from(r % 61 != 60)).collect();
    let text_nulls: Vec<u8> = (0..n).map(|r| u8::from(r % 11 != 10)).collect();
    let bytes = words.concat().into_bytes();
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: &ints,
            nulls: &int_nulls,
        },
        WcolColumn::F64 {
            column: 1,
            values: &floats,
            nulls: &float_nulls,
        },
        WcolColumn::Utf8 {
            column: 2,
            offsets: &offsets,
            bytes: &bytes,
            nulls: &text_nulls,
        },
    ];
    let batch = WcolBatch {
        row_count: n,
        dict_scope: 0,
        columns: &columns,
    };
    let mut places = Places::default();
    place(&mut places, &inputs, &batch).unwrap();
    let columns = Columns {
        batch: batch.columns,
        places: &places,
    };
    let rw = schema.row_words();
    let merged = |built: &Built| {
        let mut groups = BTreeMap::<Vec<u8>, Vec<u64>>::new();
        let mut arena = sketch::Arena::new(0).unwrap();
        let batch = built.batch();
        for i in 0..built.rows {
            let group = groups.entry(batch.key(i).to_vec()).or_insert(vec![0; rw]);
            let words = &batch.rows[i * rw..][..rw];
            agg::merge_row(schema.aggs(), group, &mut arena, words, &[]).unwrap();
        }
        groups
    };
    let filtered = every_third_dropped(n);
    for (selection, range) in [
        (None, 0..n),
        (Some(&filtered), 0..n),
        (Some(&filtered), 5..1234),
    ] {
        let built = |partials: &Partials| {
            let mut built = Built::new(&schema, &config, n);
            let next = build(
                &mut built,
                &schema,
                &inputs,
                partials,
                columns,
                selection,
                range.clone(),
            );
            assert_eq!(next, Ok(range.end), "{range:?}");
            built
        };
        let (rows, folded) = (built(&Partials::Rows), built(&runs));
        assert!(
            folded.rows < rows.rows / 2,
            "{} of {}",
            folded.rows,
            rows.rows
        );
        assert_eq!(merged(&folded), merged(&rows), "{range:?}");
    }
}

/// Only a sketch keeps a partial a row: keyed, keyless and COUNT(DISTINCT) combines fold runs.
#[test]
fn only_a_combine_with_sketches_keeps_a_partial_a_row() {
    let catalog = catalog();
    let runs = |group_by, aggregates| {
        let job = combine(group_by, aggregates, 4 << 20);
        let schema = config(&job, &catalog, SLOT).unwrap().schema;
        let inputs = Inputs::of(&job, &catalog).unwrap();
        matches!(Partials::of(&schema, &inputs), Partials::Runs(_))
    };
    let sum = agg(AggKind::Sum, Some(0), 0);
    let sketch = agg(AggKind::ApproxDistinct, Some(1), 0);
    assert!(runs(vec![], vec![sum.clone()]));
    assert!(runs(vec![2], vec![sum.clone()]));
    assert!(runs(vec![], vec![agg(AggKind::CountDistinct, Some(0), 0)]));
    assert!(!runs(vec![], vec![sum, sketch.clone()]));
    assert!(!runs(vec![2], vec![sketch]));
}
