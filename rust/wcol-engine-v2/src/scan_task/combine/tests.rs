use super::*;
use std::collections::BTreeMap;
use std::sync::Arc;

use wcol_engine::for_v2::ir::ColumnKind;
use wcol_engine::for_v2::program::{AggExpr, AggKind};
use wcol_engine::for_v2::query::{PartialKeyPart, PartialStat};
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

/// Each aggregate reads its rows of a column as the combiner's input: COUNT(*) the rows, COUNT
/// whether each value is present, the others the numbers, a dictionary's by their ids.
#[test]
fn an_aggregate_reads_its_rows_of_a_column_as_an_input() {
    fn shown(agg: Agg, column: Option<&WcolColumn<'_>>) -> Result<String, String> {
        input(agg, column, 1..3).map(|input| format!("{input:?}"))
    }
    fn show(input: Input<'_>) -> Result<String, String> {
        Ok(format!("{input:?}"))
    }
    let present = [1, 0, 1];
    let ints = WcolColumn::I64 {
        column: 0,
        values: &[1, 2, 3],
        nulls: &present,
    };
    let floats = WcolColumn::F64 {
        column: 1,
        values: &[0.5, 1.5, 2.5],
        nulls: &present,
    };
    let text = WcolColumn::Utf8 {
        column: 2,
        offsets: &[0, 1, 1, 2],
        bytes: b"ab",
        nulls: &present,
    };
    let int_entries = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::Int(Arc::new(vec![7, 9])),
    };
    let float_entries = DictionaryValues {
        entries: DictEntries::Float(Arc::new(vec![0.25, 0.75])),
        ..int_entries.clone()
    };
    let text_entries = DictionaryValues {
        entries: DictEntries::Bytes {
            offsets: Arc::new(vec![0, 1, 2]),
            bytes: Arc::new(b"xy".to_vec()),
        },
        ..int_entries.clone()
    };
    let by_id = |dictionary| WcolColumn::DictId {
        column: 0,
        ids: &[1, 0, 1],
        nulls: &present,
        dictionary,
    };
    let (int_ids, float_ids, text_ids) = (
        by_id(&int_entries),
        by_id(&float_entries),
        by_id(&text_entries),
    );
    let present = &present[1..];
    assert_eq!(shown(Agg::Count, None), show(Input::Rows));
    assert_eq!(
        shown(Agg::Count, Some(&text)),
        show(Input::Present(present))
    );
    assert_eq!(
        shown(Agg::Count, Some(&text_ids)),
        show(Input::Present(present))
    );
    assert_eq!(
        shown(Agg::SumInt, Some(&ints)),
        show(Input::Int {
            values: &[2, 3],
            present
        })
    );
    assert_eq!(
        shown(Agg::MaxFloat, Some(&floats)),
        show(Input::Float {
            values: &[1.5, 2.5],
            present
        })
    );
    assert_eq!(
        shown(Agg::Sketch, Some(&int_ids)),
        show(Input::IntDict {
            ids: &[0, 1],
            entries: &[7, 9],
            present
        })
    );
    assert_eq!(
        shown(Agg::MinFloat, Some(&float_ids)),
        show(Input::FloatDict {
            ids: &[0, 1],
            entries: &[0.25, 0.75],
            present
        })
    );
    for agg in [Agg::SumInt, Agg::Sketch] {
        assert!(shown(agg, Some(&text)).is_err(), "{agg:?}");
        assert!(shown(agg, Some(&text_ids)).is_err(), "{agg:?}");
    }
}

/// A combine's keying of batches of `batch_rows`: its schema, inputs, and segment.
fn keying(group_by: Vec<u32>, batch_rows: usize) -> (Schema, Inputs, Keyed) {
    let catalog = catalog();
    let job = combine(group_by, vec![agg(AggKind::CountStar, None, 0)], 4 << 20);
    let config = config(&job, &catalog, SLOT).unwrap();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let keyed = Keyed::new(&config.schema, &config, batch_rows);
    (config.schema, inputs, keyed)
}

/// Key `rows` of `batch` as a new segment: the row after its last.
fn key(
    keyed: &mut Keyed,
    schema: &Schema,
    inputs: &Inputs,
    batch: &[WcolColumn<'_>],
    rows: Range<usize>,
) -> Result<usize, String> {
    let mut places = Places::default();
    let batch = WcolBatch {
        row_count: rows.end,
        dict_scope: 0,
        columns: batch,
    };
    place(&mut places, inputs, &batch).unwrap();
    let columns = Columns {
        batch: batch.columns,
        places: &places,
    };
    keyed.key(schema, inputs, columns, rows)
}

/// Key `k` of the segment.
fn key_at<'k>(keyed: &'k Keyed, schema: &'k Schema, k: u32) -> Vec<Part<'k>> {
    let span = keyed.key_offsets[k as usize] as usize..keyed.key_offsets[k as usize + 1] as usize;
    read_key(schema, &keyed.keys[span]).collect()
}

/// A range's kept rows are its set selection bits, from a row within a word to one within
/// another.
#[test]
fn kept_rows_are_a_ranges_set_bits() {
    let kept = [0b1001_0110, 0, 1 << 31 | 1];
    let rows = |range: Range<usize>| {
        let mut cursor = KeptRows::new(&kept, range);
        std::iter::from_fn(|| cursor.next(&kept)).collect::<Vec<_>>()
    };
    assert_eq!(rows(0..96), [1, 2, 4, 7, 64, 95]);
    assert_eq!(rows(2..65), [2, 4, 7, 64]);
    assert_eq!(rows(3..64), [4, 7]);
    assert_eq!(rows(8..95), [64]);
    assert_eq!(rows(40..40), Vec::<usize>::new());
}

/// Each kept row points at its key, and kept rows one after another with equal values, NULLs
/// too, at one key. A dropped row has no group, even after a batch that gave it one.
#[test]
fn kept_rows_point_at_their_keys_and_a_run_at_one() {
    let catalog = catalog();
    let job = combine(vec![0], vec![agg(AggKind::CountStar, None, 0)], 4 << 20);
    let config = config(&job, &catalog, SLOT).unwrap();
    let (schema, inputs, mut keyed) = keying(vec![0], 40);
    let mut combiner = Combiner::new(config).unwrap();
    let mut rows = Rows::new(40);
    rows.ints = (0..40).map(|r| r / 2).collect();
    let columns = rows.columns();
    keyed.keep(None, 40);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..40), Ok(40));
    keyed.look_up(&mut combiner).unwrap();
    assert_eq!(keyed.groups_of(0..40), 40);
    assert!(keyed.groups[..40].iter().all(|&g| g != NO_GROUP));
    let selection = every_third_dropped(40);
    keyed.keep(Some(&selection), 40);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..40), Ok(40));
    keyed.look_up(&mut combiner).unwrap();
    assert_eq!(keyed.groups_of(0..40), 40);
    let mut runs = 0;
    let mut last: Option<(Option<i64>, u32)> = None;
    for r in 0..40 {
        if !selection.is_selected(r) {
            assert_eq!(keyed.groups[r], NO_GROUP, "row {r}");
            continue;
        }
        assert_eq!(
            keyed.groups[r], keyed.ids[keyed.refs[r] as usize],
            "row {r}"
        );
        let value = (r % 5 != 4).then_some(r as i64 / 2);
        let part = value.map_or(Part::Null, Part::Int);
        assert_eq!(key_at(&keyed, &schema, keyed.refs[r]), [part], "row {r}");
        match last {
            Some((before, k)) if before == value => assert_eq!(keyed.refs[r], k, "row {r}"),
            _ => runs += 1,
        }
        last = Some((value, keyed.refs[r]));
    }
    assert_eq!(keyed.n_keys, runs);
}

/// Floats key by value: -0.0 is 0.0, and a NaN, equal to nothing, starts a key of its own.
#[test]
fn a_float_keys_by_its_value_and_a_nan_starts_a_key() {
    let (schema, inputs, mut keyed) = keying(vec![1], 6);
    let column = [WcolColumn::F64 {
        column: 1,
        values: &[0.0, -0.0, f64::NAN, f64::NAN, 1.0, 1.0],
        nulls: &[1; 6],
    }];
    keyed.keep(None, 6);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..6), Ok(6));
    assert_eq!(keyed.refs[..6], [0, 0, 1, 2, 3, 3]);
    assert_eq!(keyed.n_keys, 4);
    let [Part::Float(zero)] = key_at(&keyed, &schema, 0)[..] else {
        panic!("{:?}", key_at(&keyed, &schema, 0));
    };
    assert_eq!(zero.to_bits(), 0.0f64.to_bits());
}

/// With one dictionary column as the key, each entry is keyed once a segment: its later rows
/// point at its key. A new segment keys its entries again.
#[test]
fn a_dictionary_entry_is_keyed_once_a_segment() {
    let (schema, inputs, mut keyed) = keying(vec![0], 8);
    let entries = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::Int(Arc::new(vec![10, 20, 30])),
    };
    let column = [WcolColumn::DictId {
        column: 0,
        ids: &[0, 1, 0, 2, 1, 0, 0, 2],
        nulls: &[1, 1, 1, 0, 1, 1, 1, 1],
        dictionary: &entries,
    }];
    keyed.keep(None, 8);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..8), Ok(8));
    // 10, 20, 10, NULL, 20, 10, 10, 30.
    assert_eq!(keyed.refs[..8], [0, 1, 0, 2, 1, 0, 0, 3]);
    assert_eq!(keyed.n_keys, 4);
    let keys: Vec<_> = (0..4).map(|k| key_at(&keyed, &schema, k)).collect();
    let int = |v| vec![Part::Int(v)];
    assert_eq!(keys, [int(10), int(20), vec![Part::Null], int(30)]);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 4..8), Ok(8));
    assert_eq!(keyed.refs[4..8], [0, 1, 1, 2]);
    assert_eq!(keyed.n_keys, 3);
    assert_eq!(key_at(&keyed, &schema, 0), int(20));
}

/// A dictionary entry's group, once given, goes to its later rows with no key written, in this
/// batch and the next of the same dictionary, until a flush or another dictionary.
#[test]
fn a_dictionary_entrys_group_goes_to_its_later_rows_until_a_flush() {
    let catalog = catalog();
    let job = combine(vec![0], vec![agg(AggKind::CountStar, None, 0)], 4 << 20);
    let config = config(&job, &catalog, SLOT).unwrap();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let schema = config.schema.clone();
    let mut keyed = Keyed::new(&schema, &config, 8);
    let mut combiner = Combiner::new(config).unwrap();
    let entries = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::Int(Arc::new(vec![10, 20, 30])),
    };
    // 10, 20, 10, NULL, 20, 10, 10, 30.
    let column = [WcolColumn::DictId {
        column: 0,
        ids: &[0, 1, 0, 2, 1, 0, 0, 2],
        nulls: &[1, 1, 1, 0, 1, 1, 1, 1],
        dictionary: &entries,
    }];
    keyed.keep(None, 8);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..3), Ok(3));
    keyed.look_up(&mut combiner).unwrap();
    assert_eq!(keyed.given, 2);
    let (ten, twenty) = (keyed.ids[0], keyed.ids[1]);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 3..8), Ok(8));
    assert_eq!(keyed.refs[3..8], [0, GIVEN, GIVEN, GIVEN, 1]);
    assert_eq!(keyed.groups[4..7], [twenty, ten, ten]);
    assert_eq!(keyed.n_keys, 2, "NULL and 30");
    keyed.flushed();
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 3..8), Ok(8));
    assert_eq!(keyed.refs[3..8], [0, 1, 2, 2, 3]);
    keyed.look_up(&mut combiner).unwrap();
    keyed.keep(None, 8);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 4..8), Ok(8));
    assert_eq!(keyed.refs[4..8], [GIVEN; 4], "the next batch");
    // The next row group's dictionary, of the same entries.
    let next = DictionaryValues {
        scope: 1,
        ..entries.clone()
    };
    let column = [WcolColumn::DictId {
        column: 0,
        ids: &[0, 1, 0, 2, 1, 0, 0, 2],
        nulls: &[1, 1, 1, 0, 1, 1, 1, 1],
        dictionary: &next,
    }];
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 4..8), Ok(8));
    assert_eq!(keyed.refs[4..8], [0, 1, 1, 2]);
}

/// With no key, nothing is keyed but the one empty key, when a row is kept; each row takes the
/// one group from the selection, from a row within a word, and a dropped row none, even one
/// that had a group. A combiner with no room for the group stops at the first kept row.
#[test]
fn a_keyless_batch_takes_its_one_group_from_the_selection() {
    let catalog = catalog();
    let job = combine(vec![], vec![agg(AggKind::CountStar, None, 0)], 4 << 20);
    let config = config(&job, &catalog, SLOT).unwrap();
    let (schema, inputs, mut keyed) = keying(vec![], 40);
    let mut combiner = Combiner::new(config).unwrap();
    let rows = Rows::new(40);
    let columns = rows.columns();
    let selection = every_third_dropped(40);
    keyed.keep(Some(&selection), 40);
    keyed.groups[..40].fill(7);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 5..40), Ok(40));
    assert_eq!(keyed.n_keys, 1);
    assert_eq!(key_at(&keyed, &schema, 0), Vec::<Part>::new());
    keyed.look_up(&mut combiner).unwrap();
    assert_eq!(keyed.groups_of(5..40), 40);
    let one = keyed.ids[0];
    for r in 5..40 {
        let group = if selection.is_selected(r) {
            one
        } else {
            NO_GROUP
        };
        assert_eq!(keyed.groups[r], group, "row {r}");
    }
    assert_eq!(keyed.groups[..5], [7; 5], "rows before the range");
    // No row kept: no key, and no group.
    keyed.keep(Some(&SelectionMask::with_rows(40)), 40);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..40), Ok(40));
    assert_eq!(keyed.n_keys, 0);
    keyed.look_up(&mut combiner).unwrap();
    assert_eq!(keyed.groups_of(0..40), 40);
    assert!(keyed.groups[..40].iter().all(|&g| g == NO_GROUP));
    // The first kept row is 3; the combiner gives no group.
    let mut late = SelectionMask::with_rows(40);
    (3..40).for_each(|r| late.set_selected(r, true));
    keyed.keep(Some(&late), 40);
    keyed.groups[..40].fill(7);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..40), Ok(40));
    assert_eq!(keyed.groups_of(0..40), 3);
    assert_eq!(keyed.groups[..3], [NO_GROUP; 3]);
}

/// A segment ends at the row whose key its bytes have no room for; the next takes it.
#[test]
fn a_segment_ends_when_its_key_bytes_are_full() {
    let n = 16;
    let (schema, inputs, mut keyed) = keying(vec![2], n);
    let long = 8 << 10;
    let words: Vec<u8> = (0..n).flat_map(|r| vec![b'a' + r as u8; long]).collect();
    let offsets: Vec<u32> = (0..=n).map(|r| (r * long) as u32).collect();
    let column = [WcolColumn::Utf8 {
        column: 2,
        offsets: &offsets,
        bytes: &words,
        nulls: &[1; 16],
    }];
    keyed.keep(None, n);
    let fit = keyed.keys.len() / (schema.key_fixed() + long);
    assert!(fit < n, "{fit} keys fit");
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..n), Ok(fit));
    assert_eq!(keyed.n_keys, fit);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, fit..n), Ok(n));
    assert_eq!(keyed.n_keys, n - fit);
    for r in fit..n {
        let k = keyed.refs[r];
        let word = &words[r * long..][..long];
        assert_eq!(key_at(&keyed, &schema, k), [Part::Bytes(word)], "row {r}");
    }
}

#[test]
fn a_key_longer_than_a_frame_holds_is_an_error() {
    let (schema, inputs, mut keyed) = keying(vec![2], 2);
    let long = vec![b'x'; SLOT];
    let column = [WcolColumn::Utf8 {
        column: 2,
        offsets: &[0, 1, 1 + SLOT as u32],
        bytes: &[b"a".as_slice(), &long].concat(),
        nulls: &[1, 1],
    }];
    keyed.keep(None, 2);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..1), Ok(1));
    let err = key(&mut keyed, &schema, &inputs, &column, 0..2).unwrap_err();
    assert!(err.contains("longer than a frame holds"), "{err}");
}

/// Take `batch` `times` over as the scan task does, flushes and all: each frame's partition
/// and payload, and how many takes the batches needed, resumes counted.
fn run(
    output: &mut CombineOutput,
    batch: &WcolBatch<'_>,
    selection: &SelectionMask,
    times: usize,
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
    for _ in 0..times {
        output.take(batch, Some(selection)).unwrap();
        takes += 1;
        drain(output);
        while output.resuming() {
            assert!(output.take(batch, Some(selection)).is_err());
            output.resume(batch).unwrap();
            takes += 1;
            drain(output);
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

/// One aggregate's state as the frames hold it: its count, and its integer or float value.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Stat {
    count: u64,
    int: i128,
    float: f64,
}

impl Stat {
    fn of(agg: Agg, stat: &PartialStat) -> Self {
        let (int, float) = match agg {
            Agg::Count | Agg::Sketch => (0, 0.0),
            Agg::SumInt => (stat.sum_i, 0.0),
            Agg::MinInt => (stat.min_i, 0.0),
            Agg::MaxInt => (stat.max_i, 0.0),
            Agg::SumFloat => (0, stat.sum_f),
            Agg::MinFloat => (0, stat.min_f),
            Agg::MaxFloat => (0, stat.max_f),
        };
        Self {
            count: stat.count,
            int,
            float,
        }
    }

    /// One present value's state, or none's.
    fn one(present: bool, int: i128, float: f64) -> Self {
        match present {
            true => Self {
                count: 1,
                int,
                float,
            },
            false => Self::default(),
        }
    }

    fn merge(self, other: Self, agg: Agg) -> Self {
        if other.count == 0 {
            return self;
        }
        if self.count == 0 {
            return other;
        }
        let (int, float) = match agg {
            Agg::Count | Agg::Sketch => (0, 0.0),
            Agg::SumInt => (self.int + other.int, 0.0),
            Agg::MinInt => (self.int.min(other.int), 0.0),
            Agg::MaxInt => (self.int.max(other.int), 0.0),
            Agg::SumFloat => (0, self.float + other.float),
            Agg::MinFloat => (0, self.float.min(other.float)),
            Agg::MaxFloat => (0, self.float.max(other.float)),
        };
        Self {
            count: self.count + other.count,
            int,
            float,
        }
    }
}

/// Every aggregate's kind, with offsets: approx distinct too when `sketched`.
fn every_aggregate(sketched: bool) -> Vec<AggExpr> {
    use AggKind::{ApproxDistinct, Avg, Count, CountStar, Max, Min, Sum};
    let mut aggregates = vec![
        agg(CountStar, None, 0),
        agg(Count, Some(2), 0),
        agg(Sum, Some(0), 3),
        agg(Min, Some(0), -2),
        agg(Max, Some(0), 5),
        agg(Avg, Some(1), 0),
        agg(Sum, Some(1), 1),
        agg(Min, Some(1), 0),
        agg(Max, Some(1), 2),
    ];
    if sketched {
        aggregates.push(agg(ApproxDistinct, Some(0), 0));
    }
    aggregates
}

/// Row `r`'s state of each of [`every_aggregate`]: `g` is `(r / 2) % 300`, `f` is `r % 7` and a
/// half, and every fifth row is NULL.
fn states_of(r: usize, sketched: bool) -> Vec<Stat> {
    let present = r % 5 != 4;
    let (g, f) = (((r / 2) % 300) as i128, (r % 7) as f64 + 0.5);
    let mut states = vec![
        Stat::one(true, 0, 0.0),
        Stat::one(present, 0, 0.0),
        Stat::one(present, g + 3, 0.0),
        Stat::one(present, g - 2, 0.0),
        Stat::one(present, g + 5, 0.0),
        Stat::one(present, 0, f),
        Stat::one(present, 0, f + 1.0),
        Stat::one(present, 0, f),
        Stat::one(present, 0, f + 2.0),
    ];
    if sketched {
        states.push(Stat::one(present, 0, 0.0));
    }
    states
}

/// Each kept row, of a filtered batch or a whole one, updates its group, by `g` or with no
/// key, once: what the frames hold, merged
/// across flushes, is every aggregate's state of the group's rows. The same whether `g` and `f`
/// are plain or dictionary columns, with or without a sketch, with or without a combiner
/// filling mid-batch; each group goes to one partition, and the passed rows add up. The batch
/// is taken twice, so a dictionary's later batch finds its entries' groups.
#[test]
fn every_kept_row_updates_its_group_once_flushes_and_all() {
    let n = 2000;
    let catalog = catalog();
    let mut rows = Rows::new(n);
    rows.ints = (0..n as i64).map(|r| (r / 2) % 300).collect();
    rows.floats = (0..n).map(|r| (r % 7) as f64 + 0.5).collect();
    let plain = rows.columns();
    let g_entries = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::Int(Arc::new((0..300).collect())),
    };
    let f_entries = DictionaryValues {
        scope: 0,
        column: 1,
        entries: DictEntries::Float(Arc::new((0..7).map(|e| e as f64 + 0.5).collect())),
    };
    let g_ids: Vec<u32> = (0..n as u32).map(|r| (r / 2) % 300).collect();
    let f_ids: Vec<u32> = (0..n as u32).map(|r| r % 7).collect();
    let [_, _, text] = rows.columns();
    let dictionary = [
        WcolColumn::DictId {
            column: 0,
            ids: &g_ids,
            nulls: &rows.nulls,
            dictionary: &g_entries,
        },
        WcolColumn::DictId {
            column: 1,
            ids: &f_ids,
            nulls: &rows.nulls,
            dictionary: &f_entries,
        },
        text,
    ];
    let (filtered, all) = (every_third_dropped(n), SelectionMask::all(n));
    for (selection, group_by, sketched) in [
        (&filtered, vec![], false),
        (&filtered, vec![], true),
        (&filtered, vec![0], false),
        (&filtered, vec![0], true),
        (&all, vec![], false),
        (&all, vec![], true),
        (&all, vec![0], false),
    ] {
        let keyed = !group_by.is_empty();
        let job = |table_bytes| combine(group_by.clone(), every_aggregate(sketched), table_bytes);
        let mut expected: BTreeMap<String, Vec<Stat>> = BTreeMap::new();
        let schema = config(&job(4 << 20), &catalog, SLOT).unwrap().schema;
        for r in (0..n).filter(|&r| selection.is_selected(r)) {
            let key = match (keyed, r % 5 != 4) {
                (false, _) => vec![],
                (true, true) => vec![PartialKeyPart::Int(((r / 2) % 300) as i128)],
                (true, false) => vec![PartialKeyPart::Null],
            };
            let states = states_of(r, sketched);
            let states = states.iter().zip(&states).zip(schema.aggs());
            let states: Vec<Stat> = states.map(|((&a, &b), &agg)| a.merge(b, agg)).collect();
            let group = expected
                .entry(format!("{key:?}"))
                .or_insert_with(|| vec![Stat::default(); states.len()]);
            for ((state, row), &agg) in group.iter_mut().zip(states).zip(schema.aggs()) {
                *state = state.merge(row, agg);
            }
        }
        let small = config(&job(0), &catalog, SLOT).err();
        let Some(Unsupported::Budget(least)) = small else {
            panic!("{small:?}");
        };
        for (shape, columns) in [("plain", &plain), ("dictionary", &dictionary)] {
            let batch = WcolBatch {
                row_count: n,
                dict_scope: 0,
                columns,
            };
            for (table_bytes, fills) in [(4 << 20, false), (least as u64 + 4096, keyed)] {
                let at = format!(
                    "{group_by:?}, {shape}, sketched {sketched}, {table_bytes} bytes, all rows {}",
                    selection.all_selected()
                );
                let mut output = CombineOutput::open(&job(table_bytes), &catalog, SLOT, n).unwrap();
                let (frames, takes) = run(&mut output, &batch, selection, 2);
                assert_eq!(takes > 2, fills, "{at}: {takes} takes");
                let (mut merged, mut passed) = (BTreeMap::<String, Vec<Stat>>::new(), 0);
                let mut partition_of = BTreeMap::new();
                for (port, payload) in &frames {
                    let snapshot = snapshot_of(&schema, payload).unwrap();
                    passed += snapshot.passed_rows;
                    for group in snapshot.groups {
                        let key = format!("{:?}", group.key);
                        assert_eq!(*partition_of.entry(key.clone()).or_insert(*port), *port);
                        let into = merged
                            .entry(key)
                            .or_insert_with(|| vec![Stat::default(); group.stats.len()]);
                        for ((state, stat), &agg) in
                            into.iter_mut().zip(&group.stats).zip(schema.aggs())
                        {
                            *state = state.merge(Stat::of(agg, stat), agg);
                        }
                    }
                }
                assert_eq!(passed, 2 * selection.selected_count(), "{at}");
                assert_eq!(merged, expected, "{at}");
                if keyed {
                    let ports = partition_of.values();
                    assert!(ports.clone().any(|&p| p == 0) && ports.clone().any(|&p| p == 1));
                }
            }
        }
    }
}

/// A sketch arena that fills mid-update, before the table, flushes too: the rows before it are
/// taken, and the rest after the flush, once each.
#[test]
fn a_full_sketch_arena_flushes_mid_update_and_takes_the_rest() {
    let n = 20_000;
    let catalog = catalog();
    let mut rows = Rows::new(n);
    rows.ints = (0..n as i64).map(|r| r % 8).collect();
    let columns = rows.columns();
    let batch = WcolBatch {
        row_count: n,
        dict_scope: 0,
        columns: &columns,
    };
    let selection = every_third_dropped(n);
    let aggregates = || {
        vec![
            agg(AggKind::CountStar, None, 0),
            agg(AggKind::ApproxDistinct, Some(1), 0),
        ]
    };
    let small = config(&combine(vec![0], aggregates(), 0), &catalog, SLOT).err();
    let Some(Unsupported::Budget(least)) = small else {
        panic!("{small:?}");
    };
    let job = combine(vec![0], aggregates(), least as u64 + 4096);
    let mut output = CombineOutput::open(&job, &catalog, SLOT, n).unwrap();
    let schema = output.schema.clone();
    let (frames, takes) = run(&mut output, &batch, &selection, 1);
    // Eight groups fit the table: only the sketches, each of a distinct value a row, fill.
    assert!(takes > 1, "{takes} takes");
    let mut merged = BTreeMap::<String, (u64, u64)>::new();
    for (_, payload) in &frames {
        for group in snapshot_of(&schema, payload).unwrap().groups {
            let [rows, seen] = &group.stats[..] else {
                panic!("{:?}", group.stats);
            };
            let into = merged.entry(format!("{:?}", group.key)).or_default();
            *into = (into.0 + rows.count, into.1 + seen.count);
        }
    }
    let mut expected = BTreeMap::<String, (u64, u64)>::new();
    for r in (0..n).filter(|&r| selection.is_selected(r)) {
        let (key, present) = match r % 5 {
            4 => (PartialKeyPart::Null, 0),
            _ => (PartialKeyPart::Int((r % 8) as i128), 1),
        };
        let into = expected.entry(format!("{:?}", [key])).or_default();
        *into = (into.0 + 1, into.1 + present);
    }
    assert_eq!(merged, expected);
}
