use super::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use wcol_data::SelectionMask;

use crate::program::aggregates::text_hash;
use crate::program::types::{AggExpr, AggKind};
use wcol_aggregate::combine::Route;
use wcol_aggregate::pack::{Packing, CANONICAL, MAX_FIXED};
use wcol_aggregate::schema::{put_key, read_key, Part};
use wcol_aggregate::stream::MAX_FRAME;
use wcol_data::catalog::ColumnKind;
use wcol_data::{DictEntries, DictRef, DictionaryValues};

use crate::tasks::reduce::frames::decode;
use crate::tasks::scan::split_combine::{end_stream, group_rows, reduce};
use crate::testutil::{self, groups_of, KeyPart};

const INT32: i32 = 1;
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
        column("g2", ColumnKind::Number, INT64),
        column("g3", ColumnKind::Number, INT64),
        CatalogColumn {
            max_def: 0,
            ..column("n", ColumnKind::Number, INT32)
        },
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
        route: Route::Key,
        table_bytes,
    }
}

/// Keys with a text part are written a column at a time as their canonical keys, and hash as
/// those do: text plain, lent or a dictionary's, empty, long and NULL, next to an integer part,
/// with rows dropped and runs taken; and a pair's text group or text value.
#[test]
fn text_keys_are_written_as_their_canonical_keys() {
    let texts: [&[u8]; 4] = [b"", b"a", b"bb", b"a value longer than sixteen bytes"];
    let rows: usize = 96;
    let mut x = 41u64;
    let mut pick = |n: u64| {
        (0..rows)
            .map(|r| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                match r % 4 {
                    0 => x % n,
                    _ => (r as u64 / 4) % n,
                }
            })
            .collect::<Vec<u64>>()
    };
    let (t, t_nulls, g, g_nulls) = (pick(4), pick(5), pick(3), pick(5));
    let present = |nulls: &[u64]| nulls.iter().map(|&n| u8::from(n != 0)).collect::<Vec<u8>>();
    let (t_nulls, g_nulls) = (present(&t_nulls), present(&g_nulls));
    let g: Vec<i64> = g.iter().map(|&v| v as i64 - 1).collect();
    let t_ids: Vec<u32> = t.iter().map(|&i| i as u32).collect();
    let row_text = |r: usize| texts[t[r] as usize];
    // Plain, one value after another; lent, each a span of the entries' bytes.
    let plain: Vec<u8> = (0..rows).flat_map(|r| row_text(r).to_vec()).collect();
    let plain_offsets: Vec<u32> = std::iter::once(0)
        .chain((0..rows).scan(0, |end, r| {
            *end += row_text(r).len() as u32;
            Some(*end)
        }))
        .collect();
    let ends: Vec<u32> = texts
        .iter()
        .scan(0, |end, text| {
            *end += text.len() as u32;
            Some(*end)
        })
        .collect();
    let entries: Vec<u8> = texts.concat();
    let starts: Vec<u32> = t
        .iter()
        .map(|&i| ends[i as usize] - texts[i as usize].len() as u32)
        .collect();
    let lengths: Vec<u32> = t.iter().map(|&i| texts[i as usize].len() as u32).collect();
    let dictionary = DictionaryValues {
        scope: 0,
        column: 2,
        entries: DictEntries::Bytes {
            ends: Arc::new(ends.clone()),
            bytes: Arc::new(entries.clone()),
        },
    };
    let shapes = [
        WcolColumn::Utf8 {
            column: 2,
            offsets: &plain_offsets,
            lengths: None,
            bytes: &plain,
            nulls: &t_nulls,
        },
        WcolColumn::Utf8 {
            column: 2,
            offsets: &starts,
            lengths: Some(&lengths),
            bytes: &entries,
            nulls: &t_nulls,
        },
        WcolColumn::DictId {
            column: 2,
            ids: &t_ids,
            nulls: &t_nulls,
            dictionary: DictRef::Shared(&dictionary),
        },
    ];
    let int = WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&g),
        nulls: &g_nulls,
    };
    let part = |r: usize, column: u32| match column {
        0 if g_nulls[r] != 0 => Part::Int(g[r]),
        2 if t_nulls[r] != 0 => Part::Bytes(row_text(r)),
        _ => Part::Null,
    };
    let count = || vec![agg(AggKind::CountStar, None, 0)];
    let distinct = |column| vec![agg(AggKind::CountDistinct, Some(column), 0)];
    let kept: Vec<u32> = (0..rows.div_ceil(32))
        .map(|w| {
            (0..32)
                .filter(|b| (w * 32 + b) % 3 != 2)
                .fold(0, |m, b| m | 1 << b)
        })
        .collect();
    for text in shapes {
        for (group_by, aggregates) in [
            (vec![2], count()),
            (vec![0, 2], count()),
            (vec![2], distinct(0)),
            (vec![0], distinct(2)),
        ] {
            for hashing in [false, true] {
                let (schema, inputs, mut keyed) =
                    keying_with(group_by.clone(), aggregates.clone(), rows);
                assert_eq!(schema.packing(), &CANONICAL, "{group_by:?}");
                keyed.keep_words(Some(&kept), rows);
                let batch = [int, text];
                let end = key_finding(&mut keyed, &schema, &inputs, &batch, 0..rows, hashing);
                assert_eq!(end, Ok(rows));
                let mut canonical = vec![0; schema.max_key_bytes()];
                for r in (0..rows).filter(|r| r % 3 != 2) {
                    let parts: Vec<Part> = inputs.keys.iter().map(|&c| part(r, c)).collect();
                    let len = put_key(&schema, &parts, &mut canonical).unwrap();
                    let k = keyed.refs[r] as usize;
                    let span = keyed.key_offsets[k] as usize..keyed.key_offsets[k + 1] as usize;
                    assert_eq!(&keyed.keys[span], &canonical[..len], "row {r}: {parts:?}");
                    let hash = key_hash(&schema, &CANONICAL, &canonical[..len]);
                    assert_eq!(keyed.hashes[k], hash, "row {r}: {parts:?}");
                }
            }
        }
    }
}

/// A text value the plan keys by its hash, `COUNT(DISTINCT s)` with no GROUP BY, is written as
/// the hash's word; a NULL as NULL.
#[test]
fn text_keyed_by_its_hash_is_written_as_the_hash() {
    let (schema, inputs, mut keyed) =
        keying_with(vec![], vec![agg(AggKind::CountDistinct, Some(2), 0)], 3);
    assert!(inputs.hashed);
    let column = [WcolColumn::Utf8 {
        column: 2,
        offsets: &[0, 2, 2, 4],
        lengths: None,
        bytes: b"abcd",
        nulls: &[1, 0, 1],
    }];
    keyed.keep_words(None, 3);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..3), Ok(3));
    let parts: Vec<_> = (0..3)
        .map(|r| key_at(&keyed, &schema, keyed.refs[r]))
        .collect();
    let hash = |text: &[u8]| Part::Int(text_hash(text));
    assert_eq!(parts, [[hash(b"ab")], [Part::Null], [hash(b"cd")]]);
}

/// Unique keys fill a small table, Adaptive switches to forwarding, and later rows still
/// merge to the same groups.
#[test]
fn unique_keys_switch_to_forward_from_the_scan() {
    let n = 80;
    let catalog = catalog();
    let job_of =
        |table_bytes| combine(vec![0], vec![agg(AggKind::CountStar, None, 0)], table_bytes);
    let small = config(&job_of(0), &catalog, SLOT).err();
    let Some(Unsupported::Budget(least)) = small else {
        panic!("{small:?}");
    };
    let job = job_of(least as u64 + 4096);
    let schema = config(&job, &catalog, SLOT).unwrap().schema;
    let mut output = CombineOutput::open(&job, &catalog, SLOT, n).unwrap();
    assert!(!output.combiner.forwarding());
    let ints: Vec<i64> = (0..n as i64).collect();
    let nulls = vec![1u8; n];
    let columns = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&ints),
        nulls: &nulls,
    }];
    let batch = WcolBatch {
        row_count: n,
        dict_scope: 0,
        columns: &columns,
    };
    let (frames, _) = run(&mut output, &batch, &SelectionMask::all(n), 2);
    let mut by_key: BTreeMap<String, u64> = BTreeMap::new();
    for (_, payload) in &frames {
        for group in groups_of(&schema, payload) {
            *by_key.entry(format!("{:?}", group.key)).or_insert(0) += group.stats[0].count;
        }
    }
    assert_eq!(by_key.len(), n);
    assert!(by_key.values().all(|&c| c == 2), "{by_key:?}");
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
                values: IntValues::I64(&self.ints),
                nulls: &self.nulls,
            },
            WcolColumn::F64 {
                column: 1,
                values: FloatValues::F64(&self.floats),
                nulls: &self.nulls,
            },
            WcolColumn::Utf8 {
                lengths: None,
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
        values: IntValues::I64(&[1, 2, 3]),
        nulls: &present,
    };
    let floats = WcolColumn::F64 {
        column: 1,
        values: FloatValues::F64(&[0.5, 1.5, 2.5]),
        nulls: &present,
    };
    let text = WcolColumn::Utf8 {
        lengths: None,
        column: 2,
        offsets: &[0, 1, 1, 2],
        bytes: b"ab",
        nulls: &present,
    };
    // INT32 and DOUBLE pages, which reach the aggregates at their width.
    let int_bytes: Vec<u8> = [7i32, 9].iter().flat_map(|v| v.to_le_bytes()).collect();
    let float_bytes: Vec<u8> = [0.25f64, 0.75]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    let int_entries = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::Int32(Arc::new(int_bytes.clone())),
    };
    let float_entries = DictionaryValues {
        entries: DictEntries::Double(Arc::new(float_bytes.clone())),
        ..int_entries.clone()
    };
    let text_entries = DictionaryValues {
        entries: DictEntries::byte_arrays(&[b"x", b"y"]),
        ..int_entries.clone()
    };
    let by_id = |dictionary| WcolColumn::DictId {
        column: 0,
        ids: &[1, 0, 1],
        nulls: &present,
        dictionary: DictRef::Shared(dictionary),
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
            values: IntRows::I64(&[2, 3]),
            present
        })
    );
    assert_eq!(
        shown(Agg::MaxFloat, Some(&floats)),
        show(Input::Float {
            values: FloatRows::F64(&[1.5, 2.5]),
            present
        })
    );
    assert_eq!(
        shown(Agg::Sketch, Some(&int_ids)),
        show(Input::IntDict {
            ids: &[0, 1],
            entries: IntEntries::Int32(&int_bytes),
            present
        })
    );
    assert_eq!(
        shown(Agg::MinFloat, Some(&float_ids)),
        show(Input::FloatDict {
            ids: &[0, 1],
            entries: FloatEntries::Double(&float_bytes),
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
    keying_with(group_by, vec![agg(AggKind::CountStar, None, 0)], batch_rows)
}

/// [`keying`] of a combine of `aggregates`.
fn keying_with(
    group_by: Vec<u32>,
    aggregates: Vec<AggExpr>,
    batch_rows: usize,
) -> (Schema, Inputs, Keyed) {
    let catalog = catalog();
    let job = combine(group_by, aggregates, 4 << 20);
    let config = config(&job, &catalog, SLOT).unwrap();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let keyed = Keyed::new(&config.schema, &config, batch_rows);
    (config.schema, inputs, keyed)
}

/// Key `rows` of `batch`, their runs marked, as a new segment: the row after its last.
fn key(
    keyed: &mut Keyed,
    schema: &Schema,
    inputs: &Inputs,
    batch: &[WcolColumn<'_>],
    rows: Range<usize>,
) -> Result<usize, String> {
    key_finding(keyed, schema, inputs, batch, rows, true)
}

/// [`key`], for a combiner that finds groups by key, or does not (`hashing`).
fn key_finding(
    keyed: &mut Keyed,
    schema: &Schema,
    inputs: &Inputs,
    batch: &[WcolColumn<'_>],
    rows: Range<usize>,
    hashing: bool,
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
    keyed.mark_runs(columns, inputs.keys.len(), rows.clone());
    keyed.key(schema, inputs, columns, rows, hashing)
}

/// Key `k` of the segment.
fn key_at<'k>(keyed: &'k Keyed, schema: &'k Schema, k: u32) -> Vec<Part<'k>> {
    let span = keyed.key_offsets[k as usize] as usize..keyed.key_offsets[k as usize + 1] as usize;
    let stored = &keyed.keys[span];
    match schema.packing() {
        Packing::Canonical => read_key(schema, stored).collect(),
        packing => {
            let mut canonical = [0; MAX_FIXED];
            let key = packing.unpack(stored, &mut canonical);
            read_key(schema, key)
                .map(|part| match part {
                    Part::Null => Part::Null,
                    Part::Int(v) => Part::Int(v),
                    Part::Float(v) => Part::Float(v),
                    Part::Bytes(_) => unreachable!("a packed key has no string"),
                })
                .collect()
        }
    }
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
    keyed.keep_words(None, 40);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..40), Ok(40));
    keyed.look_up(&mut combiner).unwrap();
    assert_eq!(keyed.groups_of(0..40), 40);
    assert!(keyed.groups[..40].iter().all(|&g| g != NO_GROUP));
    let selection = every_third_dropped(40);
    keyed.keep_words(selection.words(), 40);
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
fn a_float_keys_by_its_canonical_value() {
    let (schema, inputs, mut keyed) = keying(vec![1], 6);
    let column = [WcolColumn::F64 {
        column: 1,
        values: FloatValues::F64(&[0.0, -0.0, f64::NAN, f64::NAN, 1.0, 1.0]),
        nulls: &[1; 6],
    }];
    keyed.keep_words(None, 6);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..6), Ok(6));
    // -0.0 runs on from 0.0, and a NaN from a NaN.
    assert_eq!(keyed.refs[..6], [0, 0, 1, 1, 2, 2]);
    assert_eq!(keyed.n_keys, 3);
    let [Part::Float(zero)] = key_at(&keyed, &schema, 0)[..] else {
        panic!("{:?}", key_at(&keyed, &schema, 0));
    };
    assert_eq!(zero.to_bits(), 0.0f64.to_bits());
}

/// Keys written a column at a time are the canonical keys of the rows' values, packed, and
/// hash as those do: plain and dictionary columns alike, narrow integers widened, floats
/// canonical, NULLs masked, with rows dropped and runs taken.
#[test]
fn column_keys_pack_and_hash_as_their_canonical_keys() {
    let ints = DictionaryValues {
        scope: 0,
        column: 3,
        entries: DictEntries::int64(&[10, -20, i64::MAX, i64::MIN]),
    };
    let floats = DictionaryValues {
        scope: 0,
        column: 1,
        entries: DictEntries::double(&[0.0, -0.0, 1.5, f64::NAN, -2.0]),
    };
    let rows: usize = 96;
    // Runs of a value, as in sorted files, and values seen apart.
    let mut x = 23u64;
    let mut pick = |n: u64| {
        (0..rows)
            .map(|r| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                match r % 4 {
                    0 => x % n,
                    _ => (r as u64 / 4) % n,
                }
            })
            .collect::<Vec<u64>>()
    };
    let (g, g_nulls, f, f_nulls, g2, g2_nulls) =
        (pick(5), pick(5), pick(5), pick(5), pick(4), pick(5));
    let g: Vec<i32> = g.iter().map(|&v| v as i32 * -7_000).collect();
    let present = |nulls: &[u64]| nulls.iter().map(|&n| u8::from(n != 0)).collect::<Vec<u8>>();
    let (g_nulls, f_nulls, g2_nulls) = (present(&g_nulls), present(&f_nulls), present(&g2_nulls));
    let ids = |v: &[u64]| v.iter().map(|&i| i as u32).collect::<Vec<u32>>();
    let (f_ids, g2_ids) = (ids(&f), ids(&g2));
    let plain = WcolColumn::I64 {
        column: 0,
        values: IntValues::I32(&g),
        nulls: &g_nulls,
    };
    let float_dict = WcolColumn::DictId {
        column: 1,
        ids: &f_ids,
        nulls: &f_nulls,
        dictionary: DictRef::Shared(&floats),
    };
    let int_dict = WcolColumn::DictId {
        column: 3,
        ids: &g2_ids,
        nulls: &g2_nulls,
        dictionary: DictRef::Shared(&ints),
    };
    let parts_of = |r: usize, columns: &[u32]| -> Vec<Part<'static>> {
        columns
            .iter()
            .map(|&c| match c {
                0 if g_nulls[r] != 0 => Part::Int(i64::from(g[r])),
                1 if f_nulls[r] != 0 => {
                    Part::Float([0.0, -0.0, 1.5, f64::NAN, -2.0][f[r] as usize])
                }
                3 if g2_nulls[r] != 0 => Part::Int([10, -20, i64::MAX, i64::MIN][g2[r] as usize]),
                _ => Part::Null,
            })
            .collect()
    };
    // Every third row dropped.
    let kept: Vec<u32> = (0..rows.div_ceil(32))
        .map(|w| {
            (0..32)
                .filter(|b| (w * 32 + b) % 3 != 2)
                .fold(0, |m, b| m | 1 << b)
        })
        .collect();
    for (group_by, batch) in [
        (vec![0, 1, 3], vec![plain, float_dict, int_dict]),
        (vec![1, 3], vec![float_dict, int_dict]),
    ] {
        for hashing in [false, true] {
            let (schema, inputs, mut keyed) = keying(group_by.clone(), rows);
            let Packing::Fixed(fixed) = schema.packing() else {
                panic!("numeric keys pack");
            };
            keyed.keep_words(Some(&kept), rows);
            let end = key_finding(&mut keyed, &schema, &inputs, &batch, 0..rows, hashing);
            assert_eq!(end, Ok(rows));
            let mut canonical = vec![0; schema.max_key_bytes()];
            let mut packed = [0; MAX_FIXED];
            for r in (0..rows).filter(|r| r % 3 != 2) {
                let parts = parts_of(r, &group_by);
                let len = put_key(&schema, &parts, &mut canonical).unwrap();
                fixed.pack(&canonical[..len], &mut packed).unwrap();
                let k = keyed.refs[r] as usize;
                let stored =
                    &keyed.keys[keyed.key_offsets[k] as usize..keyed.key_offsets[k + 1] as usize];
                assert_eq!(stored, &packed[..fixed.key_len()], "row {r}: {parts:?}");
                let hash = key_hash(&schema, &CANONICAL, &canonical[..len]);
                assert_eq!(keyed.hashes[k], hash, "row {r}: {parts:?}");
            }
        }
    }
}

/// With one dictionary column as the key, each entry is keyed once a segment: its later rows
/// point at its key. A new segment keys its entries again.
#[test]
fn a_dictionary_entry_is_keyed_once_a_segment() {
    let (schema, inputs, mut keyed) = keying(vec![0], 8);
    let entries = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::int64(&[10, 20, 30]),
    };
    let column = [WcolColumn::DictId {
        column: 0,
        ids: &[0, 1, 0, 2, 1, 0, 0, 2],
        nulls: &[1, 1, 1, 0, 1, 1, 1, 1],
        dictionary: DictRef::Shared(&entries),
    }];
    keyed.keep_words(None, 8);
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

/// While the combiner appends, a run of one dictionary tuple still takes one key, found by its
/// ids, a NULL part matching any NULL; an entry seen apart is keyed again, the cache unprobed.
#[test]
fn an_appending_combiner_keys_dictionary_runs_by_their_ids_alone() {
    let (schema, inputs, mut keyed) = keying(vec![0], 8);
    let entries = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::int64(&[10, 20, 30]),
    };
    let column = [WcolColumn::DictId {
        column: 0,
        ids: &[0, 0, 1, 1, 2, 0, 2, 2],
        nulls: &[1, 1, 1, 0, 0, 1, 1, 1],
        dictionary: DictRef::Shared(&entries),
    }];
    keyed.keep_words(None, 8);
    let keyed_rows = key_finding(&mut keyed, &schema, &inputs, &column, 0..8, false);
    assert_eq!(keyed_rows, Ok(8));
    // 10, 10, 20, NULL, NULL, 10, 30, 30.
    assert_eq!(keyed.refs[..8], [0, 0, 1, 2, 2, 3, 4, 4]);
    let keys: Vec<_> = (0..5).map(|k| key_at(&keyed, &schema, k)).collect();
    let int = |v| vec![Part::Int(v)];
    assert_eq!(keys, [int(10), int(20), vec![Part::Null], int(10), int(30)]);
    assert_eq!(keyed.stats.dict_hits, 0);
    // Finding groups by key, the 10 seen apart takes its first key from the cache.
    let keyed_rows = key_finding(&mut keyed, &schema, &inputs, &column, 0..8, true);
    assert_eq!(keyed_rows, Ok(8));
    assert_eq!(keyed.refs[..8], [0, 0, 1, 2, 2, 0, 3, 3]);
    assert_eq!(keyed.stats.dict_hits, 1);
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
        entries: DictEntries::int64(&[10, 20, 30]),
    };
    // 10, 20, 10, NULL, 20, 10, 10, 30.
    let column = [WcolColumn::DictId {
        column: 0,
        ids: &[0, 1, 0, 2, 1, 0, 0, 2],
        nulls: &[1, 1, 1, 0, 1, 1, 1, 1],
        dictionary: DictRef::Shared(&entries),
    }];
    keyed.keep_words(None, 8);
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
    keyed.keep_words(None, 8);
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
        dictionary: DictRef::Shared(&next),
    }];
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 4..8), Ok(8));
    assert_eq!(keyed.refs[4..8], [0, 1, 1, 2]);
}

/// Three dictionary columns: a tuple is keyed once, later rows take its group, and a flush
/// or a new dictionary drops the mapping. Duplicate dictionary entries with equal values
/// still share a group.
#[test]
fn dictionary_id_tuples_map_to_groups_until_a_flush() {
    let catalog = catalog();
    let job = combine(
        vec![0, 3, 4],
        vec![agg(AggKind::CountStar, None, 0)],
        4 << 20,
    );
    let config = config(&job, &catalog, SLOT).unwrap();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let schema = config.schema.clone();
    let mut keyed = Keyed::new(&schema, &config, 8);
    let mut combiner = Combiner::new(config).unwrap();
    let os = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::int64(&[1, 2]),
    };
    let ua = DictionaryValues {
        column: 3,
        entries: DictEntries::int64(&[10, 20, 10]),
        ..os.clone()
    };
    let refresh = DictionaryValues {
        column: 4,
        entries: DictEntries::int64(&[0, 1]),
        ..os.clone()
    };
    let present = [1u8; 8];
    let columns = [
        WcolColumn::DictId {
            column: 0,
            ids: &[0, 1, 0, 0, 1, 0, 0, 1],
            nulls: &present,
            dictionary: DictRef::Shared(&os),
        },
        WcolColumn::DictId {
            column: 3,
            ids: &[0, 1, 0, 2, 1, 0, 2, 1],
            nulls: &present,
            dictionary: DictRef::Shared(&ua),
        },
        WcolColumn::DictId {
            column: 4,
            ids: &[0, 1, 0, 0, 1, 0, 0, 1],
            nulls: &present,
            dictionary: DictRef::Shared(&refresh),
        },
    ];
    keyed.keep_words(None, 8);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..8), Ok(8));
    // (1,10,0), (2,20,1), (1,10,0), (1,10,0) via ua entry 2, (2,20,1), ...
    assert_eq!(keyed.n_keys, 3);
    keyed.look_up(&mut combiner).unwrap();
    let (a, b, dup) = (keyed.ids[0], keyed.ids[1], keyed.ids[2]);
    assert_eq!(dup, a, "equal logical values share a group");
    assert_ne!(a, b);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..8), Ok(8));
    assert_eq!(keyed.n_keys, 0);
    assert!(keyed.refs[..8].iter().all(|&r| r == GIVEN));
    assert_eq!(keyed.groups[..8], [a, b, a, a, b, a, a, b]);
    assert!(
        keyed.stats.dict_hits >= 8,
        "later rows of known tuples skip put_key: {:?}",
        keyed.stats
    );
    assert_eq!(keyed.stats.keys_built, 3);
    keyed.flushed();
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..8), Ok(8));
    assert_eq!(keyed.n_keys, 3, "a flush drops cached groups");
    keyed.look_up(&mut combiner).unwrap();
    let next_os = DictionaryValues {
        scope: 1,
        ..os.clone()
    };
    let next_ua = DictionaryValues {
        scope: 1,
        ..ua.clone()
    };
    let next_refresh = DictionaryValues {
        scope: 1,
        ..refresh.clone()
    };
    let columns = [
        WcolColumn::DictId {
            column: 0,
            ids: &[0, 1, 0, 0, 1, 0, 0, 1],
            nulls: &present,
            dictionary: DictRef::Shared(&next_os),
        },
        WcolColumn::DictId {
            column: 3,
            ids: &[0, 1, 0, 2, 1, 0, 2, 1],
            nulls: &present,
            dictionary: DictRef::Shared(&next_ua),
        },
        WcolColumn::DictId {
            column: 4,
            ids: &[0, 1, 0, 0, 1, 0, 0, 1],
            nulls: &present,
            dictionary: DictRef::Shared(&next_refresh),
        },
    ];
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..8), Ok(8));
    assert_eq!(keyed.n_keys, 3, "a new dictionary drops cached groups");
}

/// A cardinality product over the cache budget hashes packed dictionary ids instead of
/// allocating a dense table, and still maps a seen tuple to its group.
#[test]
fn a_large_dictionary_product_hashes_id_tuples() {
    let catalog = catalog();
    let job = combine(vec![0, 3], vec![agg(AggKind::CountStar, None, 0)], 4 << 20);
    let config = config(&job, &catalog, SLOT).unwrap();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let schema = config.schema.clone();
    let mut keyed = Keyed::new(&schema, &config, 6);
    let mut combiner = Combiner::new(config).unwrap();
    let left = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::int64(&(0..4_000).map(|i| i as i64).collect::<Vec<i64>>()),
    };
    let right = DictionaryValues {
        column: 3,
        entries: DictEntries::int64(&(0..4_000).map(|i| i as i64).collect::<Vec<i64>>()),
        ..left.clone()
    };
    let present = [1u8; 6];
    let columns = [
        WcolColumn::DictId {
            column: 0,
            ids: &[3, 9, 3, 1, 9, 3],
            nulls: &present,
            dictionary: DictRef::Shared(&left),
        },
        WcolColumn::DictId {
            column: 3,
            ids: &[7, 2, 7, 4, 2, 7],
            nulls: &present,
            dictionary: DictRef::Shared(&right),
        },
    ];
    keyed.keep_words(None, 6);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..6), Ok(6));
    assert_eq!(keyed.n_keys, 3);
    assert!(
        keyed.cache.bytes() <= DICT_CACHE_BYTES,
        "cache {} bytes",
        keyed.cache.bytes()
    );
    keyed.look_up(&mut combiner).unwrap();
    let (a, b, c) = (keyed.ids[0], keyed.ids[1], keyed.ids[2]);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..6), Ok(6));
    assert_eq!(keyed.n_keys, 0);
    assert_eq!(keyed.refs[..6], [GIVEN; 6]);
    assert_eq!(keyed.groups[..6], [a, b, a, c, b, a]);
}

/// More tuples in one segment than the packed-id hash starts with: the hash grows, and every
/// tuple's group still goes to its own cache slot, so the next batch finds each its own.
#[test]
fn tuples_keep_their_groups_when_the_id_hash_grows() {
    let catalog = catalog();
    let job = combine(vec![0, 3], vec![agg(AggKind::CountStar, None, 0)], 4 << 20);
    let config = config(&job, &catalog, SLOT).unwrap();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let schema = config.schema.clone();
    let rows = 4 * HASH_START;
    let mut keyed = Keyed::new(&schema, &config, rows);
    let mut combiner = Combiner::new(config).unwrap();
    let left = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::int64(&(0..4_000).map(|i| i as i64).collect::<Vec<i64>>()),
    };
    let right = DictionaryValues {
        column: 3,
        ..left.clone()
    };
    let present = vec![1u8; rows];
    let (a, b): (Vec<u32>, Vec<u32>) = (0..rows as u32).map(|r| (r * 7 % 3_989, r)).unzip();
    let columns = [
        WcolColumn::DictId {
            column: 0,
            ids: &a,
            nulls: &present,
            dictionary: DictRef::Shared(&left),
        },
        WcolColumn::DictId {
            column: 3,
            ids: &b,
            nulls: &present,
            dictionary: DictRef::Shared(&right),
        },
    ];
    keyed.keep_words(None, rows);
    assert_eq!(
        key(&mut keyed, &schema, &inputs, &columns, 0..rows),
        Ok(rows)
    );
    assert_eq!(keyed.n_keys, rows);
    keyed.look_up(&mut combiner).unwrap();
    let first: Vec<u32> = (0..rows)
        .map(|r| keyed.ids[keyed.refs[r] as usize])
        .collect();
    // Again, until every tuple's group is cached: the hash may grow between segments.
    for _ in 0..3 {
        assert_eq!(
            key(&mut keyed, &schema, &inputs, &columns, 0..rows),
            Ok(rows)
        );
        keyed.look_up(&mut combiner).unwrap();
        let again: Vec<u32> = (0..rows)
            .map(|r| match keyed.refs[r] {
                GIVEN => keyed.groups[r],
                k => keyed.ids[k as usize],
            })
            .collect();
        assert_eq!(again, first);
    }
}

/// A PLAIN key part next to a dictionary column keeps the dictionary cache off: later batches
/// write keys again.
#[test]
fn mixed_encodings_write_their_keys_again() {
    let catalog = catalog();
    let job = combine(vec![0, 3], vec![agg(AggKind::CountStar, None, 0)], 4 << 20);
    let config = config(&job, &catalog, SLOT).unwrap();
    let inputs = Inputs::of(&job, &catalog).unwrap();
    let schema = config.schema.clone();
    let mut keyed = Keyed::new(&schema, &config, 4);
    let mut combiner = Combiner::new(config).unwrap();
    let dict = DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::int64(&[10, 20]),
    };
    let present = [1u8; 4];
    let ints = [1i64, 1, 2, 1];
    let columns = [
        WcolColumn::DictId {
            column: 0,
            ids: &[0, 0, 1, 0],
            nulls: &present,
            dictionary: DictRef::Shared(&dict),
        },
        WcolColumn::I64 {
            column: 3,
            values: IntValues::I64(&ints),
            nulls: &present,
        },
    ];
    keyed.keep_words(None, 4);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..4), Ok(4));
    assert_eq!(keyed.n_keys, 3);
    keyed.look_up(&mut combiner).unwrap();
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..4), Ok(4));
    assert_eq!(
        keyed.n_keys, 3,
        "PLAIN parts do not cache groups by dict id"
    );
    assert!(keyed.refs[..4].iter().all(|&r| r != GIVEN));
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
    keyed.keep_words(selection.words(), 40);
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
    keyed.keep_words(SelectionMask::with_rows(40).words(), 40);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..40), Ok(40));
    assert_eq!(keyed.n_keys, 0);
    keyed.look_up(&mut combiner).unwrap();
    assert_eq!(keyed.groups_of(0..40), 40);
    assert!(keyed.groups[..40].iter().all(|&g| g == NO_GROUP));
    // The first kept row is 3; the combiner gives no group.
    let mut late = SelectionMask::with_rows(40);
    (3..40).for_each(|r| late.set_selected(r, true));
    keyed.keep_words(late.words(), 40);
    keyed.groups[..40].fill(7);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..40), Ok(40));
    assert_eq!(keyed.groups_of(0..40), 3);
    assert_eq!(keyed.groups[..3], [NO_GROUP; 3]);
}

/// A segment ends at the row whose key its bytes have no room for; the next takes it on, its
/// runs as the batch's marking found them.
#[test]
fn a_segment_ends_when_its_key_bytes_are_full() {
    let n = 32;
    let (schema, inputs, mut keyed) = keying(vec![2], n);
    let long = 8 << 10;
    // Runs of two rows, each of a value of its own.
    let words: Vec<u8> = (0..n)
        .flat_map(|r| vec![b'a' + (r / 2) as u8; long])
        .collect();
    let offsets: Vec<u32> = (0..=n).map(|r| (r * long) as u32).collect();
    let column = [WcolColumn::Utf8 {
        lengths: None,
        column: 2,
        offsets: &offsets,
        bytes: &words,
        nulls: &[1; 32],
    }];
    let mut places = Places::default();
    let batch = WcolBatch {
        row_count: n,
        dict_scope: 0,
        columns: &column,
    };
    place(&mut places, &inputs, &batch).unwrap();
    let columns = Columns {
        batch: batch.columns,
        places: &places,
    };
    keyed.keep_words(None, n);
    let fit = keyed.keys.len() / (schema.key_fixed() + long);
    assert!(fit < n / 2, "{fit} keys fit");
    keyed.mark_runs(columns, 1, 0..n);
    assert_eq!(
        keyed.key(&schema, &inputs, columns, 0..n, true),
        Ok(2 * fit)
    );
    assert_eq!(keyed.n_keys, fit);
    assert_eq!(
        keyed.key(&schema, &inputs, columns, 2 * fit..n, true),
        Ok(n)
    );
    assert_eq!(keyed.n_keys, n / 2 - fit);
    for r in 2 * fit..n {
        let k = keyed.refs[r];
        assert_eq!(k as usize, r / 2 - fit, "row {r}");
        let word = &words[r * long..][..long];
        assert_eq!(key_at(&keyed, &schema, k), [Part::Bytes(word)], "row {r}");
    }
}

/// A key that breaks what the plan proved of its column, a value wider than the column's type
/// or a NULL in a column that has none, fails the scan rather than packing wrong; the rows
/// before it key.
#[test]
fn a_key_past_its_proofs_is_an_error() {
    let (schema, inputs, mut keyed) = keying(vec![5], 2);
    let Packing::Fixed(fixed) = schema.packing() else {
        panic!("an integer key packs");
    };
    assert_eq!(fixed.key_len(), 4, "a REQUIRED INT32 needs no mask");
    let wide: (&[i64], &[u8]) = (&[1, 1 << 40], &[1, 1]);
    let null: (&[i64], &[u8]) = (&[1, 2], &[1, 0]);
    for (values, nulls) in [wide, null] {
        let column = [WcolColumn::I64 {
            column: 5,
            values: IntValues::I64(values),
            nulls,
        }];
        keyed.keep_words(None, 2);
        let err = key(&mut keyed, &schema, &inputs, &column, 0..2).unwrap_err();
        assert!(err.contains("breaks what the plan proved"), "{err}");
        assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..1), Ok(1));
        assert_eq!(key_at(&keyed, &schema, keyed.refs[0]), [Part::Int(1)]);
    }
}

#[test]
fn a_key_longer_than_a_frame_holds_is_an_error() {
    let (schema, inputs, mut keyed) = keying(vec![2], 2);
    let long = vec![b'x'; SLOT];
    let column = [WcolColumn::Utf8 {
        lengths: None,
        column: 2,
        offsets: &[0, 1, 1 + SLOT as u32],
        bytes: &[b"a".as_slice(), &long].concat(),
        nulls: &[1, 1],
    }];
    keyed.keep_words(None, 2);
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
    let mut drain = |output: &mut CombineOutput, lent: Option<&WcolBatch<'_>>| {
        while let Some(port) = output.combiner.next_partition() {
            assert_eq!(output.pending_port(), Some(port));
            assert_eq!(output.write(port, &mut slot[..SLOT - 1], lent), Ok(0));
            let n = output.write(port, &mut slot, lent).unwrap();
            assert!((1..=SLOT).contains(&n));
            frames.push((port, slot[HEADER_BYTES..n].to_vec()));
        }
    };
    let mut takes = 0;
    for _ in 0..times {
        output
            .take_words(batch, selection.words(), selection.selected_count())
            .unwrap();
        takes += 1;
        drain(output, Some(batch));
        while output.resuming() {
            assert!(output
                .take_words(batch, selection.words(), selection.selected_count())
                .is_err());
            output.resume(batch).unwrap();
            takes += 1;
            drain(output, Some(batch));
        }
    }
    output.end();
    drain(output, None);
    // Then each port's End frame, in port order.
    let mut ended = Vec::new();
    while let Some(port) = output.pending_port() {
        assert_eq!(
            output.write(port, &mut slot[..HEADER_BYTES - 1], None),
            Ok(0)
        );
        assert_eq!(output.write(port, &mut slot, None), Ok(HEADER_BYTES));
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
    fn of(agg: Agg, stat: &testutil::Stat) -> Self {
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
        entries: DictEntries::int64(&(0..300).collect::<Vec<i64>>()),
    };
    let f_entries = DictionaryValues {
        scope: 0,
        column: 1,
        entries: DictEntries::double(&(0..7).map(|e| e as f64 + 0.5).collect::<Vec<f64>>()),
    };
    let g_ids: Vec<u32> = (0..n as u32).map(|r| (r / 2) % 300).collect();
    let f_ids: Vec<u32> = (0..n as u32).map(|r| r % 7).collect();
    let [_, _, text] = rows.columns();
    let dictionary = [
        WcolColumn::DictId {
            column: 0,
            ids: &g_ids,
            nulls: &rows.nulls,
            dictionary: DictRef::Shared(&g_entries),
        },
        WcolColumn::DictId {
            column: 1,
            ids: &f_ids,
            nulls: &rows.nulls,
            dictionary: DictRef::Shared(&f_entries),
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
                (true, true) => vec![KeyPart::Int(((r / 2) % 300) as i128)],
                (true, false) => vec![KeyPart::Null],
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
                    passed += decode(&schema, payload).unwrap().header.passed_rows;
                    for group in groups_of(&schema, payload) {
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
        for group in groups_of(&schema, payload) {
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
            4 => (KeyPart::Null, 0),
            _ => (KeyPart::Int((r % 8) as i128), 1),
        };
        let into = expected.entry(format!("{:?}", [key])).or_default();
        *into = (into.0 + 1, into.1 + present);
    }
    assert_eq!(merged, expected);
}

/// Keyless integer offsets share one column fold: `SUM(x + k)` is `Σx + k·n`, `MIN(x + 10)`
/// is `min + 10`, and `COUNT(x)` is the present count.
#[test]
fn keyless_integer_offsets_share_one_column_fold() {
    let n = 40;
    let catalog = catalog();
    let values: Vec<i64> = (0..n as i64).collect();
    let nulls: Vec<u8> = (0..n).map(|r| u8::from(r % 5 != 4)).collect();
    let columns = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&values),
        nulls: &nulls,
    }];
    let batch = WcolBatch {
        row_count: n,
        dict_scope: 0,
        columns: &columns,
    };
    let selection = every_third_dropped(n);
    let mut aggregates = vec![
        agg(AggKind::CountStar, None, 0),
        agg(AggKind::Count, Some(0), 0),
        agg(AggKind::Min, Some(0), 10),
        agg(AggKind::Max, Some(0), -3),
    ];
    aggregates.extend((0..90).map(|k| agg(AggKind::Sum, Some(0), k as i8)));
    let job = combine(vec![], aggregates, 4 << 20);
    let mut output = CombineOutput::open(&job, &catalog, SLOT, n).unwrap();
    let (frames, _) = run(&mut output, &batch, &selection, 1);
    let schema = config(&job, &catalog, SLOT).unwrap().schema;
    let mut merged = vec![Stat::default(); schema.aggs().len()];
    for (_, payload) in &frames {
        for group in groups_of(&schema, payload) {
            for ((state, stat), &agg_kind) in merged.iter_mut().zip(&group.stats).zip(schema.aggs())
            {
                *state = state.merge(Stat::of(agg_kind, stat), agg_kind);
            }
        }
    }
    let mut expected = vec![Stat::default(); schema.aggs().len()];
    for r in (0..n).filter(|&r| selection.is_selected(r)) {
        let present = r % 5 != 4;
        let x = r as i128;
        let row = {
            let mut states = vec![
                Stat::one(true, 0, 0.0),
                Stat::one(present, 0, 0.0),
                Stat::one(present, x + 10, 0.0),
                Stat::one(present, x - 3, 0.0),
            ];
            states.extend((0..90).map(|k| Stat::one(present, x + k, 0.0)));
            states
        };
        for ((state, next), &agg_kind) in expected.iter_mut().zip(row).zip(schema.aggs()) {
            *state = state.merge(next, agg_kind);
        }
    }
    assert_eq!(merged, expected);
}

/// An all-null integer column still produces empty SUM/MIN (SQL NULL) while COUNT(*) counts
/// kept rows.
#[test]
fn all_null_keyless_sum_is_empty_and_count_star_counts_rows() {
    let n = 16;
    let catalog = catalog();
    let values = vec![7i64; n];
    let nulls = vec![0u8; n];
    let columns = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&values),
        nulls: &nulls,
    }];
    let batch = WcolBatch {
        row_count: n,
        dict_scope: 0,
        columns: &columns,
    };
    let job = combine(
        vec![],
        vec![
            agg(AggKind::CountStar, None, 0),
            agg(AggKind::Count, Some(0), 0),
            agg(AggKind::Sum, Some(0), 2),
            agg(AggKind::Min, Some(0), 10),
        ],
        4 << 20,
    );
    let mut output = CombineOutput::open(&job, &catalog, SLOT, n).unwrap();
    let selection = SelectionMask::all(n);
    let (frames, _) = run(&mut output, &batch, &selection, 1);
    let schema = config(&job, &catalog, SLOT).unwrap().schema;
    let mut merged = vec![Stat::default(); 4];
    for (_, payload) in &frames {
        for group in groups_of(&schema, payload) {
            for ((state, stat), &agg_kind) in merged.iter_mut().zip(&group.stats).zip(schema.aggs())
            {
                *state = state.merge(Stat::of(agg_kind, stat), agg_kind);
            }
        }
    }
    assert_eq!(
        merged,
        [
            Stat {
                count: n as u64,
                int: 0,
                float: 0.0
            },
            Stat::default(),
            Stat::default(),
            Stat::default(),
        ]
    );
}

fn keyless_job(aggregates: Vec<AggExpr>) -> Combine {
    combine(vec![], aggregates, 4 << 20)
}

fn merge_frames(schema: &Schema, frames: &[(u32, Vec<u8>)]) -> Vec<Stat> {
    let mut merged = vec![Stat::default(); schema.aggs().len()];
    for (_, payload) in frames {
        for group in groups_of(schema, payload) {
            for ((state, stat), &agg_kind) in merged.iter_mut().zip(&group.stats).zip(schema.aggs())
            {
                *state = state.merge(Stat::of(agg_kind, stat), agg_kind);
            }
        }
    }
    merged
}

fn take_keyless(
    aggregates: Vec<AggExpr>,
    values: &[i64],
    nulls: &[u8],
    selection: &SelectionMask,
) -> Vec<Stat> {
    let catalog = catalog();
    let column = WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(values),
        nulls,
    };
    let columns = [column];
    let batch = WcolBatch {
        row_count: values.len(),
        dict_scope: 0,
        columns: &columns,
    };
    let job = keyless_job(aggregates);
    let mut output = CombineOutput::open(&job, &catalog, SLOT, values.len().max(1)).unwrap();
    let (frames, _) = run(&mut output, &batch, selection, 1);
    let schema = config(&job, &catalog, SLOT).unwrap().schema;
    merge_frames(&schema, &frames)
}

/// `x + k` that does not fit in `i64` is still accumulated in `i128`, including negative offsets.
#[test]
fn keyless_fold_keeps_i64_offset_overflow_in_i128() {
    let values = [i64::MAX, i64::MAX, i64::MIN];
    let nulls = [1, 1, 1];
    let selection = SelectionMask::all(3);
    let aggregates = vec![
        agg(AggKind::Sum, Some(0), 1),
        agg(AggKind::Sum, Some(0), -1),
        agg(AggKind::Min, Some(0), 1),
        agg(AggKind::Max, Some(0), -1),
        agg(AggKind::Min, Some(0), -128),
        agg(AggKind::Max, Some(0), 127),
    ];
    let merged = take_keyless(aggregates, &values, &nulls, &selection);
    let n = 3i128;
    let sum = i128::from(i64::MAX) * 2 + i128::from(i64::MIN);
    assert_eq!(
        merged,
        [
            Stat {
                count: 3,
                int: sum + n,
                float: 0.0
            },
            Stat {
                count: 3,
                int: sum - n,
                float: 0.0
            },
            Stat {
                count: 3,
                int: i128::from(i64::MIN) + 1,
                float: 0.0
            },
            Stat {
                count: 3,
                int: i128::from(i64::MAX) - 1,
                float: 0.0
            },
            Stat {
                count: 3,
                int: i128::from(i64::MIN) - 128,
                float: 0.0
            },
            Stat {
                count: 3,
                int: i128::from(i64::MAX) + 127,
                float: 0.0
            },
        ]
    );
}

/// No rows, and a selection that keeps none, leave SUM/MIN empty and COUNT(*) at zero.
#[test]
fn empty_input_and_empty_selection_leave_sum_empty() {
    let aggregates = vec![
        agg(AggKind::CountStar, None, 0),
        agg(AggKind::Sum, Some(0), 5),
        agg(AggKind::Min, Some(0), -2),
    ];
    let empty = take_keyless(aggregates.clone(), &[], &[], &SelectionMask::all(0));
    assert_eq!(empty, vec![Stat::default(); 3]);
    let values = [1i64, 2, 3];
    let nulls = [1, 1, 1];
    let none = take_keyless(
        aggregates,
        &values,
        &nulls,
        &SelectionMask::with_rows(values.len()),
    );
    assert_eq!(none, vec![Stat::default(); 3]);
}

/// Two batches merged through the combiner equal one fold of their concatenation.
#[test]
fn two_keyless_partials_merge_to_the_full_fold() {
    let catalog = catalog();
    let aggregates = vec![
        agg(AggKind::CountStar, None, 0),
        agg(AggKind::Sum, Some(0), -7),
        agg(AggKind::Min, Some(0), 4),
        agg(AggKind::Max, Some(0), -3),
    ];
    let job = keyless_job(aggregates.clone());
    let schema = config(&job, &catalog, SLOT).unwrap().schema;
    let left = [i64::MAX, 0];
    let right = [i64::MIN, 12];
    let nulls = [1, 1];
    let mut output = CombineOutput::open(&job, &catalog, SLOT, 2).unwrap();
    let left_cols = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&left),
        nulls: &nulls,
    }];
    output
        .take_words(
            &WcolBatch {
                row_count: 2,
                dict_scope: 0,
                columns: &left_cols,
            },
            None,
            2,
        )
        .unwrap();
    let right_cols = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&right),
        nulls: &nulls,
    }];
    output
        .take_words(
            &WcolBatch {
                row_count: 2,
                dict_scope: 0,
                columns: &right_cols,
            },
            None,
            2,
        )
        .unwrap();
    output.end();
    let mut frames = Vec::new();
    let mut slot = vec![0; SLOT];
    while let Some(port) = output.combiner.next_partition() {
        let n = output.write(port, &mut slot, None).unwrap();
        frames.push((port, slot[HEADER_BYTES..n].to_vec()));
    }
    let merged = merge_frames(&schema, &frames);
    let both = [i64::MAX, 0, i64::MIN, 12];
    let once = take_keyless(aggregates, &both, &[1, 1, 1, 1], &SelectionMask::all(4));
    assert_eq!(merged, once);
}

/// A budget a little past the least table's: room for a few dozen packed pairs.
fn least_table_bytes(job: &Combine, catalog: &[CatalogColumn]) -> u64 {
    let small = config(job, catalog, SLOT).err();
    let Some(Unsupported::Budget(least)) = small else {
        panic!("{small:?}");
    };
    least as u64 + 1024
}

/// Drive `output` over `batch` `times`, draining through a buffer smaller than a frame so
/// each write is refused until the slot is whole: the scan task's backpressure.
fn run_tiny(
    output: &mut CombineOutput,
    batch: &WcolBatch<'_>,
    selection: &SelectionMask,
    times: usize,
) -> (Vec<u8>, usize) {
    let mut frames = Vec::new();
    let mut slot = vec![0; SLOT];
    let mut drain = |output: &mut CombineOutput, lent: Option<&WcolBatch<'_>>| {
        while let Some(port) = output.pending_port() {
            assert_eq!(
                output.write(port, &mut slot[..HEADER_BYTES - 1], lent),
                Ok(0)
            );
            let n = output.write(port, &mut slot, lent).unwrap();
            assert!(n >= HEADER_BYTES);
            if n > HEADER_BYTES {
                frames.extend_from_slice(&slot[..n]);
            }
        }
    };
    let mut takes = 0;
    for _ in 0..times {
        output
            .take_words(batch, selection.words(), selection.selected_count())
            .unwrap();
        takes += 1;
        drain(output, Some(batch));
        while output.resuming() {
            output.resume(batch).unwrap();
            takes += 1;
            drain(output, Some(batch));
        }
    }
    output.end();
    drain(output, None);
    (frames, takes)
}

fn reduce_counts(schema: &Schema, streams: &[&[u8]]) -> BTreeMap<Vec<u8>, Vec<u64>> {
    let mut owned: Vec<Vec<u8>> = streams.iter().map(|s| (*s).to_vec()).collect();
    for frames in &mut owned {
        end_stream(frames);
    }
    let refs: Vec<&[u8]> = owned.iter().map(|s| s.as_slice()).collect();
    let reduced = reduce(schema.clone(), None, &refs, 4 << 20, 0, None, None).unwrap();
    let mut counts = BTreeMap::new();
    for (key, row) in group_rows(schema, &reduced.bytes).unwrap() {
        counts.insert(key, row);
    }
    counts
}

/// Duplicate values across two scanners and mid-batch flushes fold to one distinct count
/// per (group, value). The same batch taken twice does not double COUNT(DISTINCT).
#[test]
fn distinct_values_are_counted_once_across_scans_flushes_and_reducers() {
    let n = 400;
    let catalog = catalog();
    let g: Vec<i64> = (0..n as i64).map(|r| r % 7).collect();
    let v: Vec<i64> = (0..n as i64).map(|r| r % 11).collect();
    let present = vec![1u8; n];
    let batch = WcolBatch {
        row_count: n,
        dict_scope: 0,
        columns: &[
            WcolColumn::I64 {
                column: 0,
                values: IntValues::I64(&g),
                nulls: &present,
            },
            WcolColumn::I64 {
                column: 3,
                values: IntValues::I64(&v),
                nulls: &present,
            },
        ],
    };
    let selection = SelectionMask::all(n);
    let job = |table_bytes| {
        combine(
            vec![0],
            vec![agg(AggKind::CountDistinct, Some(3), 0)],
            table_bytes,
        )
    };
    let schema = config(&job(4 << 20), &catalog, SLOT).unwrap().schema;
    assert!(schema.pairs());

    let mut unique = std::collections::BTreeSet::new();
    for r in 0..n {
        unique.insert((g[r], v[r]));
    }
    let mut expected: BTreeMap<i64, u64> = BTreeMap::new();
    for (group, _) in unique {
        *expected.entry(group).or_insert(0) += 1;
    }

    let mut one = CombineOutput::open(&job(4 << 20), &catalog, SLOT, n).unwrap();
    let (frames_one, _) = run_tiny(&mut one, &batch, &selection, 1);
    let once = reduce_counts(&schema, &[&frames_one]);

    let mut flushed = CombineOutput::open(
        &job(least_table_bytes(&job(0), &catalog)),
        &catalog,
        SLOT,
        n,
    )
    .unwrap();
    let (frames_flush, takes) = run_tiny(&mut flushed, &batch, &selection, 1);
    assert!(takes > 1, "a small table flushes mid-batch: {takes} takes");
    let after_flush = reduce_counts(&schema, &[&frames_flush]);
    assert_eq!(after_flush, once);

    let mut first = CombineOutput::open(&job(4 << 20), &catalog, SLOT, n).unwrap();
    let mut second = CombineOutput::open(&job(4 << 20), &catalog, SLOT, n).unwrap();
    let (frames_a, _) = run_tiny(&mut first, &batch, &selection, 1);
    let (frames_b, _) = run_tiny(&mut second, &batch, &selection, 1);
    let across_scans = reduce_counts(&schema, &[&frames_a, &frames_b]);
    assert_eq!(across_scans, once, "two scanners send the same pairs");

    let mut twice = CombineOutput::open(&job(4 << 20), &catalog, SLOT, n).unwrap();
    let (frames_twice, _) = run_tiny(&mut twice, &batch, &selection, 2);
    let after_twice = reduce_counts(&schema, &[&frames_twice]);
    assert_eq!(
        after_twice, once,
        "a second take of the same batch is not a new value"
    );

    let mut got: BTreeMap<i64, u64> = BTreeMap::new();
    for (key, row) in once {
        let parts: Vec<_> = read_key(schema.output(), &key).collect();
        let Part::Int(group) = parts[0] else {
            panic!("{parts:?}");
        };
        got.insert(group, row[0]);
    }
    assert_eq!(got, expected);
}

/// A group whose distinct column is exclusively NULL still arrives from COUNT(*). Empty
/// distinct state is identity: COUNT(DISTINCT) is 0, COUNT(*) is the rows.
#[test]
fn a_group_of_only_null_distinct_values_still_arrives_from_the_ordinary_stream() {
    let catalog = catalog();
    let g = [0i64, 0, 0, 1, 1];
    let v = [10i64, 11, 10, 0, 0];
    let g_nulls = [1u8; 5];
    let v_nulls = [1u8, 1, 1, 0, 0];
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&g),
            nulls: &g_nulls,
        },
        WcolColumn::I64 {
            column: 3,
            values: IntValues::I64(&v),
            nulls: &v_nulls,
        },
    ];
    let batch = WcolBatch {
        row_count: 5,
        dict_scope: 0,
        columns: &columns,
    };
    let selection = SelectionMask::all(5);
    let ordinary = combine(vec![0], vec![agg(AggKind::CountStar, None, 0)], 4 << 20);
    let distinct = combine(
        vec![0],
        vec![agg(AggKind::CountDistinct, Some(3), 0)],
        4 << 20,
    );
    let mixed = vec![
        agg(AggKind::CountStar, None, 0),
        agg(AggKind::CountDistinct, Some(3), 0),
    ];
    let union = crate::tasks::reduce::schema(&[0], &crate::tasks::reduce::folded(&mixed), &catalog)
        .unwrap();
    let mut ord = CombineOutput::open(&ordinary, &catalog, SLOT, 5).unwrap();
    let mut dist = CombineOutput::open(&distinct, &catalog, SLOT, 5).unwrap();
    let (ord_frames, _) = run_tiny(&mut ord, &batch, &selection, 1);
    let (dist_frames, _) = run_tiny(&mut dist, &batch, &selection, 1);
    let ord_schema = config(&ordinary, &catalog, SLOT).unwrap().schema;
    let dist_schema = config(&distinct, &catalog, SLOT).unwrap().schema;
    // Each family's reducer pads its output to the union, and ends its stream.
    let to_union = |schema: Schema, mut frames: Vec<u8>| {
        end_stream(&mut frames);
        let emit = Some(union.clone());
        reduce(schema, emit, &[&frames], 4 << 20, 0, None, None).unwrap()
    };
    let ord_union = to_union(ord_schema, ord_frames).bytes;
    let dist_union = to_union(dist_schema, dist_frames).bytes;
    let merged = reduce(
        union.clone(),
        None,
        &[&ord_union, &dist_union],
        4 << 20,
        0,
        None,
        None,
    )
    .unwrap();
    let groups = group_rows(&union, &merged.bytes).unwrap();
    let mut by_group: BTreeMap<i64, (u64, u64)> = BTreeMap::new();
    for (key, row) in groups {
        let parts: Vec<_> = read_key(&union, &key).collect();
        let Part::Int(group) = parts[0] else {
            panic!("{parts:?}");
        };
        by_group.insert(group, (row[0], row[1]));
    }
    assert_eq!(by_group.get(&0), Some(&(3, 2)), "{by_group:?}");
    assert_eq!(
        by_group.get(&1),
        Some(&(2, 0)),
        "all-NULL distinct values: COUNT(*) from the ordinary stream, COUNT(DISTINCT) identity {by_group:?}"
    );
}

/// Group-key routing sends every pair of a heavy group to one reducer. Pair routing hashes
/// the whole (group, value) key, so the distinct work spreads — only valid once a later
/// reducer has globally deduplicated pairs, before counts add.
#[test]
fn pair_routing_spreads_a_skewed_distinct_column_that_group_routing_concentrates() {
    let catalog = catalog();
    let job = Combine {
        route: Route::Group,
        ..combine(
            vec![0],
            vec![agg(AggKind::CountDistinct, Some(3), 0)],
            4 << 20,
        )
    };
    let mut cfg = config(&job, &catalog, SLOT).unwrap();
    assert_eq!(
        cfg.route,
        Route::Group,
        "the combiner routes as its program says"
    );
    cfg.partitions = 8;
    let schema = cfg.schema.clone();
    cfg.route = Route::Group;
    let by_group = Combiner::new(cfg.clone()).unwrap();
    cfg.route = Route::Key;
    let by_pair = Combiner::new(cfg).unwrap();

    let heavy = 4_000i64;
    let light_groups = 7i64;
    let light_values = 8i64;
    let mut key = vec![0u8; schema.max_key_bytes()];
    let mut loads = |combiner: &Combiner| {
        let mut load = vec![0u64; 8];
        for v in 0..heavy {
            let n = put_key(&schema, &[Part::Int(0), Part::Int(v)], &mut key).unwrap();
            load[combiner.partition(&key[..n]) as usize] += 1;
        }
        for g in 1..=light_groups {
            for v in 0..light_values {
                let n = put_key(&schema, &[Part::Int(g), Part::Int(v)], &mut key).unwrap();
                load[combiner.partition(&key[..n]) as usize] += 1;
            }
        }
        load
    };
    let group_load = loads(&by_group);
    let pair_load = loads(&by_pair);
    let group_max = *group_load.iter().max().unwrap();
    let pair_max = *pair_load.iter().max().unwrap();
    assert!(
        group_max >= heavy as u64,
        "group routing keeps the heavy group's pairs together: {group_load:?}"
    );
    assert!(
        pair_max * 2 < group_max,
        "pair routing spreads that work: group {group_load:?} pair {pair_load:?}"
    );
    assert!(
        pair_load.iter().filter(|&&n| n > 0).count() >= 4,
        "pair routing uses several reducers: {pair_load:?}"
    );
}
