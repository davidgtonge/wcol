use super::agg_inputs::input;
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use wcol_aggregate::agg::{FloatEntries, FloatRows, Input, IntEntries, IntRows};
use wcol_data::{FloatValues, IntValues, SelectionMask};

use crate::program::aggregates::text_hash;
use crate::program::types::{AggExpr, AggKind};
use wcol_aggregate::canonical_key_hash;
use wcol_aggregate::combine::{CombineMode, Route};
use wcol_aggregate::frame::Origin;
use wcol_aggregate::pack::{Packing, CANONICAL, MAX_FIXED};
use wcol_aggregate::schema::{put_key, read_key, Part};
use wcol_aggregate::stream::MAX_FRAME;
use wcol_data::catalog::PhysicalType;
use wcol_data::error::ErrorClass;
use wcol_data::{DictEntries, DictRef};

use crate::tasks::reduce::frames::decode;
use crate::tasks::scan::split_combine::{end_stream, group_rows, reduce};
use crate::testutil::{self, groups_of, KeyPart};

const INT32: PhysicalType = PhysicalType::Int32;
const INT64: PhysicalType = PhysicalType::Int64;
const DOUBLE: PhysicalType = PhysicalType::Double;
const BYTE_ARRAY: PhysicalType = PhysicalType::ByteArray;
const SLOT: usize = 32 << 10;

fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, physical| CatalogColumn {
        name: name.into(),
        physical,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    vec![
        column("g", INT64),
        column("f", DOUBLE),
        column("s", BYTE_ARRAY),
        column("g2", INT64),
        column("g3", INT64),
        CatalogColumn {
            max_def: 0,
            ..column("n", INT32)
        },
        CatalogColumn {
            null_free: true,
            ..column("m", INT32)
        },
    ]
}

fn agg(kind: AggKind, column: u32, offset: i8) -> AggExpr {
    AggExpr::Of {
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
        smallest: None,
    }
}

/// Keys with a text part are written a column at a time as their canonical keys, and hash as
/// those do: text plain, lent or a dictionary's, empty, long and NULL, next to an integer part,
/// with rows dropped and runs taken; and a pair's text group or text value. Rows are dropped
/// from every word, or from one word in three, which leaves most words whole.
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
    let (t, t_present, g, g_present) = (pick(4), pick(5), pick(3), pick(5));
    let present = |nulls: &[u64]| nulls.iter().map(|&n| u8::from(n != 0)).collect::<Vec<u8>>();
    let (t_present, g_present) = (present(&t_present), present(&g_present));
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
    let dictionary = DictEntries::Bytes {
        ends: Arc::new(ends.clone()),
        bytes: Arc::new(entries.clone()),
    };
    let shapes = [
        WcolColumn::Utf8 {
            column: 2,
            offsets: &plain_offsets,
            lengths: None,
            bytes: &plain,
            present: &t_present,
        },
        WcolColumn::Utf8 {
            column: 2,
            offsets: &starts,
            lengths: Some(&lengths),
            bytes: &entries,
            present: &t_present,
        },
        WcolColumn::DictId {
            column: 2,
            ids: &t_ids,
            present: &t_present,
            dictionary: DictRef::Shared(&dictionary),
        },
    ];
    let int = WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&g),
        present: &g_present,
    };
    let part = |r: usize, column: u32| match column {
        0 if g_present[r] != 0 => Part::Int(g[r]),
        2 if t_present[r] != 0 => Part::Bytes(row_text(r)),
        _ => Part::Null,
    };
    let count = || vec![AggExpr::CountStar];
    let distinct = |column| vec![agg(AggKind::CountDistinct, column, 0)];
    let drops = [|r: usize| r % 3 == 2, |r: usize| r / 32 == 1 && r % 3 == 2];
    let shapes = shapes
        .iter()
        .flat_map(|text| drops.map(|dropped| (text, dropped)));
    for (text, dropped) in shapes {
        let kept: Vec<u32> = (0..rows.div_ceil(32))
            .map(|w| {
                (0..32)
                    .filter(|b| !dropped(w * 32 + b))
                    .fold(0, |m, b| m | 1 << b)
            })
            .collect();
        for (group_by, aggregates) in [
            (vec![2], count()),
            (vec![0, 2], count()),
            (vec![2], distinct(0)),
            (vec![0], distinct(2)),
        ] {
            let (schema, inputs, mut keyed) =
                keying_with(group_by.clone(), aggregates.clone(), rows);
            assert_eq!(schema.packing(), &CANONICAL, "{group_by:?}");
            keyed.keep_words(Some(&kept), rows);
            let batch = [int, *text];
            let end = key(&mut keyed, &schema, &inputs, &batch, 0..rows);
            assert_eq!(end, Ok(rows));
            let keys = row_keys(&keyed, rows);
            let mut canonical = vec![0; schema.max_key_bytes()];
            for r in (0..rows).filter(|&r| !dropped(r)) {
                let parts: Vec<Part> = inputs.keys.iter().map(|&c| part(r, c)).collect();
                let len = put_key(&schema, &parts, &mut canonical).unwrap();
                let k = keys[r] as usize;
                let span = keyed.key_offsets[k] as usize..keyed.key_offsets[k + 1] as usize;
                assert_eq!(&keyed.keys[span], &canonical[..len], "row {r}: {parts:?}");
                let hash = canonical_key_hash(&schema, &canonical[..len]);
                assert_eq!(keyed.hashes[k], hash, "row {r}: {parts:?}");
            }
        }
    }
}

/// A text value the plan keys by its hash, `COUNT(DISTINCT s)` with no GROUP BY, is written as
/// the hash's word; a NULL as NULL.
#[test]
fn text_keyed_by_its_hash_is_written_as_the_hash() {
    let (schema, inputs, mut keyed) =
        keying_with(vec![], vec![agg(AggKind::CountDistinct, 2, 0)], 3);
    assert_eq!(inputs.text, build::TextKeys::Hashed);
    let column = [WcolColumn::Utf8 {
        column: 2,
        offsets: &[0, 2, 2, 4],
        lengths: None,
        bytes: b"abcd",
        present: &[1, 0, 1],
    }];
    keyed.keep_words(None, 3);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..3), Ok(3));
    let parts: Vec<_> = row_keys(&keyed, 3)
        .into_iter()
        .map(|k| key_at(&keyed, &schema, k))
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
    let job_of = |table_bytes| combine(vec![0], vec![AggExpr::CountStar], table_bytes);
    let small = config(&job_of(0), &catalog, SLOT).err();
    let Some(Unsupported::Budget(least)) = small else {
        panic!("{small:?}");
    };
    let job = job_of(least as u64 + 4096);
    let schema = config(&job, &catalog, SLOT).unwrap().schema;
    let mut output = CombineOutput::open(&job, &catalog, SLOT, n).unwrap();
    assert!(!output.combiner.forwarding());
    let ints: Vec<i64> = (0..n as i64).collect();
    let present = vec![1u8; n];
    let columns = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&ints),
        present: &present,
    }];
    let batch = WcolBatch::new(n, 0, &columns).unwrap();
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

/// Forwarded rows join their port's frame, left open in its slot, batch after batch; closing
/// it, as a scan that waits does, sends what it holds, each row once.
#[test]
fn forwarded_rows_wait_in_open_frames_until_closed() {
    let n = 80;
    let catalog = catalog();
    let job = combine(vec![0], vec![AggExpr::CountStar], 4 << 20);
    let schema = config(&job, &catalog, SLOT).unwrap().schema;
    let mut output = CombineOutput::open(&job, &catalog, SLOT, n).unwrap();
    output.combiner = Combiner::new(CombinerConfig {
        mode: CombineMode::PartitionForward,
        ..config(&job, &catalog, SLOT).unwrap()
    })
    .unwrap();
    let ints: Vec<i64> = (0..n as i64).collect();
    let present = vec![1u8; n];
    let columns = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&ints),
        present: &present,
    }];
    let batch = WcolBatch::new(n, 0, &columns).unwrap();
    let mut slots = vec![vec![0; SLOT]; 2];
    for _ in 0..3 {
        output.take_words(&batch, None, n as u64).unwrap();
        while let Some(port) = output.pending_port() {
            let slot = &mut slots[port as usize];
            assert_eq!(output.write(port, slot, Some(&batch)), Ok(Written::Held));
        }
    }
    output.close();
    let mut rows = 0;
    let mut closed = Vec::new();
    while let Some(port) = output.pending_port() {
        let slot = &mut slots[port as usize];
        let Ok(Written::Bytes(len)) = output.write(port, slot, None) else {
            panic!("a closing frame goes whole");
        };
        rows += groups_of(&schema, &slot[HEADER_BYTES..len]).len();
        closed.push(port);
    }
    assert_eq!((closed, rows), (vec![0, 1], 3 * n));
}

#[test]
fn a_frame_is_at_most_a_slot_and_a_slot_too_small_is_refused() {
    let count = combine(vec![0], vec![AggExpr::CountStar], 4 << 20);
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
    present: Vec<u8>,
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
            present: (0..n).map(|r| u8::from(r % 5 != 4)).collect(),
        }
    }

    fn columns(&self) -> [WcolColumn<'_>; 3] {
        [
            WcolColumn::I64 {
                column: 0,
                values: IntValues::I64(&self.ints),
                present: &self.present,
            },
            WcolColumn::F64 {
                column: 1,
                values: FloatValues::F64(&self.floats),
                present: &self.present,
            },
            WcolColumn::Utf8 {
                lengths: None,
                column: 2,
                offsets: &self.offsets,
                bytes: &self.bytes,
                present: &self.present,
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
        input(agg, column, 1..3)
            .map(|input| format!("{input:?}"))
            .map_err(|error| error.to_string())
    }
    fn show(input: Input<'_>) -> Result<String, String> {
        Ok(format!("{input:?}"))
    }
    let present = [1, 0, 1];
    let ints = WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&[1, 2, 3]),
        present: &present,
    };
    let floats = WcolColumn::F64 {
        column: 1,
        values: FloatValues::F64(&[0.5, 1.5, 2.5]),
        present: &present,
    };
    let text = WcolColumn::Utf8 {
        lengths: None,
        column: 2,
        offsets: &[0, 1, 1, 2],
        bytes: b"ab",
        present: &present,
    };
    // INT32 and DOUBLE pages, which reach the aggregates at their width.
    let int_bytes: Vec<u8> = [7i32, 9].iter().flat_map(|v| v.to_le_bytes()).collect();
    let float_bytes: Vec<u8> = [0.25f64, 0.75]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    let int_entries = DictEntries::Int32(Arc::new(int_bytes.clone()));
    let float_entries = DictEntries::Double(Arc::new(float_bytes.clone()));
    let text_entries = DictEntries::byte_arrays(&[b"x", b"y"]);
    let by_id = |dictionary| WcolColumn::DictId {
        column: 0,
        ids: &[1, 0, 1],
        present: &present,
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
    keying_with(group_by, vec![AggExpr::CountStar], batch_rows)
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
    let inputs = Inputs::of(&job, &catalog, &config.schema).unwrap();
    let keyed = Keyed::new(&config, batch_rows);
    (config.schema, inputs, keyed)
}

/// Key `rows` of `batch`, their runs marked, as a new segment: the row after its last.
fn key(
    keyed: &mut Keyed,
    schema: &Schema,
    inputs: &Inputs,
    batch: &[WcolColumn<'_>],
    rows: Range<usize>,
) -> WcolResult<usize> {
    let mut places = Places::default();
    let batch = WcolBatch::new(batch[0].present().len(), 0, batch).unwrap();
    place(&mut places, inputs, &batch).unwrap();
    let columns = Columns {
        batch: batch.columns,
        places: &places,
    };
    keyed.mark_runs(columns, inputs.keys.len(), rows.clone());
    keyed.key(schema, inputs, columns, rows)
}

/// Each of the batch's first `rows`' key in the segment, its run's: [`NO_KEY`] of a dropped row,
/// or one before the segment.
fn row_keys(keyed: &Keyed, rows: usize) -> Vec<u32> {
    let mut keys = vec![NO_KEY; rows];
    let heads = keyed.heads[..keyed.runs].iter().map(|&head| head as usize);
    for (run, head) in heads.take_while(|&head| head < rows).enumerate() {
        let key = keyed.few.map_or(run as u32, |_| keyed.refs[run]);
        keys[head..].fill(key);
    }
    for (row, key) in keys.iter_mut().enumerate() {
        if keyed.kept[row / 32] >> (row % 32) & 1 == 0 {
            *key = NO_KEY;
        }
    }
    keys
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

/// Each kept row points at its key, and kept rows one after another with equal values, NULLs
/// too, at one key.
#[test]
fn kept_rows_point_at_their_keys_and_a_run_at_one() {
    let (schema, inputs, mut keyed) = keying(vec![0], 40);
    let mut rows = Rows::new(40);
    rows.ints = (0..40).map(|r| r / 2).collect();
    let columns = rows.columns();
    let selection = every_third_dropped(40);
    keyed.keep_words(selection.words(), 40);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..40), Ok(40));
    let keys = row_keys(&keyed, 40);
    let mut runs = 0;
    let mut last: Option<(Option<i64>, u32)> = None;
    for r in (0..40).filter(|&r| selection.is_selected(r)) {
        let value = (r % 5 != 4).then_some(r as i64 / 2);
        let part = value.map_or(Part::Null, Part::Int);
        assert_eq!(key_at(&keyed, &schema, keys[r]), [part], "row {r}");
        match last {
            Some((before, k)) if before == value => assert_eq!(keys[r], k, "row {r}"),
            _ => runs += 1,
        }
        last = Some((value, keys[r]));
    }
    assert_eq!(keyed.n_keys, runs);
}

/// A combine without a GROUP BY keys no row: of each batch row it holds only its selection
/// bit.
#[test]
fn a_combine_without_keys_holds_a_bit_a_row() {
    let job = combine(vec![], vec![AggExpr::CountStar], 4 << 20);
    let config = config(&job, &catalog(), SLOT).unwrap();
    let rows = 1 << 16;
    let per_rows = Keyed::bytes(&config, rows) - Keyed::bytes(&config, 0);
    assert_eq!(per_rows, rows / 8);
}

/// Floats key by value: -0.0 is 0.0, and a NaN, equal to nothing, starts a key of its own.
#[test]
fn a_float_keys_by_its_canonical_value() {
    let (schema, inputs, mut keyed) = keying(vec![1], 6);
    let column = [WcolColumn::F64 {
        column: 1,
        values: FloatValues::F64(&[0.0, -0.0, f64::NAN, f64::NAN, 1.0, 1.0]),
        present: &[1; 6],
    }];
    keyed.keep_words(None, 6);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..6), Ok(6));
    // -0.0 runs on from 0.0, and a NaN from a NaN.
    assert_eq!(row_keys(&keyed, 6), [0, 0, 1, 1, 2, 2]);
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
    let ints = DictEntries::int64(&[10, -20, i64::MAX, i64::MIN]);
    let floats = DictEntries::double(&[0.0, -0.0, 1.5, f64::NAN, -2.0]);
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
    let (g, g_present, f, f_present, g2, g2_present) =
        (pick(5), pick(5), pick(5), pick(5), pick(4), pick(5));
    let g: Vec<i32> = g.iter().map(|&v| v as i32 * -7_000).collect();
    let present = |nulls: &[u64]| nulls.iter().map(|&n| u8::from(n != 0)).collect::<Vec<u8>>();
    let (g_present, f_present, g2_present) = (
        present(&g_present),
        present(&f_present),
        present(&g2_present),
    );
    let ids = |v: &[u64]| v.iter().map(|&i| i as u32).collect::<Vec<u32>>();
    let (f_ids, g2_ids) = (ids(&f), ids(&g2));
    let plain = WcolColumn::I64 {
        column: 0,
        values: IntValues::I32(&g),
        present: &g_present,
    };
    let float_dict = WcolColumn::DictId {
        column: 1,
        ids: &f_ids,
        present: &f_present,
        dictionary: DictRef::Shared(&floats),
    };
    let int_dict = WcolColumn::DictId {
        column: 3,
        ids: &g2_ids,
        present: &g2_present,
        dictionary: DictRef::Shared(&ints),
    };
    let parts_of = |r: usize, columns: &[u32]| -> Vec<Part<'static>> {
        columns
            .iter()
            .map(|&c| match c {
                0 if g_present[r] != 0 => Part::Int(i64::from(g[r])),
                1 if f_present[r] != 0 => {
                    Part::Float([0.0, -0.0, 1.5, f64::NAN, -2.0][f[r] as usize])
                }
                3 if g2_present[r] != 0 => Part::Int([10, -20, i64::MAX, i64::MIN][g2[r] as usize]),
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
        let (schema, inputs, mut keyed) = keying(group_by.clone(), rows);
        let Packing::Fixed(fixed) = schema.packing() else {
            panic!("numeric keys pack");
        };
        keyed.keep_words(Some(&kept), rows);
        let end = key(&mut keyed, &schema, &inputs, &batch, 0..rows);
        assert_eq!(end, Ok(rows));
        let keys = row_keys(&keyed, rows);
        let mut canonical = vec![0; schema.max_key_bytes()];
        let mut packed = [0; MAX_FIXED];
        for r in (0..rows).filter(|r| r % 3 != 2) {
            let parts = parts_of(r, &group_by);
            let len = put_key(&schema, &parts, &mut canonical).unwrap();
            fixed.pack(&canonical[..len], &mut packed).unwrap();
            let k = keys[r] as usize;
            let stored =
                &keyed.keys[keyed.key_offsets[k] as usize..keyed.key_offsets[k + 1] as usize];
            assert_eq!(stored, &packed[..fixed.key_len()], "row {r}: {parts:?}");
            let hash = canonical_key_hash(&schema, &canonical[..len]);
            assert_eq!(keyed.hashes[k], hash, "row {r}: {parts:?}");
        }
    }
}

/// Few dictionary entries key once a segment, whichever runs have them, found by their ids, a
/// NULL part matching any NULL; a new segment keys its rows afresh.
#[test]
fn a_dictionarys_few_entries_key_once_a_segment() {
    let (schema, inputs, mut keyed) = keying(vec![0], 8);
    let entries = DictEntries::int64(&[10, 20, 30]);
    let column = [WcolColumn::DictId {
        column: 0,
        ids: &[0, 0, 1, 1, 2, 0, 2, 2],
        present: &[1, 1, 1, 0, 0, 1, 1, 1],
        dictionary: DictRef::Shared(&entries),
    }];
    keyed.keep_words(None, 8);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..8), Ok(8));
    // 10, 10, 20, NULL, NULL, 10, 30, 30.
    assert_eq!(row_keys(&keyed, 8), [0, 0, 1, 2, 2, 0, 3, 3]);
    let keys: Vec<_> = (0..4).map(|k| key_at(&keyed, &schema, k)).collect();
    let int = |v| vec![Part::Int(v)];
    assert_eq!(keys, [int(10), int(20), vec![Part::Null], int(30)]);
    assert_eq!((keyed.n_keys, keyed.runs), (4, 5));
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 5..8), Ok(8));
    assert_eq!(row_keys(&keyed, 8)[5..], [0, 1, 1]);
    assert_eq!(keyed.n_keys, 2);
}

/// Rows to forward have a key each, though their batch's keys are few and it was first keyed to
/// group them: a combiner may turn to forwarding mid-batch.
#[test]
fn forwarded_rows_of_few_keys_have_a_key_each() {
    let (schema, inputs, mut keyed) = keying(vec![0], 8);
    let entries = DictEntries::int64(&[10, 20]);
    let column = [WcolColumn::DictId {
        column: 0,
        ids: &[0, 1, 0, 0, 1, 1, 0, 1],
        present: &[1; 8],
        dictionary: DictRef::Shared(&entries),
    }];
    let mut places = Places::default();
    let batch = WcolBatch::new(8, 0, &column).unwrap();
    place(&mut places, &inputs, &batch).unwrap();
    let columns = Columns {
        batch: batch.columns,
        places: &places,
    };
    // Row 3 dropped.
    keyed.keep_words(Some(&[0b1111_0111]), 8);
    keyed.mark_runs(columns, 1, 0..8);
    assert_eq!(keyed.key(&schema, &inputs, columns, 0..8), Ok(8));
    assert_eq!(keyed.n_keys, 2);
    keyed.start_each(2..8);
    assert_eq!(keyed.key(&schema, &inputs, columns, 2..8), Ok(8));
    keyed.point_at_keys();
    let rows = [2, 4, 5, 6, 7];
    assert_eq!(keyed.forwarded_rows(), rows);
    assert_eq!(rows.map(|r| keyed.refs[r as usize]), [0, 1, 2, 3, 4]);
    let keys: Vec<_> = (0..5).map(|k| key_at(&keyed, &schema, k)).collect();
    assert_eq!(keys, [10, 20, 20, 10, 20].map(|v| [Part::Int(v)]));
}

/// Keys are few when every part has a dictionary and the entries, and a NULL a part, make no
/// more numbers than there is room for: each of them then has a number of its own.
#[test]
fn few_keys_have_a_number_each() {
    let entries = DictEntries::int64(&[10, 20, 30]);
    // Each pair of an entry or a NULL, whose id says nothing.
    let pairs = (0..16).map(|r| (r / 4, r % 4));
    let ids: [Vec<u32>; 2] = [
        pairs.clone().map(|p| p.0).collect(),
        pairs.clone().map(|p| p.1).collect(),
    ];
    let present = ids
        .clone()
        .map(|ids| ids.iter().map(|&id| u8::from(id < 3)).collect::<Vec<u8>>());
    let part = |p: usize| WcolColumn::DictId {
        column: [0, 3][p],
        ids: &ids[p],
        present: &present[p],
        dictionary: DictRef::Shared(&entries),
    };
    let plain = WcolColumn::I64 {
        column: 3,
        values: IntValues::I64(&[7; 16]),
        present: &[1; 16],
    };
    let (_, inputs, _) = keying(vec![0, 3], 16);
    let with = |batch: [WcolColumn<'_>; 2], check: &dyn Fn(Columns<'_, '_>)| {
        let mut places = Places::default();
        let batch = WcolBatch::new(16, 0, &batch).unwrap();
        place(&mut places, &inputs, &batch).unwrap();
        check(Columns {
            batch: batch.columns,
            places: &places,
        });
    };
    with([part(0), part(1)], &|columns| {
        assert_eq!(few::numbers(columns, 2, 16), Some(16));
        assert_eq!(few::numbers(columns, 2, 15), None);
        let numbers: BTreeSet<usize> = (0..16).map(|r| few::number(columns, 2, r)).collect();
        assert_eq!(numbers, (0..16).collect());
    });
    with([part(0), plain], &|columns| {
        assert_eq!(few::numbers(columns, 2, 4096), None);
    });
}

/// Distinct dictionary entries of equal values key alike, so their rows share a group: of
/// three dictionary columns, the second's entries 0 and 2 are both 10. The same whether the keys are
/// few, or more than the batch has rows.
#[test]
fn equal_dictionary_values_share_a_group() {
    let catalog = catalog();
    let job = combine(vec![0, 3, 4], vec![AggExpr::CountStar], 4 << 20);
    let config = config(&job, &catalog, SLOT).unwrap();
    let inputs = Inputs::of(&job, &catalog, &config.schema).unwrap();
    let schema = config.schema.clone();
    let os = DictEntries::int64(&[1, 2]);
    let ua = DictEntries::int64(&[10, 20, 10]);
    let refresh = DictEntries::int64(&[0, 1]);
    let present = [1u8; 8];
    let columns = [
        WcolColumn::DictId {
            column: 0,
            ids: &[0, 1, 0, 0, 1, 0, 0, 1],
            present: &present,
            dictionary: DictRef::Shared(&os),
        },
        WcolColumn::DictId {
            column: 3,
            ids: &[0, 1, 0, 2, 1, 0, 2, 1],
            present: &present,
            dictionary: DictRef::Shared(&ua),
        },
        WcolColumn::DictId {
            column: 4,
            ids: &[0, 1, 0, 0, 1, 0, 0, 1],
            present: &present,
            dictionary: DictRef::Shared(&refresh),
        },
    ];
    for (batch_rows, n) in [(8, 8), (64, 3)] {
        let mut keyed = Keyed::new(&config, batch_rows);
        let mut combiner = Combiner::new(config.clone()).unwrap();
        keyed.keep_words(None, 8);
        assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..8), Ok(8));
        // (1,10,0), (2,20,1), (1,10,0), (1,10,0) by entry 2, (2,20,1), (1,10,0), (1,10,0) by
        // entry 2, (2,20,1): every row's ids differ from the row's before, and entry 2's from 0's.
        assert_eq!((keyed.n_keys, keyed.runs), (n, 8));
        let Taking::Local(mut local) = combiner.taking() else {
            panic!("a combiner that forwards from open");
        };
        let (offsets, hashes, mut ids) = (&keyed.key_offsets[..=n], &keyed.hashes[..n], [0; 8]);
        let given = local.group_ids(offsets, &keyed.keys, hashes, &mut ids[..n]);
        assert_eq!(given.map(|groups| groups.count()), Ok(n));
        let keys = row_keys(&keyed, 8).into_iter();
        let groups: Vec<u32> = keys.map(|k| ids[k as usize]).collect();
        let (a, b) = (groups[0], groups[1]);
        assert_ne!(a, b);
        assert_eq!(groups, [a, b, a, a, b, a, a, b]);
    }
}

/// With no key, nothing is keyed but the one empty key, when a row is kept: the batch is one
/// run, from its first kept row, which may be within a word.
#[test]
fn a_keyless_batch_is_one_run_from_its_first_kept_row() {
    let (schema, inputs, mut keyed) = keying(vec![], 40);
    let rows = Rows::new(40);
    let columns = rows.columns();
    let selection = every_third_dropped(40);
    keyed.keep_words(selection.words(), 40);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 5..40), Ok(40));
    let first = (5..40).find(|&r| selection.is_selected(r)).unwrap();
    assert_eq!((keyed.n_keys, keyed.heads[0] as usize), (1, first));
    assert_eq!(key_at(&keyed, &schema, 0), Vec::<Part>::new());
    // No row kept: no key.
    keyed.keep_words(SelectionMask::with_rows(40).words(), 40);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..40), Ok(40));
    assert_eq!(keyed.n_keys, 0);
    let mut late = SelectionMask::with_rows(40);
    (3..40).for_each(|r| late.set_selected(r, true));
    keyed.keep_words(late.words(), 40);
    assert_eq!(key(&mut keyed, &schema, &inputs, &columns, 0..40), Ok(40));
    assert_eq!((keyed.n_keys, keyed.heads[0]), (1, 3));
}

/// A segment ends at the row whose key its bytes have no room for; the next takes it on, its
/// runs as the batch's marking found them, from the middle of a word with a row dropped.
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
        present: &[1; 32],
    }];
    let mut places = Places::default();
    let batch = WcolBatch::new(n, 0, &column).unwrap();
    place(&mut places, &inputs, &batch).unwrap();
    let columns = Columns {
        batch: batch.columns,
        places: &places,
    };
    // The last row dropped.
    keyed.keep_words(Some(&[u32::MAX >> 1]), n);
    let fit = keyed.keys.len() / (schema.key_fixed() + long);
    assert!(fit < n / 2, "{fit} keys fit");
    keyed.mark_runs(columns, 1, 0..n);
    assert_eq!(keyed.key(&schema, &inputs, columns, 0..n), Ok(2 * fit));
    assert_eq!(keyed.n_keys, fit);
    assert_eq!(keyed.key(&schema, &inputs, columns, 2 * fit..n), Ok(n));
    assert_eq!(keyed.n_keys, n / 2 - fit);
    let keys = row_keys(&keyed, n);
    for r in 2 * fit..n - 1 {
        let k = keys[r];
        assert_eq!(k as usize, r / 2 - fit, "row {r}");
        let word = &words[r * long..][..long];
        assert_eq!(key_at(&keyed, &schema, k), [Part::Bytes(word)], "row {r}");
    }
}

/// Few keys' segment ends at the first row of the key its bytes have no room for, rows of keys
/// that had room before it taken and after it left; the next keys again the ones it has.
#[test]
fn a_segment_of_few_keys_ends_when_its_key_bytes_are_full() {
    let (schema, inputs, mut keyed) = keying(vec![2], 64);
    let long = 8 << 10;
    let fit = keyed.keys.len() / (schema.key_fixed() + long);
    let texts: Vec<Vec<u8>> = (0..=fit).map(|e| vec![b'a' + e as u8; long]).collect();
    let entries = DictEntries::byte_arrays(&texts);
    // Each entry that fits, twice over, then the one that does not, then the first two.
    let fits = (0..2 * fit as u32).map(|r| r % fit as u32);
    let ids: Vec<u32> = fits.chain([fit as u32, 0, fit as u32, 1]).collect();
    let n = ids.len();
    let column = [WcolColumn::DictId {
        column: 2,
        ids: &ids,
        present: &vec![1; n],
        dictionary: DictRef::Shared(&entries),
    }];
    keyed.keep_words(None, n);
    assert_eq!(
        key(&mut keyed, &schema, &inputs, &column, 0..n),
        Ok(2 * fit)
    );
    assert_eq!(keyed.n_keys, fit);
    assert_eq!(row_keys(&keyed, 2 * fit), ids[..2 * fit]);
    assert_eq!(
        key(&mut keyed, &schema, &inputs, &column, 2 * fit..n),
        Ok(n)
    );
    assert_eq!(row_keys(&keyed, n)[2 * fit..], [0, 1, 0, 2]);
    let parts: Vec<_> = (0..3).map(|k| key_at(&keyed, &schema, k)).collect();
    assert_eq!(parts, [fit, 0, 1].map(|e| [Part::Bytes(&texts[e])]));
}

/// A key that breaks what the plan proved of its column, a value wider than the column's type
/// or a NULL in a column that has none, REQUIRED or with statistics that count none, fails the
/// scan rather than packing wrong; the rows before it key. Only the NULL may be the file's fault.
#[test]
fn a_key_past_its_proofs_is_an_error() {
    let wide: (&[i64], &[u8]) = (&[1, 1 << 40], &[1, 1]);
    let null: (&[i64], &[u8]) = (&[1, 2], &[1, 0]);
    let bug = (ErrorClass::Bug, "wider than its column's type");
    let file = (ErrorClass::BadInput, "statistics count none");
    let cases = [(wide, 5, bug), (null, 5, file), (null, 6, file)];
    for ((values, present), id, (class, said)) in cases {
        let (schema, inputs, mut keyed) = keying(vec![id], 2);
        let Packing::Fixed(fixed) = schema.packing() else {
            panic!("an integer key packs");
        };
        assert_eq!(fixed.key_len(), 4, "column {id}'s INT32 needs no mask");
        let column = [WcolColumn::I64 {
            column: id,
            values: IntValues::I64(values),
            present,
        }];
        keyed.keep_words(None, 2);
        let err = key(&mut keyed, &schema, &inputs, &column, 0..2).unwrap_err();
        assert_eq!(err.class(), class, "{err}");
        assert!(err.as_str().contains(said), "{err}");
        assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..1), Ok(1));
        assert_eq!(
            key_at(&keyed, &schema, row_keys(&keyed, 1)[0]),
            [Part::Int(1)]
        );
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
        present: &[1, 1],
    }];
    keyed.keep_words(None, 2);
    assert_eq!(key(&mut keyed, &schema, &inputs, &column, 0..1), Ok(1));
    let err = key(&mut keyed, &schema, &inputs, &column, 0..2).unwrap_err();
    assert_eq!(err.class(), ErrorClass::Refused, "{err}");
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
    // Each port's slot: a frame left open in one stays there until it closes.
    let mut slots = vec![vec![0; SLOT]; 2];
    let mut drain = |output: &mut CombineOutput, lent: Option<&WcolBatch<'_>>| {
        while let Some(port) = output.combiner.next_partition() {
            assert_eq!(output.pending_port(), Some(port));
            let slot = &mut slots[port as usize];
            let short = output.write(port, &mut slot[..SLOT - 1], lent);
            assert_eq!(short, Ok(Written::Bytes(0)));
            match output.write(port, slot, lent).unwrap() {
                Written::Bytes(n) => {
                    assert!((1..=SLOT).contains(&n));
                    frames.push((port, slot[HEADER_BYTES..n].to_vec()));
                }
                Written::Held => {}
            }
        }
    };
    let mut slot = vec![0; SLOT];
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
            assert!(output.end().is_err(), "rows of the batch are left");
            output.resume(batch).unwrap();
            takes += 1;
            drain(output, Some(batch));
        }
    }
    output.end().unwrap();
    let late = output.take_words(batch, selection.words(), selection.selected_count());
    assert!(late.is_err(), "the last batch has gone");
    drain(output, None);
    // Then each port's End frame, in port order.
    let mut ended = Vec::new();
    while let Some(port) = output.pending_port() {
        assert_eq!(
            output.write(port, &mut slot[..HEADER_BYTES - 1], None),
            Ok(Written::Bytes(0))
        );
        assert_eq!(
            output.write(port, &mut slot, None),
            Ok(Written::Bytes(HEADER_BYTES))
        );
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
            Agg::Count | Agg::Sketch | Agg::MinText | Agg::MaxText => (0, 0.0),
            Agg::SumInt => (stat.sum_i, 0.0),
            Agg::MinInt => (stat.min_i, 0.0),
            Agg::MaxInt => (stat.max_i, 0.0),
            Agg::SumFloat => (0, stat.sum_f),
            Agg::MinFloat => (0, stat.min_f),
            Agg::MaxFloat => (0, stat.max_f),
            Agg::Codeviation => unreachable!("no aggregate here is one"),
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
            Agg::Count | Agg::Sketch | Agg::MinText | Agg::MaxText => (0, 0.0),
            Agg::SumInt => (self.int + other.int, 0.0),
            Agg::MinInt => (self.int.min(other.int), 0.0),
            Agg::MaxInt => (self.int.max(other.int), 0.0),
            Agg::SumFloat => (0, self.float + other.float),
            Agg::MinFloat => (0, self.float.min(other.float)),
            Agg::MaxFloat => (0, self.float.max(other.float)),
            Agg::Codeviation => unreachable!("no aggregate here is one"),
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
    use AggKind::{ApproxDistinct, Avg, Count, Max, Min, Sum};
    let mut aggregates = vec![
        AggExpr::CountStar,
        agg(Count, 2, 0),
        agg(Sum, 0, 3),
        agg(Min, 0, -2),
        agg(Max, 0, 5),
        agg(Avg, 1, 0),
        agg(Sum, 1, 1),
        agg(Min, 1, 0),
        agg(Max, 1, 2),
    ];
    if sketched {
        aggregates.push(agg(ApproxDistinct, 0, 0));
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
    let g_entries = DictEntries::int64(&(0..300).collect::<Vec<i64>>());
    let f_entries = DictEntries::double(&(0..7).map(|e| e as f64 + 0.5).collect::<Vec<f64>>());
    let g_ids: Vec<u32> = (0..n as u32).map(|r| (r / 2) % 300).collect();
    let f_ids: Vec<u32> = (0..n as u32).map(|r| r % 7).collect();
    let [_, _, text] = rows.columns();
    let dictionary = [
        WcolColumn::DictId {
            column: 0,
            ids: &g_ids,
            present: &rows.present,
            dictionary: DictRef::Shared(&g_entries),
        },
        WcolColumn::DictId {
            column: 1,
            ids: &f_ids,
            present: &rows.present,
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
            let batch = WcolBatch::new(n, 0, columns).unwrap();
            for (table_bytes, fills) in [(4 << 20, false), (least as u64 + 4096, keyed)] {
                let at = format!(
                    "{group_by:?}, {shape}, sketched {sketched}, {table_bytes} bytes, all rows {}",
                    selection.words().is_none()
                );
                let mut output = CombineOutput::open(&job(table_bytes), &catalog, SLOT, n).unwrap();
                let (frames, takes) = run(&mut output, &batch, selection, 2);
                assert_eq!(takes > 2, fills, "{at}: {takes} takes");
                let (mut merged, mut passed) = (BTreeMap::<String, Vec<Stat>>::new(), 0);
                let mut partition_of = BTreeMap::new();
                for (port, payload) in &frames {
                    passed += decode(&schema, payload, Origin::Outside)
                        .unwrap()
                        .header
                        .passed_rows;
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
    let batch = WcolBatch::new(n, 0, &columns).unwrap();
    let selection = every_third_dropped(n);
    let aggregates = || vec![AggExpr::CountStar, agg(AggKind::ApproxDistinct, 1, 0)];
    let small = config(&combine(vec![0], aggregates(), 0), &catalog, SLOT).err();
    let Some(Unsupported::Budget(least)) = small else {
        panic!("{small:?}");
    };
    let job = combine(vec![0], aggregates(), least as u64 + 4096);
    let mut output = CombineOutput::open(&job, &catalog, SLOT, n).unwrap();
    let schema = output.combiner.schema().clone();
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
    let present: Vec<u8> = (0..n).map(|r| u8::from(r % 5 != 4)).collect();
    let columns = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&values),
        present: &present,
    }];
    let batch = WcolBatch::new(n, 0, &columns).unwrap();
    let selection = every_third_dropped(n);
    let mut aggregates = vec![
        AggExpr::CountStar,
        agg(AggKind::Count, 0, 0),
        agg(AggKind::Min, 0, 10),
        agg(AggKind::Max, 0, -3),
    ];
    aggregates.extend((0..90).map(|k| agg(AggKind::Sum, 0, k as i8)));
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
    let present = vec![0u8; n];
    let columns = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&values),
        present: &present,
    }];
    let batch = WcolBatch::new(n, 0, &columns).unwrap();
    let job = combine(
        vec![],
        vec![
            AggExpr::CountStar,
            agg(AggKind::Count, 0, 0),
            agg(AggKind::Sum, 0, 2),
            agg(AggKind::Min, 0, 10),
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
    present: &[u8],
    selection: &SelectionMask,
) -> Vec<Stat> {
    let catalog = catalog();
    let column = WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(values),
        present,
    };
    let columns = [column];
    let batch = WcolBatch::new(values.len(), 0, &columns).unwrap();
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
    let present = [1, 1, 1];
    let selection = SelectionMask::all(3);
    let aggregates = vec![
        agg(AggKind::Sum, 0, 1),
        agg(AggKind::Sum, 0, -1),
        agg(AggKind::Min, 0, 1),
        agg(AggKind::Max, 0, -1),
        agg(AggKind::Min, 0, -128),
        agg(AggKind::Max, 0, 127),
    ];
    let merged = take_keyless(aggregates, &values, &present, &selection);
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
        AggExpr::CountStar,
        agg(AggKind::Sum, 0, 5),
        agg(AggKind::Min, 0, -2),
    ];
    let empty = take_keyless(aggregates.clone(), &[], &[], &SelectionMask::all(0));
    assert_eq!(empty, vec![Stat::default(); 3]);
    let values = [1i64, 2, 3];
    let present = [1, 1, 1];
    let none = take_keyless(
        aggregates,
        &values,
        &present,
        &SelectionMask::with_rows(values.len()),
    );
    assert_eq!(none, vec![Stat::default(); 3]);
}

/// Two batches merged through the combiner equal one fold of their concatenation.
#[test]
fn two_keyless_partials_merge_to_the_full_fold() {
    let catalog = catalog();
    let aggregates = vec![
        AggExpr::CountStar,
        agg(AggKind::Sum, 0, -7),
        agg(AggKind::Min, 0, 4),
        agg(AggKind::Max, 0, -3),
    ];
    let job = keyless_job(aggregates.clone());
    let schema = config(&job, &catalog, SLOT).unwrap().schema;
    let left = [i64::MAX, 0];
    let right = [i64::MIN, 12];
    let present = [1, 1];
    let mut output = CombineOutput::open(&job, &catalog, SLOT, 2).unwrap();
    let left_cols = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&left),
        present: &present,
    }];
    output
        .take_words(&WcolBatch::new(2, 0, &left_cols).unwrap(), None, 2)
        .unwrap();
    let right_cols = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&right),
        present: &present,
    }];
    output
        .take_words(&WcolBatch::new(2, 0, &right_cols).unwrap(), None, 2)
        .unwrap();
    output.end().unwrap();
    let mut frames = Vec::new();
    let mut slot = vec![0; SLOT];
    while let Some(port) = output.combiner.next_partition() {
        let Written::Bytes(n) = output.write(port, &mut slot, None).unwrap() else {
            panic!("a table's frames go whole");
        };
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
    // Each port's slot: a frame left open in one stays there until it closes.
    let mut slots = vec![vec![0; SLOT]; output.ports() as usize];
    let mut drain = |output: &mut CombineOutput, lent: Option<&WcolBatch<'_>>| {
        while let Some(port) = output.pending_port() {
            let slot = &mut slots[port as usize];
            assert_eq!(
                output.write(port, &mut slot[..HEADER_BYTES - 1], lent),
                Ok(Written::Bytes(0))
            );
            match output.write(port, slot, lent).unwrap() {
                Written::Bytes(n) if n > HEADER_BYTES => frames.extend_from_slice(&slot[..n]),
                Written::Bytes(n) => assert_eq!(n, HEADER_BYTES, "an End frame"),
                Written::Held => {}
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
    output.end().unwrap();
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
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&g),
            present: &present,
        },
        WcolColumn::I64 {
            column: 3,
            values: IntValues::I64(&v),
            present: &present,
        },
    ];
    let batch = WcolBatch::new(n, 0, &columns).unwrap();
    let selection = SelectionMask::all(n);
    let job = |table_bytes| {
        combine(
            vec![0],
            vec![agg(AggKind::CountDistinct, 3, 0)],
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
    let g_present = [1u8; 5];
    let v_present = [1u8, 1, 1, 0, 0];
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&g),
            present: &g_present,
        },
        WcolColumn::I64 {
            column: 3,
            values: IntValues::I64(&v),
            present: &v_present,
        },
    ];
    let batch = WcolBatch::new(5, 0, &columns).unwrap();
    let selection = SelectionMask::all(5);
    let ordinary = combine(vec![0], vec![AggExpr::CountStar], 4 << 20);
    let distinct = combine(vec![0], vec![agg(AggKind::CountDistinct, 3, 0)], 4 << 20);
    let mixed = vec![AggExpr::CountStar, agg(AggKind::CountDistinct, 3, 0)];
    let union = crate::tasks::reduce::schema(&[0], &crate::tasks::reduce::folded(&mixed), &catalog)
        .unwrap();
    let mut ord = CombineOutput::open(&ordinary, &catalog, SLOT, 5).unwrap();
    let mut dist = CombineOutput::open(&distinct, &catalog, SLOT, 5).unwrap();
    let (ord_frames, _) = run_tiny(&mut ord, &batch, &selection, 1);
    let (dist_frames, _) = run_tiny(&mut dist, &batch, &selection, 1);
    let ord_schema = config(&ordinary, &catalog, SLOT).unwrap().schema;
    let dist_schema = config(&distinct, &catalog, SLOT).unwrap().schema;
    // Each family's reducer pads its output to the union, and ends its stream.
    let to_union = |schema: Schema, at: usize, mut frames: Vec<u8>| {
        end_stream(&mut frames);
        let emit = Some(wcol_aggregate::Emit {
            schema: union.clone(),
            at: vec![at],
        });
        reduce(schema, emit, &[&frames], 4 << 20, 0, None, None).unwrap()
    };
    let ord_union = to_union(ord_schema, 0, ord_frames).bytes;
    let dist_union = to_union(dist_schema, 1, dist_frames).bytes;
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
        ..combine(vec![0], vec![agg(AggKind::CountDistinct, 3, 0)], 4 << 20)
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
    let (mut key, mut stored) = (vec![0u8; schema.max_key_bytes()], [0; MAX_FIXED]);
    let mut partition = |combiner: &Combiner, parts: &[Part]| {
        let n = put_key(&schema, parts, &mut key).unwrap();
        let packing = schema.packing();
        packing.store(&CANONICAL, &key[..n], &mut stored);
        let len = packing.stored_len(&CANONICAL, &key[..n]);
        combiner.partition(&stored[..len]) as usize
    };
    let mut loads = |combiner: &Combiner| {
        let mut load = vec![0u64; 8];
        for v in 0..heavy {
            load[partition(combiner, &[Part::Int(0), Part::Int(v)])] += 1;
        }
        for g in 1..=light_groups {
            for v in 0..light_values {
                load[partition(combiner, &[Part::Int(g), Part::Int(v)])] += 1;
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

/// Only the smallest groups by key: a scan's `n`-th least first key part bounds the rows it
/// keeps from then on; a greater value, or a NULL, is dropped once `n` are known, and a value
/// equal to the bound is kept.
#[test]
fn least_keeps_the_rows_of_the_least_first_key_parts() {
    let mut least = super::Least::new(2);
    let values = [5i64, 3, 9, 3, 1, 7];
    let column = WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&values),
        present: &[1; 6],
    };
    // A selection of every row, as the scan gives it: bits past the batch's rows are set.
    let mut kept = [u32::MAX];
    assert!(least.keep(&column, &mut kept, 6));
    assert_eq!(least.bound(), Some(3));
    assert_eq!(kept[0] & 0b11_1111, 0b1_1010);

    let values = [4i64, 0, 2, 3];
    let column = WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&values),
        present: &[1, 0, 1, 1],
    };
    let mut kept = [0b1111];
    assert!(least.keep(&column, &mut kept, 4));
    assert_eq!(least.bound(), Some(2));
    assert_eq!(kept[0], 0b0100);
    // A batch none of whose kept rows is at most the bound keeps none.
    let mut kept = [0b1001];
    assert!(!least.keep(&column, &mut kept, 4));
    assert_eq!(kept[0], 0);
}
