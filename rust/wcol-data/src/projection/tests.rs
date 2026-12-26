use super::*;

use crate::{DictEntries, DictRef, Entries};

/// `body`'s batch, its dictionary columns' dictionaries of `entries` entries.
fn decode_with(body: &[u8], entries: usize) -> WcolResult<OwnedWcolBatch> {
    decode_projection(body, |column| {
        Ok(DictionaryValues {
            scope: 0,
            column,
            entries: DictEntries::int64(&vec![0; entries]),
        })
    })
}

/// `body`'s first column, decoded: dictionary columns get an entry for every id of these tests.
fn decode_first(body: &[u8], check: impl FnOnce(WcolColumn<'_>)) {
    let batch = decode_with(body, 65_537).unwrap();
    let mut columns = Vec::new();
    check(batch.view_with(&mut columns).columns[0]);
}

/// The body of every row of `columns`, as long as it was sized.
fn encode_projection_columns(columns: &[WcolColumn<'_>]) -> WcolResult<Vec<u8>> {
    let rows = columns.first().map_or(0, |column| column.nulls().len());
    let batch = WcolBatch {
        row_count: rows,
        dict_scope: 0,
        columns,
    };
    let mut out = vec![0; projection_body_byte_len(batch, 0..rows)?];
    assert_eq!(write_projection(batch, 0..rows, &mut out)?, out.len());
    Ok(out)
}

fn dict_ids<'a>(column: u32, ids: &'a [u32], nulls: &'a [u8]) -> WcolColumn<'a> {
    WcolColumn::DictId {
        column,
        ids,
        nulls,
        dictionary: DictRef::Lent {
            scope: 0,
            column,
            entries: Entries::Int64(&[]),
        },
    }
}

/// Rows from the middle of a batch are written as those rows alone, at the widths they
/// need, not the batch's; the search for a budget's rows finds the most that fit.
#[test]
fn a_row_range_is_written_as_its_rows_alone() {
    let ints = [1i64, 300, -2, 70_000, 5];
    let floats = [0.5f32, 1.0, 2.0, 3.0, 4.0];
    let ids = [3u32, 1, 2, 999, 0];
    let (offsets, bytes) = ([10u32, 12, 12, 15, 16, 20], *b"..ab.cde.f.ghij");
    let bytes = [&[0u8; 10][..], &bytes[..]].concat();
    let nulls = [1u8, 0, 1, 1, 1];
    let columns = |rows: std::ops::Range<usize>| {
        let nulls = &nulls[rows.clone()];
        [
            WcolColumn::I64 {
                column: 0,
                values: IntValues::I64(&ints[rows.clone()]),
                nulls,
            },
            WcolColumn::F64 {
                column: 1,
                values: FloatValues::F32(&floats[rows.clone()]),
                nulls,
            },
            dict_ids(2, &ids[rows.clone()], nulls),
            WcolColumn::Utf8 {
                column: 3,
                offsets: &offsets[rows.start..rows.end + 1],
                lengths: None,
                bytes: &bytes,
                nulls,
            },
        ]
    };
    let whole = columns(0..5);
    let batch = WcolBatch {
        row_count: 5,
        dict_scope: 0,
        columns: &whole,
    };
    for rows in [0..0, 0..3, 1..3, 2..5, 4..5] {
        let alone = encode_projection_columns(&columns(rows.clone())).unwrap();
        let len = projection_body_byte_len(batch, rows.clone()).unwrap();
        let mut out = vec![0; len];
        assert_eq!(
            write_projection(batch, rows.clone(), &mut out).unwrap(),
            len
        );
        assert_eq!(out, alone, "{rows:?}");
        // No budget holds less than a row.
        let budgets = if rows.is_empty() {
            vec![]
        } else {
            vec![len, len + 1]
        };
        for budget in budgets {
            let (most, body) =
                max_rows_for_body_budget(batch, rows.start, budget, &mut FrameSizes::default())
                    .unwrap();
            let fits = |n| projection_body_byte_len(batch, rows.start..rows.start + n);
            assert!(body <= budget && fits(most).unwrap() == body, "{rows:?}");
            if rows.start + most < 5 {
                assert!(
                    fits(most + 1).unwrap() > budget,
                    "{rows:?}: {most} not the most"
                );
            }
        }
    }
    assert!(write_projection(batch, 1..3, &mut [0; 8]).is_err());
    assert!(projection_body_byte_len(batch, 4..6).is_err());
}

/// The binary search the stepped sizing replaced: the most rows whose body, sized whole
/// for each probe, fits.
fn searched(view: WcolBatch<'_>, row_start: usize, budget: usize) -> WcolResult<(usize, usize)> {
    let available = view.row_count.saturating_sub(row_start);
    if available == 0 {
        return Ok((0, 0));
    }
    if budget <= header_len(view.columns.len()) {
        return Err(WcolError::from("projection body budget too small"));
    }
    let len = |rows: usize| projection_body_byte_len(view, row_start..row_start + rows);
    let (mut lo, mut hi) = (1, available);
    while lo < hi {
        let mid = (lo + hi).div_ceil(2);
        if len(mid)? <= budget {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    let body = len(lo)?;
    if body > budget {
        return Err(WcolError::from("single projection row exceeds body budget"));
    }
    Ok((lo, body))
}

/// xorshift64*: random rows without a dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// Mostly narrow values, some wider, a few of any width: a range's width changes at
    /// random rows.
    fn int(&mut self) -> i64 {
        let bits = [7, 7, 7, 7, 7, 7, 15, 15, 31, 63][self.below(10) as usize];
        // Below 2^bits, so it and its negation fit `bits + 1` bits.
        let magnitude = (self.next() >> (64 - bits)) as i64;
        if self.below(2) == 0 {
            magnitude
        } else {
            -magnitude - 1
        }
    }
}

/// The values of one random column of `rows` rows: what its view borrows.
enum Values {
    I64(Vec<i64>),
    I32(Vec<i32>),
    Bools(Vec<u8>),
    F64(Vec<f64>),
    F32(Vec<f32>),
    Ids(Vec<u32>),
    Strings(Vec<u32>, Vec<u8>),
}

fn random_column(rng: &mut Rng, rows: usize) -> (Values, Vec<u8>) {
    let nulls_one_in = [0, 0, 2, 40][rng.below(4) as usize];
    let nulls = (0..rows)
        .map(|_| u8::from(nulls_one_in == 0 || rng.below(nulls_one_in) != 0))
        .collect();
    let values = match rng.below(7) {
        0 => Values::I64((0..rows).map(|_| rng.int()).collect()),
        1 => Values::I32((0..rows).map(|_| rng.int() as i32).collect()),
        2 => Values::Bools((0..rows).map(|_| rng.below(2) as u8).collect()),
        3 => Values::F64((0..rows).map(|_| rng.int() as f64).collect()),
        4 => Values::F32((0..rows).map(|_| rng.int() as f32).collect()),
        5 => Values::Ids((0..rows).map(|_| rng.int().unsigned_abs() as u32).collect()),
        _ => {
            // Strings after a few bytes no row holds, so offsets start past zero.
            let mut offsets = vec![rng.below(5) as u32];
            for _ in 0..rows {
                let last = offsets[offsets.len() - 1];
                offsets.push(last + rng.below(24) as u32);
            }
            let bytes = vec![b'x'; offsets[rows] as usize];
            Values::Strings(offsets, bytes)
        }
    };
    (values, nulls)
}

fn view_of<'a>(column: u32, values: &'a Values, nulls: &'a [u8]) -> WcolColumn<'a> {
    let ints = |values| WcolColumn::I64 {
        column,
        values,
        nulls,
    };
    let floats = |values| WcolColumn::F64 {
        column,
        values,
        nulls,
    };
    match values {
        Values::I64(v) => ints(IntValues::I64(v)),
        Values::I32(v) => ints(IntValues::I32(v)),
        Values::Bools(v) => ints(IntValues::Bools(v)),
        Values::F64(v) => floats(FloatValues::F64(v)),
        Values::F32(v) => floats(FloatValues::F32(v)),
        Values::Ids(ids) => dict_ids(column, ids, nulls),
        Values::Strings(offsets, bytes) => WcolColumn::Utf8 {
            column,
            offsets,
            lengths: None,
            bytes,
            nulls,
        },
    }
}

/// On random batches of every column kind, from random rows, for random budgets and for
/// budgets on and just under a range's length, sizing by steps finds the rows and body the
/// search found, or the same error. Batches run to a few steps, so frames end in a first
/// step, a later one, and at the batch's end.
#[test]
fn stepped_sizing_finds_what_the_search_found() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut room = FrameSizes::default();
    for _ in 0..300 {
        let rows = 1 + rng.below(4 * SIZING_STEP as u64) as usize;
        let data: Vec<_> = (0..1 + rng.below(6))
            .map(|_| random_column(&mut rng, rows))
            .collect();
        let columns: Vec<_> = data
            .iter()
            .enumerate()
            .map(|(at, (values, nulls))| view_of(at as u32, values, nulls))
            .collect();
        let view = WcolBatch {
            row_count: rows,
            dict_scope: 0,
            columns: &columns,
        };
        for _ in 0..8 {
            let start = rng.below(rows as u64 + 1) as usize;
            let whole = projection_body_byte_len(view, start..rows).unwrap();
            let some = start + rng.below((rows - start) as u64 + 1) as usize;
            let some = projection_body_byte_len(view, start..some).unwrap();
            for budget in [1 + rng.below(whole as u64 + 64) as usize, some, some - 1] {
                let found = max_rows_for_body_budget(view, start, budget, &mut room);
                let want = searched(view, start, budget);
                assert_eq!(
                    found.map_err(|err| err.as_str().to_owned()),
                    want.map_err(|err| err.as_str().to_owned()),
                    "rows {start}..{rows}, budget {budget}"
                );
            }
        }
    }
}

#[test]
fn dict_id_projection_layout() {
    let ids = [0u32, 1, 2, 3];
    let nulls = [1u8; 4];
    let body = encode_projection_columns(&[dict_ids(7, &ids, &nulls)]).unwrap();
    assert_eq!(&body[..8], PROJ_MAGIC);
    assert_eq!(u32::from_le_bytes(body[8..12].try_into().unwrap()), 4);
    assert_eq!(body[20], PROJ_KIND_DICT_ID);
    assert_eq!(body[21], 1);
    assert_eq!(body[22], PROJ_NULL_ALL_VALID);
}

#[test]
fn dict_null_bitmap_size_when_sparse() {
    let rows = 32_768usize;
    let mut ids = Vec::with_capacity(rows);
    let mut nulls = Vec::with_capacity(rows);
    for row in 0..rows {
        ids.push((row % 18) as u32);
        nulls.push(if row % 3 == 0 { 0 } else { 1 });
    }
    let body = encode_projection_columns(&[dict_ids(1, &ids, &nulls)]).unwrap();
    let section_len = u32::from_le_bytes(body[28..32].try_into().unwrap()) as usize;
    assert_eq!(body[22], PROJ_NULL_BITMAP);
    assert_eq!(section_len, 36_864);
}

#[test]
fn adv_engine_id_synthetic_size() {
    let rows = 32_768usize;
    let mut ids = Vec::with_capacity(rows);
    for row in 0..rows {
        ids.push((row % 18) as u32);
    }
    let nulls = vec![1u8; rows];
    let body = encode_projection_columns(&[dict_ids(1, &ids, &nulls)]).unwrap();
    let col_id = u32::from_le_bytes(body[16..20].try_into().unwrap());
    assert_eq!(col_id, 1);
    let offset = u32::from_le_bytes(body[24..28].try_into().unwrap()) as usize;
    let section_len = u32::from_le_bytes(body[28..32].try_into().unwrap()) as usize;
    assert_eq!(body[21], 1, "dict id width");
    assert_eq!(body[22], PROJ_NULL_ALL_VALID);
    assert_eq!(section_len, 32_768);
    assert_eq!(offset + section_len, body.len());
    decode_first(&body, |column| match column {
        WcolColumn::DictId { ids: back, .. } => {
            assert_eq!(back.len(), rows);
            assert_eq!(back[0], 0);
            assert_eq!(back[17], 17);
            assert_eq!(back[18], 0);
        }
        _ => panic!("expected dict column"),
    });
}

#[test]
fn dict_id_width_edges() {
    for (max_id, expected_w) in [(255u32, 1u8), (256, 2), (65535, 2), (65536, 4)] {
        let ids = [0, max_id];
        let nulls = [1u8, 1];
        let body = encode_projection_columns(&[dict_ids(0, &ids, &nulls)]).unwrap();
        assert_eq!(body[21], expected_w);
        decode_first(&body, |column| match column {
            WcolColumn::DictId { ids: back, .. } => assert_eq!(back[1], max_id),
            _ => panic!("dict"),
        });
    }
}

/// A present row's id past its dictionary's entries is an error, as a frame is another
/// worker's; a NULL row's may be anything, even with no entries at all.
#[test]
fn a_present_id_past_its_dictionary_is_an_error() {
    let decode = |nulls: [u8; 2], entries| {
        let body = encode_projection_columns(&[dict_ids(0, &[1, 7], &nulls)]).unwrap();
        decode_with(&body, entries).map(drop)
    };
    let failed = decode([1, 1], 7).unwrap_err();
    assert_eq!(
        failed.as_str(),
        "dictionary id 7 past its dictionary's 7 entries"
    );
    assert_eq!(decode([1, 1], 8), Ok(()));
    assert_eq!(decode([1, 0], 2), Ok(()));
    assert_eq!(decode([0, 0], 0), Ok(()));
}

/// Narrow columns are widened here, as they are written: a frame of INT32, booleans or
/// FLOAT is the frame of the same values as `i64` and `f64`, so its readers see no width.
#[test]
fn narrow_columns_encode_as_their_widened_values() {
    let nulls = [1u8, 0, 1, 1];
    let encode = |column| encode_projection_columns(&[column]).unwrap();
    let ints = |values| WcolColumn::I64 {
        column: 3,
        values,
        nulls: &nulls,
    };
    let floats = |values| WcolColumn::F64 {
        column: 3,
        values,
        nulls: &nulls,
    };
    let int32 = [i32::MIN, 0, -7, i32::MAX];
    let wide = int32.map(i64::from);
    let body = encode(ints(IntValues::I32(&int32)));
    assert_eq!(body, encode(ints(IntValues::I64(&wide))));
    assert_eq!(body[21], 4, "INT32 extremes need four bytes");
    decode_first(&body, |column| match column {
        WcolColumn::I64 { values, .. } => assert_eq!(values, IntValues::I64(&wide)),
        _ => panic!("i64"),
    });
    let bools = [1u8, 0, 0, 1];
    let wide = bools.map(i64::from);
    let body = encode(ints(IntValues::Bools(&bools)));
    assert_eq!(body, encode(ints(IntValues::I64(&wide))));
    assert_eq!(body[21], 1);
    let float32 = [1.5f32, 0.0, f32::NAN, -0.1];
    let wide = float32.map(f64::from);
    let body = encode(floats(FloatValues::F32(&float32)));
    assert_eq!(body, encode(floats(FloatValues::F64(&wide))));
}

#[test]
fn every_body_carries_the_one_magic_and_no_other_decodes() {
    let nulls = [1u8];
    let mut body = encode_projection_columns(&[WcolColumn::F64 {
        column: 0,
        values: FloatValues::F64(&[1.5]),
        nulls: &nulls,
    }])
    .unwrap();
    assert_eq!(&body[..8], PROJ_MAGIC);
    body[7] = b'2';
    let Err(error) = decode_projection(&body, |_| Err("no dictionary".into())) else {
        panic!("a body under another magic decoded");
    };
    assert_eq!(error.as_str(), "invalid projection magic");
}

#[test]
fn i64_width_roundtrip() {
    let cases: &[(i64, u8)] = &[
        (42, 1),
        (-128, 1),
        (127, 1),
        (-129, 2),
        (30_000, 2),
        (i32::MAX as i64, 4),
        (i64::MIN, 8),
    ];
    for &(value, expected_w) in cases {
        let values = [value];
        let nulls = [1u8];
        let body = encode_projection_columns(&[WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&values),
            nulls: &nulls,
        }])
        .unwrap();
        assert_eq!(body[21], expected_w, "value {value}");
        decode_first(&body, |column| match column {
            WcolColumn::I64 { values: back, .. } => assert_eq!(back.get(0), value),
            _ => panic!("i64"),
        });
    }
}

/// A header holds its counts in 32 bits: rows past them are an error, not a count cut short.
#[cfg(target_pointer_width = "64")]
#[test]
fn rows_past_32_bits_are_not_written_cut_short() {
    let batch = WcolBatch {
        row_count: (1 << 32) + 1,
        dict_scope: 0,
        columns: &[],
    };
    let err = write_projection(batch, 0..(1 << 32) + 1, &mut [0; 16]).unwrap_err();
    assert_eq!(err.class(), crate::error::ErrorClass::Bug);
    assert_eq!(err.as_str(), "projection body past 4 GiB");
}
