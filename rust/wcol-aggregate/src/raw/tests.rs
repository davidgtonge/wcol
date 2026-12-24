use super::*;
use crate::columns::{Columns, Layout, Widths};
use crate::frame::{self, DecodeError, RawRows};
use crate::pack::Packing;
use crate::schema::{Proofs, Schema};
use crate::testutil::{runs_of, spec, NO_GROUP};

type Edit = Box<dyn Fn(&mut Vec<u8>)>;

impl Shape {
    /// The bytes the inputs of `rows` rows of `aggs` aggregates take.
    fn bytes(&self, aggs: usize, rows: usize) -> usize {
        self.head_bytes(aggs) + rows * self.row_bytes()
    }

    /// Write `rows` of `inputs` at the start of `out` as the inputs of a frame of as many rows.
    /// Returns their bytes.
    fn write(&self, out: &mut [u8], inputs: &[(Input, i8)], rows: &[u32]) -> usize {
        self.put_head(out, inputs);
        self.put_rows(out, rows.len(), 0, inputs, rows);
        self.bytes(inputs.len(), rows.len())
    }
}

/// `rows` of `inputs` written as a Raw frame's inputs, checked, and decoded, in slices of
/// `slice` rows: their states, a row of `aggs`' words each.
fn decoded(aggs: &[Agg], inputs: &[(Input, i8)], rows: &[u32], slice: usize) -> Vec<u64> {
    let mut shape = Shape::new(aggs.len()).unwrap();
    shape.fill(aggs, inputs).unwrap();
    let mut section = vec![0; shape.bytes(aggs.len(), rows.len())];
    assert_eq!(shape.write(&mut section, inputs, rows), section.len());
    assert!(check(&section, rows.len(), aggs));
    let rw = agg::row_words(aggs);
    let mut states = vec![u64::MAX; rows.len() * rw];
    for start in (0..rows.len()).step_by(slice) {
        let end = (start + slice).min(rows.len());
        decode(
            &section,
            rows.len(),
            aggs,
            start..end,
            &mut states[start * rw..],
        );
    }
    states
}

/// Batch row `row` of `inputs` folded into a group of its own, as a scan's combiner folds it
/// ([`Columns::update`]): the states its Raw frame's row must decode to.
fn alone(aggs: &[Agg], inputs: &[(Input, i8)], rows: usize, row: usize) -> Vec<u64> {
    let mut columns = Columns::new(&Layout::new(aggs, &[]), 1, Widths::Widest).unwrap();
    columns.extend(1);
    let mut groups = vec![NO_GROUP; rows];
    groups[row] = 0;
    columns.update(runs_of(&groups).runs(), inputs).unwrap();
    let mut state = vec![0; agg::row_words(aggs)];
    columns.row(0, &mut state);
    state
}

#[test]
fn a_raw_row_decodes_to_the_states_the_combiner_folds_it_into() {
    let present = [1, 0, 1, 1, 0, 1];
    let some_null = [1, 1, 0, 1, 1, 1];
    let i32s = [7, -3, i32::MAX, i32::MIN, 0, 42];
    let i64s = [i64::MAX, 1, -1, i64::MIN, 5, 6];
    let bools = [1, 0, 1, 1, 0, 0];
    let f32s = [1.5, -0.0, f32::NAN, 2.25, 0.0, -8.0];
    let f64s = [-0.0, f64::NAN, 3.5, f64::INFINITY, 1.0, -2.0];
    // A dictionary's NULL row holds an id past its entries.
    let ids = [2, 1, 9, 1, 1, 2];
    let (all, valid_ids) = ([1; 6], [2, 1, 0, 1, 1, 2]);
    let int_entries: Vec<u8> = [10i64, -20, 30]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    let float_entries: Vec<u8> = [0.5f64, -0.0, 9.0]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    let i32_input = Input::Int {
        values: IntRows::I32(&i32s),
        present: &present,
    };
    let cases: Vec<(Agg, Input, i8)> = vec![
        (Agg::Count, Input::Rows, 0),
        (Agg::Count, Input::Present(&present), 0),
        (Agg::SumInt, i32_input, 3),
        // The same column with another constant: one slot, two offsets.
        (Agg::MinInt, i32_input, -2),
        (Agg::MaxInt, i32_input, 0),
        (
            Agg::SumInt,
            Input::Int {
                values: IntRows::I64(&i64s),
                present: &some_null,
            },
            -1,
        ),
        (
            Agg::MaxInt,
            Input::IntDict {
                ids: &ids,
                entries: IntEntries::Int64(&int_entries),
                present: &some_null,
            },
            0,
        ),
        // A dictionary column with no NULL in the batch: its ids read without its presence.
        (
            Agg::MinInt,
            Input::IntDict {
                ids: &valid_ids,
                entries: IntEntries::Int64(&int_entries),
                present: &all,
            },
            1,
        ),
        (
            Agg::SumInt,
            Input::Int {
                values: IntRows::Bools(&bools),
                present: &present,
            },
            0,
        ),
        (
            Agg::SumFloat,
            Input::Float {
                values: FloatRows::F32(&f32s),
                present: &present,
            },
            1,
        ),
        (
            Agg::MinFloat,
            Input::Float {
                values: FloatRows::F64(&f64s),
                present: &some_null,
            },
            0,
        ),
        (
            Agg::MaxFloat,
            Input::FloatDict {
                ids: &ids,
                entries: FloatEntries::Double(&float_entries),
                present: &some_null,
            },
            0,
        ),
        (
            Agg::Moments,
            Input::Float {
                values: FloatRows::F64(&f64s),
                present: &some_null,
            },
            1,
        ),
    ];
    let aggs: Vec<Agg> = cases.iter().map(|c| c.0).collect();
    let inputs: Vec<(Input, i8)> = cases.iter().map(|c| (c.1, c.2)).collect();
    let rw = agg::row_words(&aggs);
    // Every row, some in another order, and none.
    for rows in [vec![0, 1, 2, 3, 4, 5], vec![5, 2, 2, 0], vec![]] {
        for slice in [1, 2, 6] {
            let states = decoded(&aggs, &inputs, &rows, slice);
            for (j, &row) in rows.iter().enumerate() {
                assert_eq!(
                    states[j * rw..][..rw],
                    alone(&aggs, &inputs, 6, row as usize),
                    "row {row}, slices of {slice}"
                );
            }
        }
    }
}

#[test]
fn a_column_travels_once_and_count_star_reads_none() {
    let values = [1, 2, 3, 4];
    let present = [1; 4];
    let x = Input::Int {
        values: IntRows::I32(&values),
        present: &present,
    };
    let aggs = [Agg::Count, Agg::SumInt, Agg::MinInt, Agg::MaxInt];
    let inputs = [(Input::Rows, 0), (x, 0), (x, 5), (x, 0)];
    let mut shape = Shape::new(aggs.len()).unwrap();
    shape.fill(&aggs, &inputs).unwrap();
    // One slot of four-byte values, no presence.
    assert_eq!(shape.row_bytes(), 4);
    assert_eq!(shape.bytes(4, 4), 1 + 2 * 4 + 1 + 4 * 4);
}

#[test]
fn presence_goes_only_with_a_null_in_the_batch() {
    let values = [1i64, 2, 3, 4];
    let aggs = [Agg::SumInt, Agg::Count];
    let mut shape = Shape::new(2).unwrap();
    for (present, bytes) in [([1, 1, 1, 1], 8), ([1, 1, 0, 1], 8 + 1 + 1)] {
        let inputs = [
            (
                Input::Int {
                    values: IntRows::I64(&values),
                    present: &present,
                },
                0,
            ),
            (Input::Present(&present), 0),
        ];
        shape.fill(&aggs, &inputs).unwrap();
        assert_eq!(shape.row_bytes(), bytes, "presence {present:?}");
    }
}

#[test]
fn malformed_inputs_are_refused() {
    let values = [1, 2, 3];
    let floats = [1.0f32, 2.0, 3.0];
    let present = [1, 0, 1];
    let aggs = [Agg::Count, Agg::SumInt, Agg::MaxFloat];
    let inputs = [
        (Input::Rows, 0),
        (
            Input::Int {
                values: IntRows::I32(&values),
                present: &present,
            },
            0,
        ),
        (
            Input::Float {
                values: FloatRows::F32(&floats),
                present: &[1; 3],
            },
            0,
        ),
    ];
    let mut shape = Shape::new(3).unwrap();
    shape.fill(&aggs, &inputs).unwrap();
    let mut good = vec![0; shape.bytes(3, 3)];
    shape.write(&mut good, &inputs, &[0, 1, 2]);
    assert!(check(&good, 3, &aggs));
    // The slots, then (slot, offset) an aggregate, then a kind a slot.
    let (sum_slot, kinds) = (3, 1 + 2 * 3);
    let cases: [(&str, Edit); 8] = [
        ("a slot past the slots", Box::new(move |p| p[sum_slot] = 2)),
        (
            "a SUM reading no column",
            Box::new(move |p| p[sum_slot] = NONE),
        ),
        (
            "a SUM reading floats of its width",
            Box::new(move |p| p[kinds] = Kind::F32 as u8 | NULLS),
        ),
        ("an unknown kind", Box::new(move |p| p[kinds + 1] = 6)),
        ("a column no aggregate reads", Box::new(|p| p[0] = 3)),
        (
            "a byte short",
            Box::new(|p| {
                p.pop();
            }),
        ),
        ("a byte over", Box::new(|p| p.push(0))),
        (
            "presence dropped from its kind",
            Box::new(move |p| p[kinds] &= !NULLS),
        ),
    ];
    for (case, edit) in cases {
        let mut bad = good.clone();
        edit(&mut bad);
        assert!(!check(&bad, 3, &aggs), "{case}");
    }
    assert!(!check(&good, 3, &[Agg::Count, Agg::SumInt, Agg::Sketch]));
    assert!(!check(&[], 0, &[]));
}

/// Q32's shape: a key of an INT64 and an INT32 proven never NULL, COUNT(*), and two SUMs of
/// INT32 columns.
fn q32() -> Schema {
    let specs = vec![
        spec(0, Agg::Count),
        spec(2, Agg::SumInt),
        spec(3, Agg::SumInt),
    ];
    let proofs = Proofs {
        key_widths: vec![8, 4],
        nullable_keys: 0,
        ..Proofs::none(2, &specs)
    };
    Schema::new(2, 0, 0, specs)
        .unwrap()
        .with_proofs(proofs)
        .unwrap()
}

#[test]
fn a_q32_row_is_28_bytes_and_opens_to_its_states() {
    let s = q32();
    let Packing::Fixed(fixed) = s.packing() else {
        panic!("Q32's keys pack")
    };
    assert_eq!(fixed.key_len(), 12);
    let n = 5;
    let (refresh, width, present) = ([0, 1, 0, 0, 1], [1920, 1366, 1920, 800, 0], [1; 5]);
    let inputs = [
        (Input::Rows, 0),
        (
            Input::Int {
                values: IntRows::I32(&refresh),
                present: &present,
            },
            0,
        ),
        (
            Input::Int {
                values: IntRows::I32(&width),
                present: &present,
            },
            0,
        ),
    ];
    let rows: Vec<u32> = (0..n as u32).collect();
    let mut shape = Shape::new(3).unwrap();
    shape.fill(s.aggs(), &inputs).unwrap();
    let bytes = |n| frame::raw_bytes(&s, n, 12 * n, shape.bytes(3, n));
    assert_eq!(bytes(n) - bytes(0), 28 * n);
    let keys: Vec<[u8; 12]> = (0..n).map(|i| [i as u8; 12]).collect();
    // Opened with room for twice its rows, which join it in two parts, a frame closes to the
    // frame of what it holds.
    let room = RawRows {
        rows: 2 * n,
        key_bytes: 24 * n,
    };
    let mut out = vec![0; crate::stream::HEADER_BYTES + bytes(2 * n)];
    let section = frame::raw_parts(&s, room)[3];
    shape.put_head(&mut out[section..], &inputs);
    let mut held = RawRows::default();
    for part in [0..2, 2..n] {
        let keyed = part.clone().map(|i| (&keys[i][..], i as u64));
        let joined = frame::put_raw_keys(&mut out, &s, room, held, keyed);
        shape.put_rows(
            &mut out[section..],
            room.rows,
            held.rows,
            &inputs,
            &rows[part],
        );
        held = joined;
    }
    let full = RawRows {
        rows: n,
        key_bytes: 12 * n,
    };
    assert_eq!(held, full);
    let len = frame::close_raw(&mut out, &s, room, held, 9);
    assert_eq!(len, crate::stream::HEADER_BYTES + bytes(n));
    let payload = &out[crate::stream::HEADER_BYTES..len];
    let header = frame::open(payload, &s, frame::Origin::Outside).unwrap();
    assert_eq!((header.rows, header.passed_rows), (n, 9));
    assert!(header.sketches(payload).is_empty());
    let rw = s.row_words();
    let (mut offsets, mut hashes, mut states) = (vec![0; n + 1], vec![0; n], vec![0; n * rw]);
    frame::decode_rows(
        payload,
        &s,
        &header,
        0..n,
        &mut offsets,
        &mut hashes,
        &mut states,
    );
    assert_eq!(hashes, [0, 1, 2, 3, 4]);
    assert_eq!(offsets, [0, 12, 24, 36, 48, 60]);
    for row in 0..n {
        assert_eq!(states[row * rw..][..rw], alone(s.aggs(), &inputs, n, row));
    }
    // A Raw frame whose inputs its schema's aggregates do not read is refused: here its first
    // SUM reads no column.
    let mut bad = payload.to_vec();
    let at = bad.len() - shape.bytes(3, n) + 3;
    bad[at] = NONE;
    assert_eq!(
        frame::open(&bad, &s, frame::Origin::Outside),
        Err(DecodeError::Inputs)
    );
}
