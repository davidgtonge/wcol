use super::*;
use crate::agg::State;
use crate::schema::{put_key, Part, Proofs, APPROX_DISTINCT, COUNT_DISTINCT};
use crate::sketch::{DENSE, SPARSE};
use crate::stream::MAX_FRAME;
use crate::testutil::{spec, Groups};

/// GROUP BY (int, string, float) with COUNT, SUM, MIN of a float, and an approx distinct.
fn schema() -> Schema {
    let specs = vec![
        spec(0, Agg::Count),
        spec(2, Agg::SumInt),
        spec(4, Agg::MinFloat),
        spec(APPROX_DISTINCT, Agg::Sketch),
    ];
    Schema::new(3, 0b100, 0b010, specs).unwrap()
}

fn sparse(entries: &[(u16, u8)]) -> Vec<u8> {
    let mut bytes = vec![SPARSE];
    bytes.extend((entries.len() as u32).to_le_bytes());
    for &(register, rank) in entries {
        bytes.extend(register.to_le_bytes());
        bytes.push(rank);
    }
    bytes
}

const WORDS: [&[u8]; 4] = [b"alpha", b"", b"be", b"gamma delta"];

/// `n` groups of [`schema`]: some parts NULL, a `-0.0`, empty and non-empty sketches.
fn groups(n: usize) -> Groups {
    let s = schema();
    let mut g = Groups::new(s.row_words());
    let mut key = vec![0; s.max_key_bytes()];
    for i in 0..n {
        let parts = [
            if i % 7 == 3 {
                Part::Null
            } else {
                Part::Int(i as i64 - 50)
            },
            if i % 5 == 1 {
                Part::Null
            } else {
                Part::Bytes(WORDS[i % 4])
            },
            if i % 6 == 0 {
                Part::Float(-0.0)
            } else {
                Part::Float(i as f64 * 0.5)
            },
        ];
        let len = put_key(&s, &parts, &mut key).unwrap();
        let count = 1 + i as u64;
        let mut row = vec![0; s.row_words()];
        let states = [
            State::Count(count),
            State::Int {
                count,
                value: (i as i128 - 3) << 70,
            },
            State::Float {
                count,
                value: -(i as f64),
            },
            State::Count(if i % 3 == 0 { 0 } else { count }),
        ];
        for ((a, span), state) in agg::spans(s.aggs()).zip(states) {
            agg::write(a, &mut row[span], state).unwrap();
        }
        let entries: Vec<(u16, u8)> = (0..i % 5 + 1)
            .map(|e| (e as u16 * 9 + i as u16, 3))
            .collect();
        let sketch = sparse(&entries);
        row[s.row_words() - 1] = Slot::of(0..sketch.len()).word();
        g.push_sketched(s.aggs(), &key[..len], &row, &sketch);
    }
    g
}

const LABEL: Label = Label {
    limit: 10,
    offset: 2,
    ranked: true,
};

fn encoded(s: &Schema, batch: Batch) -> Vec<u8> {
    let mut out = vec![0; MAX_FRAME];
    let len = encode(&mut out, s, LABEL, 77, batch);
    out[HEADER_BYTES..len].to_vec()
}

/// The groups `payload` decodes to, copied `slice` rows at a time, as owned [`Groups`].
fn decoded(s: &Schema, payload: &[u8], slice: usize) -> (Header, Groups) {
    let header = open(payload, s).unwrap();
    let (rw, n) = (s.row_words(), header.rows);
    let (mut offsets, mut rows) = (vec![0; n + 1], vec![0; n * rw]);
    let mut hashes = vec![0; n];
    for start in (0..n).step_by(slice.max(1)) {
        let end = (start + slice).min(n);
        decode_rows(
            payload,
            s,
            &header,
            start..end,
            &mut offsets[start..],
            &mut hashes[start..],
            &mut rows[start * rw..],
        );
    }
    let mut g = Groups::new(rw);
    let keys = header.keys(payload);
    let mut canonical = [0; MAX_FIXED];
    for i in 0..n {
        let stored = &keys[offsets[i] as usize..offsets[i + 1] as usize];
        let key = header.packing(s).unpack(stored, &mut canonical);
        assert_eq!(hashes[i], crate::key::hash(key), "row {i}'s hash");
        g.push_sketched(
            s.aggs(),
            key,
            &rows[i * rw..][..rw],
            header.sketches(payload),
        );
    }
    (header, g)
}

#[test]
fn groups_round_trip_whatever_the_slices() {
    let s = schema();
    let g = groups(40);
    let payload = encoded(&s, g.all());
    for slice in [1, 3, 40] {
        let (header, back) = decoded(&s, &payload, slice);
        assert_eq!(
            (header.label, header.passed_rows, header.rows),
            (LABEL, 77, 40)
        );
        assert_eq!(back, g, "slices of {slice}");
    }
}

#[test]
fn a_range_of_a_batch_encodes_as_that_range_alone() {
    let s = schema();
    let g = groups(12);
    let mut alone = Groups::new(s.row_words());
    for i in 5..9 {
        alone.push_sketched(s.aggs(), g.key(i), g.row(i), &g.sketches);
    }
    assert_eq!(encoded(&s, g.batch(5..9)), encoded(&s, alone.all()));
}

#[test]
fn empty_sketch_states_take_no_sketch_bytes() {
    let s = schema();
    let g = groups(3);
    let payload = encoded(&s, g.all());
    let header = open(&payload, &s).unwrap();
    // Rows 1 and 2 have sketches of 2 and 3 entries; row 0's state is empty.
    assert_eq!(header.sketches(&payload).len(), (5 + 2 * 3) + (5 + 3 * 3));
}

#[test]
fn pairs_and_ungrouped_rows_round_trip() {
    let pairs = Schema::new(2, 0, 0b01, vec![spec(COUNT_DISTINCT, Agg::Count)]).unwrap();
    let ungrouped = Schema::new(0, 0, 0, vec![spec(2, Agg::SumFloat)]).unwrap();
    let cases = [
        (pairs, vec![Part::Bytes(b"group"), Part::Int(9)]),
        (ungrouped, vec![]),
    ];
    for (s, parts) in cases {
        let mut key = vec![0; s.max_key_bytes()];
        let len = put_key(&s, &parts, &mut key).unwrap();
        let mut g = Groups::new(s.row_words());
        for count in 1..4 {
            let mut row = vec![0; s.row_words()];
            row[0] = count;
            if s.row_words() == 2 {
                row[1] = 2.5f64.to_bits();
            }
            g.push(&key[..len], &row);
        }
        assert_eq!(decoded(&s, &encoded(&s, g.all()), 2).1, g);
    }
}

#[test]
fn an_empty_frame_round_trips() {
    let s = schema();
    let g = Groups::new(s.row_words());
    let payload = encoded(&s, g.all());
    assert_eq!(payload.len(), bytes(&s, 0, 0, 0));
    assert_eq!(decoded(&s, &payload, 1).1, g);
}

#[test]
fn frames_hold_max_rows_shortest_rows_and_a_longest_key_alone() {
    let s = Schema::new(2, 0, 0, vec![spec(0, Agg::Count)]).unwrap();
    let n = max_rows(&s, MAX_PAYLOAD);
    assert!(fits(&s, MAX_PAYLOAD, n, n * s.key_fixed(), 0));
    assert!(!fits(&s, MAX_PAYLOAD, n + 1, (n + 1) * s.key_fixed(), 0));
    let s = schema();
    assert!(fits(
        &s,
        MAX_PAYLOAD,
        1,
        s.max_key_bytes(),
        s.max_sketch_bytes()
    ));
    assert!(!fits(
        &s,
        MAX_PAYLOAD,
        1,
        s.max_key_bytes() + 1,
        s.max_sketch_bytes()
    ));
}

#[test]
fn every_truncation_and_extension_is_a_length_error() {
    let s = schema();
    let payload = encoded(&s, groups(6).all());
    for len in 0..payload.len() {
        assert_eq!(
            open(&payload[..len], &s),
            Err(DecodeError::Length),
            "{len} bytes"
        );
    }
    let mut longer = payload.clone();
    longer.push(0);
    assert_eq!(open(&longer, &s), Err(DecodeError::Length));
}

#[test]
fn a_frame_of_another_schema_is_rejected() {
    let s = schema();
    let payload = encoded(&s, groups(2).all());
    let others = [
        Schema::new(3, 0b100, 0b010, vec![spec(0, Agg::Count)]).unwrap(),
        Schema::new(3, 0b000, 0b010, s.specs().to_vec()).unwrap(),
        Schema::new(3, 0b100, 0b001, s.specs().to_vec()).unwrap(),
        {
            let mut specs = s.specs().to_vec();
            specs[1].column = 2;
            Schema::new(3, 0b100, 0b010, specs).unwrap()
        },
        // The same SUM, kept as a float.
        {
            let mut specs = s.specs().to_vec();
            specs[1].agg = Agg::SumFloat;
            Schema::new(3, 0b100, 0b010, specs).unwrap()
        },
    ];
    for other in others {
        assert_ne!(other.fingerprint(), s.fingerprint());
        assert_eq!(open(&payload, &other), Err(DecodeError::Schema));
    }
}

/// A change to a frame's bytes, or to a key's.
type Edit = Box<dyn Fn(&mut Vec<u8>)>;

/// Add one to the `u32` at `at`.
fn bump(p: &mut [u8], at: usize) {
    let v = le_u32(p, at) + 1;
    p[at..at + 4].copy_from_slice(&v.to_le_bytes());
}

/// `payload` with `edit` applied.
fn edited(payload: &[u8], edit: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut p = payload.to_vec();
    edit(&mut p);
    p
}

#[test]
fn malformed_headers_and_offsets_are_rejected() {
    let s = schema();
    let payload = encoded(&s, groups(4).all());
    // After four rows and their hashes.
    let offsets = HEADER + 8 * (s.row_words() + 1) * 4;
    let keys_end = open(&payload, &s).unwrap().keys.1;
    let cases: [(&str, Edit, DecodeError); 9] = [
        ("magic", Box::new(|p| p[0] = b'P'), DecodeError::Header),
        ("version", Box::new(|p| p[4] = 1), DecodeError::Header),
        ("flags", Box::new(|p| p[5] |= 2), DecodeError::Header),
        ("zero bytes", Box::new(|p| p[45] = 1), DecodeError::Header),
        (
            "first offset",
            Box::new(move |p| p[offsets] = 1),
            DecodeError::Offsets,
        ),
        (
            "past the keys",
            Box::new(move |p| p[offsets + 4..offsets + 8].fill(0xff)),
            DecodeError::Offsets,
        ),
        (
            "backwards",
            Box::new(move |p| {
                let end = le_u32(p, offsets + 4) - 1;
                p[offsets + 8..offsets + 12].copy_from_slice(&end.to_le_bytes());
            }),
            DecodeError::Offsets,
        ),
        (
            "bytes after the last key",
            Box::new(move |p| {
                p.insert(keys_end, 0);
                bump(p, 36);
            }),
            DecodeError::Offsets,
        ),
        ("rows", Box::new(|p| p[32] = 3), DecodeError::Length),
    ];
    for (case, edit, error) in cases {
        assert_eq!(
            open(&edited(&payload, |p| edit(p)), &s),
            Err(error),
            "{case}"
        );
    }
}

/// A one-row frame of `s` whose key is `key`, its rows `row`.
fn one_row(s: &Schema, key: &[u8], row: &[u64]) -> Vec<u8> {
    let mut g = Groups::new(s.row_words());
    g.push(key, row);
    encoded(s, g.all())
}

#[test]
fn keys_that_put_key_would_not_write_are_rejected() {
    // GROUP BY (int, string, float).
    let s = Schema::new(3, 0b100, 0b010, vec![spec(0, Agg::Count)]).unwrap();
    let mut key = vec![0; s.max_key_bytes()];
    let len = put_key(
        &s,
        &[Part::Int(5), Part::Bytes(b"ab"), Part::Float(1.5)],
        &mut key,
    )
    .unwrap();
    let key = &key[..len];
    // The mask, the int at 4, the float at 12, then the string's length at 20 and bytes at 24.
    let cases: [(&str, Edit); 7] = [
        ("NULL int with a word", Box::new(|k| k[3] = 0b001)),
        ("NULL string with bytes", Box::new(|k| k[3] = 0b010)),
        ("mask bit past the parts", Box::new(|k| k[3] = 0b1000)),
        (
            "-0.0",
            Box::new(|k| k[12..20].copy_from_slice(&(-0.0f64).to_bits().to_be_bytes())),
        ),
        (
            "non-canonical NaN",
            Box::new(|k| k[12..20].copy_from_slice(&(f64::NAN.to_bits() | 1).to_be_bytes())),
        ),
        ("string past the key", Box::new(|k| k[23] = 3)),
        ("bytes after the key", Box::new(|k| k.push(0))),
    ];
    let row = [1];
    assert!(open(&one_row(&s, key, &row), &s).is_ok());
    for (case, edit) in cases {
        let bad = edited(key, |k| edit(k));
        assert_eq!(
            open(&one_row(&s, &bad, &row), &s),
            Err(DecodeError::Key),
            "{case}"
        );
    }
    let mut short = key.to_vec();
    short.truncate(len - 1);
    assert_eq!(
        open(&one_row(&s, &short, &row), &s),
        Err(DecodeError::Key),
        "short"
    );
    // Without strings, a key shorter than its fixed part.
    let numeric = Schema::new(1, 0, 0, vec![spec(0, Agg::Count)]).unwrap();
    let mut key = vec![0; numeric.max_key_bytes()];
    let len = put_key(&numeric, &[Part::Int(5)], &mut key).unwrap();
    let short = one_row(&numeric, &key[..len - 1], &row);
    assert_eq!(
        open(&short, &numeric),
        Err(DecodeError::Key),
        "short, numeric"
    );
}

#[test]
fn states_the_reducer_cannot_hold_are_rejected() {
    let s = Schema::new(0, 0, 0, vec![spec(0, Agg::Count), spec(4, Agg::MinFloat)]).unwrap();
    let mut row = [1, 1, 0];
    agg::write(
        Agg::MinFloat,
        &mut row[1..],
        State::Float {
            count: 1,
            value: 2.0,
        },
    )
    .unwrap();
    assert!(open(&one_row(&s, &[], &row), &s).is_ok());
    let too_many = [MAX_COUNT + 1, row[1], row[2]];
    assert_eq!(
        open(&one_row(&s, &[], &too_many), &s),
        Err(DecodeError::State)
    );
    // A MIN's key of `-0.0`: not one `agg` writes.
    let negative_zero = [1, 1, !(-0.0f64).to_bits()];
    assert_eq!(
        open(&one_row(&s, &[], &negative_zero), &s),
        Err(DecodeError::State)
    );
    // Empty, it may hold anything.
    assert!(open(&one_row(&s, &[], &[1, 0, 12345]), &s).is_ok());
}

#[test]
fn sketches_out_of_place_or_invalid_are_rejected() {
    let s = schema();
    let payload = encoded(&s, groups(3).all());
    let header = open(&payload, &s).unwrap();
    let rw = s.row_words();
    // The sketch slot of row `r`, and where the sketches start.
    let slot_at = move |r: usize| HEADER + 8 * (r * rw + rw - 1);
    let sketches = header.sketches.0;
    let cases: [(&str, Edit); 8] = [
        (
            "an empty state's slot",
            Box::new(move |p| p[slot_at(0)] = 1),
        ),
        (
            "a slot past the last",
            Box::new(move |p| p[slot_at(2)] += 1),
        ),
        (
            "a slot over the previous",
            Box::new(move |p| p[slot_at(2)] -= 1),
        ),
        ("a tag", Box::new(move |p| p[sketches] = 7)),
        (
            "a rank past the highest",
            Box::new(move |p| p[sketches + 7] = 52),
        ),
        (
            "registers out of order",
            Box::new(move |p| p[sketches + 8] = 0),
        ),
        (
            "a byte between two sketches",
            Box::new(move |p| {
                p.insert(sketches + le_u32(p, slot_at(2)) as usize, 0);
                bump(p, 40);
                bump(p, slot_at(2));
            }),
        ),
        (
            "a byte after the last sketch",
            Box::new(move |p| {
                p.push(0);
                bump(p, 40);
            }),
        ),
    ];
    for (case, edit) in cases {
        let mut bad = payload.clone();
        edit(&mut bad);
        assert_eq!(open(&bad, &s), Err(DecodeError::Sketch), "{case}");
    }
    let dense = [&[DENSE][..], &[0; agg::REGISTERS][..]].concat();
    assert!(sketch::is_valid(&dense));
    assert!(!sketch::is_valid(&dense[..dense.len() - 1]));
}

#[test]
fn no_byte_changed_anywhere_makes_open_panic() {
    let s = schema();
    let payload = encoded(&s, groups(5).all());
    for at in 0..payload.len() {
        for flip in [1u8, 0x80, 0xff] {
            let bad = edited(&payload, |p| p[at] ^= flip);
            if let Ok(header) = open(&bad, &s) {
                let (rw, n) = (s.row_words(), header.rows);
                let (mut offsets, mut rows) = (vec![0; n + 1], vec![0; n * rw]);
                let mut hashes = vec![0; n];
                decode_rows(
                    &bad,
                    &s,
                    &header,
                    0..n,
                    &mut offsets,
                    &mut hashes,
                    &mut rows,
                );
            }
        }
    }
}

/// Row `v`'s key parts, its NULL-able part NULL when asked.
type KeyParts<'a> = &'a dyn Fn(i64, bool) -> Vec<Part<'static>>;

#[test]
fn fixed_width_keys_are_accepted_only_when_each_is_canonical() {
    // Grouped, pairs, pairs of an ungrouped COUNT(DISTINCT), and a float: frames of keys
    // without strings, with and without a NULL part. Flipping any offset or key byte, `open`
    // accepts only what a check of each key at the frame's offsets accepts.
    let distinct = spec(COUNT_DISTINCT, Agg::Count);
    let ints = |a: i64, b: Option<i64>| [Part::Int(a), b.map_or(Part::Null, Part::Int)];
    let cases: [(Schema, KeyParts); 4] = [
        (
            Schema::new(2, 0, 0, vec![spec(0, Agg::Count)]).unwrap(),
            &|v, null| ints(v * 1000 + 7, (!null).then_some(-v)).to_vec(),
        ),
        (Schema::new(2, 0, 0, vec![distinct]).unwrap(), &|v, null| {
            ints(v, (!null).then_some(v << 40)).to_vec()
        }),
        (Schema::new(1, 0, 0, vec![distinct]).unwrap(), &|v, null| {
            ints(0, (!null).then_some(v))[1..].to_vec()
        }),
        (
            Schema::new(1, 1, 0, vec![spec(0, Agg::Count)]).unwrap(),
            &|v, null| {
                vec![if null {
                    Part::Null
                } else {
                    Part::Float(v as f64 / 2.0)
                }]
            },
        ),
    ];
    for (s, parts) in &cases {
        for null_row in [None, Some(2)] {
            let mut g = Groups::new(s.row_words());
            let mut key = vec![0; s.max_key_bytes()];
            for v in 0..4 {
                let len = put_key(s, &parts(v, null_row == Some(v)), &mut key).unwrap();
                g.push(&key[..len], &[1]);
            }
            let payload = encoded(s, g.all());
            let header = open(&payload, s).unwrap();
            for at in header.offsets..header.keys.1 {
                for flip in [1u8, 0x80, 0xff] {
                    let bad = edited(&payload, |p| p[at] ^= flip);
                    let Ok(h) = open(&bad, s) else { continue };
                    let offset = |i: usize| le_u32(&bad, h.offsets + 4 * i) as usize;
                    for i in 0..h.rows {
                        let k = &h.keys(&bad)[offset(i)..offset(i + 1)];
                        let ok = k.len() == s.key_fixed() && is_canonical_key(s, k);
                        assert!(ok, "byte {at} ^ {flip:#x}: row {i}'s key {k:?}");
                    }
                }
            }
        }
    }
}

/// GROUP BY (int, float, int) with COUNT(*): the first int proven to fit 2 bytes and never
/// NULL, the float and the last int NULL-able, the last proven to fit 4. Its tables store a
/// key in 15 bytes: a one-byte NULL mask, 2, 8 and 4.
fn packed_schema() -> Schema {
    let specs = vec![spec(0, Agg::Count)];
    let proofs = Proofs {
        key_widths: vec![2, 8, 4],
        nullable_keys: 0b110,
        ..Proofs::none(3, &specs)
    };
    let s = Schema::new(3, 0b010, 0, specs).unwrap();
    s.with_proofs(proofs).unwrap()
}

/// `n` groups of `s`, a [`packed_schema`], with canonical keys: negative and positive ints,
/// NULLs, and row 0's float neither NULL nor zero.
fn packed_groups(s: &Schema, n: usize) -> Groups {
    let mut g = Groups::new(s.row_words());
    let mut key = vec![0; s.max_key_bytes()];
    for i in 0..n as i64 {
        let parts = [
            Part::Int(i * 997 - 20_000),
            match i % 4 {
                3 => Part::Null,
                _ => Part::Float(i as f64 + 0.5),
            },
            match i % 3 {
                2 => Part::Null,
                _ => Part::Int(-i << 20),
            },
        ];
        let len = put_key(s, &parts, &mut key).unwrap();
        g.push(&key[..len], &[1 + i as u64]);
    }
    g
}

/// Groups whose keys are already as `packing` stores them, hashed as canonical keys.
struct Stored<'a> {
    batch: Batch<'a>,
    packing: &'a Packing,
}

impl Rows for Stored<'_> {
    fn count(&self) -> usize {
        self.batch.len()
    }

    fn key(&self, i: usize) -> &[u8] {
        self.batch.key(i)
    }

    fn hash(&self, i: usize) -> u64 {
        self.batch.hashes[i]
    }

    fn packing(&self) -> &Packing {
        self.packing
    }

    fn row(&mut self, i: usize, words: usize) -> (&[u64], &[u8]) {
        (&self.batch.rows[i * words..][..words], self.batch.sketches)
    }
}

/// A frame of `canonical`, groups of `s`, its keys packed as `s`'s tables store them.
fn encoded_packed(s: &Schema, canonical: &Groups) -> Vec<u8> {
    let Packing::Fixed(fixed) = s.packing() else {
        panic!("a schema whose tables pack keys")
    };
    let (all, w) = (canonical.all(), fixed.key_len());
    let mut keys = vec![0; all.len() * w];
    for i in 0..all.len() {
        fixed.pack(all.key(i), &mut keys[i * w..]).unwrap();
    }
    let offsets: Vec<u32> = (0..=all.len()).map(|i| (i * w) as u32).collect();
    let batch = Batch {
        key_offsets: &offsets,
        keys: &keys,
        ..all
    };
    let mut out = vec![0; MAX_FRAME];
    let rows = Stored {
        batch,
        packing: s.packing(),
    };
    let len = encode(&mut out, s, LABEL, 77, rows);
    out[HEADER_BYTES..len].to_vec()
}

#[test]
fn packed_keys_go_as_tables_store_them_and_unpack_to_the_same_groups() {
    let s = packed_schema();
    let g = packed_groups(&s, 40);
    let payload = encoded_packed(&s, &g);
    for slice in [1, 7, 40] {
        let (header, back) = decoded(&s, &payload, slice);
        assert_eq!(
            (header.form, header.label, header.rows),
            (KeyForm::Stored, LABEL, 40)
        );
        assert_eq!(header.keys(&payload).len(), 40 * 15);
        assert_eq!(back, g, "slices of {slice}");
    }
}

#[test]
fn packed_keys_are_read_only_by_their_schema_and_only_when_they_pack_canonical_keys() {
    let s = packed_schema();
    let payload = encoded_packed(&s, &packed_groups(&s, 4));
    let header = open(&payload, &s).unwrap();
    let (offsets, key) = (header.offsets, header.keys.0);
    // Row 0's key: its mask, its first int's 2 bytes, then its float's 8.
    let float = key + 3;
    let cases: [(&str, Edit, DecodeError); 4] = [
        (
            "a NULL bit past the parts",
            Box::new(move |p| p[key] |= 0b1000),
            DecodeError::Key,
        ),
        (
            "a NULL float that is not zero",
            Box::new(move |p| p[key] |= 0b010),
            DecodeError::Key,
        ),
        (
            "a float that is not canonical",
            Box::new(move |p| {
                p[float..float + 8].copy_from_slice(&(-0.0f64).to_bits().to_be_bytes())
            }),
            DecodeError::Key,
        ),
        (
            "a key not its packing's length",
            Box::new(move |p| bump(p, offsets + 4)),
            DecodeError::Offsets,
        ),
    ];
    for (case, edit, error) in cases {
        assert_eq!(
            open(&edited(&payload, |p| edit(p)), &s),
            Err(error),
            "{case}"
        );
    }
    // Packed otherwise: its first int at 4 bytes, so its keys are 17.
    let specs = vec![spec(0, Agg::Count)];
    let wider = Proofs {
        key_widths: vec![4, 8, 4],
        nullable_keys: 0b110,
        ..Proofs::none(3, &specs)
    };
    let wider = Schema::new(3, 0b010, 0, specs)
        .unwrap()
        .with_proofs(wider)
        .unwrap();
    assert_eq!(open(&payload, &wider), Err(DecodeError::Schema));
    // Its canonical frame does not depend on proofs.
    let canonical = encoded(&s, packed_groups(&s, 4).all());
    assert_eq!(
        open(&canonical, &wider).map(|h| h.form),
        Ok(KeyForm::Canonical)
    );
    // A schema whose tables keep keys whole takes no packed keys.
    let packed_flag = edited(&encoded(&schema(), groups(4).all()), |p| p[5] |= PACKED);
    assert_eq!(open(&packed_flag, &schema()), Err(DecodeError::Header));
}

#[test]
fn packed_keys_are_accepted_only_when_each_packs_a_canonical_key() {
    // Flipping any offset or key byte, `open` accepts only keys of the packing's length that
    // unpack to canonical keys: checked key by key for [`packed_schema`], and as a whole for
    // integers never NULL, whose every key of that length packs one.
    let specs = vec![spec(0, Agg::Count)];
    let ints = Proofs {
        key_widths: vec![2, 4],
        nullable_keys: 0,
        ..Proofs::none(2, &specs)
    };
    let ints = Schema::new(2, 0, 0, specs)
        .unwrap()
        .with_proofs(ints)
        .unwrap();
    let mut int_groups = Groups::new(ints.row_words());
    let mut key = vec![0; ints.max_key_bytes()];
    for v in 0..4 {
        let len = put_key(&ints, &[Part::Int(v - 2), Part::Int(v << 20)], &mut key).unwrap();
        int_groups.push(&key[..len], &[1]);
    }
    let s = packed_schema();
    for (s, g) in [(&s, packed_groups(&s, 4)), (&ints, int_groups)] {
        let payload = encoded_packed(s, &g);
        let header = open(&payload, s).unwrap();
        let Packing::Fixed(fixed) = s.packing() else {
            panic!("a schema whose tables pack keys")
        };
        let w = fixed.key_len();
        for at in header.offsets..header.keys.1 {
            for flip in [1u8, 0x80, 0xff] {
                let bad = edited(&payload, |p| p[at] ^= flip);
                let Ok(h) = open(&bad, s) else { continue };
                assert!(at >= h.keys.0, "byte {at} ^ {flip:#x}: an offset accepted");
                let mut canonical = [0; MAX_FIXED];
                for k in h.keys(&bad).chunks(w) {
                    let key = s.packing().unpack(k, &mut canonical);
                    assert!(is_canonical_key(s, key), "byte {at} ^ {flip:#x}: {k:?}");
                }
            }
        }
    }
}
