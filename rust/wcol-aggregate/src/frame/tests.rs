use super::*;
use crate::agg::{Agg, State, MAX_COUNT};
use crate::arena::Slot;
use crate::bytes::le_u32;
use crate::pack::MAX_FIXED;
use crate::schema::{
    canonical_key_hash, is_canonical_key, put_key, AggKind, KeyKind, Part, Proofs,
};
use crate::sketch::{DENSE, SPARSE};
use crate::stream::{MAX_FRAME, MAX_PAYLOAD};
use crate::table::Batch;
use crate::testutil::{spec, Groups};

/// GROUP BY (int, string, float) with COUNT, SUM, MIN of a float, and an approx distinct.
fn schema() -> Schema {
    let specs = vec![
        spec(AggKind::CountStar, Agg::Count),
        spec(AggKind::Sum, Agg::SumInt),
        spec(AggKind::Min, Agg::MinFloat),
        spec(AggKind::ApproxDistinct, Agg::Sketch),
    ];
    Schema::new(&[KeyKind::Int, KeyKind::String, KeyKind::Float], specs).unwrap()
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
    let mut g = Groups::of(&s);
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
    let header = open(payload, s, Origin::Outside).unwrap();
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
            RowsOut {
                key_offsets: &mut offsets[start..],
                hashes: &mut hashes[start..],
                states: &mut rows[start * rw..],
            },
        );
    }
    let mut g = Groups::of(s);
    let keys = header.keys(payload);
    let mut canonical = [0; MAX_FIXED];
    for i in 0..n {
        let stored = &keys[offsets[i] as usize..offsets[i + 1] as usize];
        let key = s.packing().unpack(stored, &mut canonical);
        assert_eq!(hashes[i], canonical_key_hash(s, key), "row {i}'s hash");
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
    let mut alone = Groups::of(&s);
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
    let header = open(&payload, &s, Origin::Outside).unwrap();
    // Rows 1 and 2 have sketches of 2 and 3 entries; row 0's state is empty.
    assert_eq!(header.sketches(&payload).len(), (5 + 2 * 3) + (5 + 3 * 3));
}

#[test]
fn pairs_and_ungrouped_rows_round_trip() {
    let pairs = Schema::new(
        &[KeyKind::String, KeyKind::Int],
        vec![spec(AggKind::CountDistinct, Agg::Count)],
    )
    .unwrap();
    let ungrouped = Schema::new(&[], vec![spec(AggKind::Sum, Agg::SumFloat)]).unwrap();
    let cases = [
        (pairs, vec![Part::Bytes(b"group"), Part::Int(9)]),
        (ungrouped, vec![]),
    ];
    for (s, parts) in cases {
        let mut key = vec![0; s.max_key_bytes()];
        let len = put_key(&s, &parts, &mut key).unwrap();
        let mut g = Groups::of(&s);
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
    let g = Groups::of(&s);
    let payload = encoded(&s, g.all());
    assert_eq!(payload.len(), bytes(&s, 0, 0, 0));
    assert_eq!(decoded(&s, &payload, 1).1, g);
}

#[test]
fn frames_hold_max_rows_shortest_rows_and_a_longest_key_alone() {
    let s = Schema::new(
        &[KeyKind::Int; 2],
        vec![spec(AggKind::CountStar, Agg::Count)],
    )
    .unwrap();
    let (n, key) = (max_rows(&s, MAX_PAYLOAD), s.min_stored_key_bytes());
    assert!(fits(&s, MAX_PAYLOAD, n, n * key, 0));
    assert!(!fits(&s, MAX_PAYLOAD, n + 1, (n + 1) * key, 0));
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

/// A frame takes rows while one more still fits, and its bytes are what those rows encode to:
/// packed keys without sketches, each row the same size, and canonical keys with sketches.
#[test]
fn fitting_takes_rows_while_one_more_fits() {
    let packed = packed_schema();
    let cases = [
        (
            packed.clone(),
            packed_groups(&packed, 40).stored(packed.packing()),
        ),
        (schema(), groups(40)),
    ];
    for (s, g) in &cases {
        let mut all = g.all();
        // Each row's key and sketch bytes.
        let sizes: Vec<(usize, usize)> = (0..g.len())
            .map(|i| {
                let key = all.key(i).len();
                let (row, arena) = all.row(i, s.row_words());
                (key, row_sketch_bytes(s, row, arena))
            })
            .collect();
        for payload in [0, 100, 701, 1500, 4096, MAX_PAYLOAD] {
            let (n, len) = fitting(s, payload, &mut g.all());
            let [keys, sketches] = sizes[..n]
                .iter()
                .fold([0, 0], |[k, x], &(key, sketch)| [k + key, x + sketch]);
            assert_eq!(len, bytes(s, n, keys, sketches), "{payload}");
            assert!(n == 0 || fits(s, payload, n, keys, sketches), "{payload}");
            if let Some(&(key, sketch)) = sizes.get(n) {
                assert!(
                    !fits(s, payload, n + 1, keys + key, sketches + sketch),
                    "{payload}"
                );
            }
            assert_eq!(encoded(s, g.batch(0..n)).len(), len, "{payload}");
        }
    }
}

#[test]
fn every_truncation_and_extension_is_a_length_error() {
    let s = schema();
    let payload = encoded(&s, groups(6).all());
    for len in 0..payload.len() {
        assert_eq!(
            open(&payload[..len], &s, Origin::Outside),
            Err(DecodeError::Length),
            "{len} bytes"
        );
    }
    let mut longer = payload.clone();
    longer.push(0);
    assert_eq!(open(&longer, &s, Origin::Outside), Err(DecodeError::Length));
}

/// A count the payload has no room for is a wrong length whatever it is: also one that would
/// overflow a length summed from it where `usize` is 32 bits, as the Wasm unit tests run this.
#[test]
fn a_count_past_the_payload_is_a_length_error() {
    let s = schema();
    let payload = encoded(&s, groups(6).all());
    for (at, flags) in [32, 36, 40].into_iter().flat_map(|at| [(at, 0), (at, RAW)]) {
        for count in [u32::MAX, 1 << 31, 1 << 29, payload.len() as u32 + 1] {
            let p = edited(&payload, |p| {
                p[5] = flags;
                p[at..at + 4].copy_from_slice(&count.to_le_bytes());
            });
            assert_eq!(
                open(&p, &s, Origin::Outside),
                Err(DecodeError::Length),
                "count {count} at {at}, flags {flags}"
            );
        }
    }
}

#[test]
fn a_frame_of_another_schema_is_rejected() {
    let s = schema();
    let payload = encoded(&s, groups(2).all());
    let others = [
        Schema::new(
            &[KeyKind::Int, KeyKind::String, KeyKind::Float],
            vec![spec(AggKind::CountStar, Agg::Count)],
        )
        .unwrap(),
        Schema::new(
            &[KeyKind::Int, KeyKind::String, KeyKind::Int],
            s.specs().to_vec(),
        )
        .unwrap(),
        Schema::new(
            &[KeyKind::String, KeyKind::Int, KeyKind::Float],
            s.specs().to_vec(),
        )
        .unwrap(),
        {
            let mut specs = s.specs().to_vec();
            specs[1].column = 2;
            Schema::new(&[KeyKind::Int, KeyKind::String, KeyKind::Float], specs).unwrap()
        },
        // The same SUM, kept as a float.
        {
            let mut specs = s.specs().to_vec();
            specs[1].agg = Agg::SumFloat;
            Schema::new(&[KeyKind::Int, KeyKind::String, KeyKind::Float], specs).unwrap()
        },
    ];
    for other in others {
        assert_ne!(other.fingerprint(), s.fingerprint());
        assert_eq!(
            open(&payload, &other, Origin::Outside),
            Err(DecodeError::Schema)
        );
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

/// Both origins: a frame this process wrote is checked but for its keys ([`Origin`]), so a
/// bad header or offsets fail it as they fail a frame from outside.
#[test]
fn malformed_headers_and_offsets_are_rejected() {
    let s = schema();
    let payload = encoded(&s, groups(4).all());
    // After four rows and their hashes.
    let offsets = HEADER + 8 * (s.row_words() + 1) * 4;
    let keys_end = open(&payload, &s, Origin::Outside).unwrap().keys.1;
    let cases: [(&str, Edit, DecodeError); 9] = [
        ("magic", Box::new(|p| p[0] = b'P'), DecodeError::Header),
        // Version 4 read pairs' counts, which distinct-only combiners now leave 0.
        ("version", Box::new(|p| p[4] = 4), DecodeError::Header),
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
        for origin in [Origin::Outside, Origin::Process] {
            assert_eq!(
                open(&edited(&payload, |p| edit(p)), &s, origin),
                Err(error),
                "{case} {origin:?}"
            );
        }
    }
}

/// A one-row frame of `s` whose key is `key`, its rows `row`.
fn one_row(s: &Schema, key: &[u8], row: &[u64]) -> Vec<u8> {
    // Keys a frame rejects, which have no hash of their values.
    let mut g = Groups::new(s.row_words());
    g.push(key, row);
    encoded(s, g.all())
}

/// From outside the process; a frame this process wrote is not read key by key, so the same
/// keys pass.
#[test]
fn keys_that_put_key_would_not_write_are_rejected() {
    // GROUP BY (int, string, float).
    let s = Schema::new(
        &[KeyKind::Int, KeyKind::String, KeyKind::Float],
        vec![spec(AggKind::CountStar, Agg::Count)],
    )
    .unwrap();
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
    assert!(open(&one_row(&s, key, &row), &s, Origin::Outside).is_ok());
    for (case, edit) in cases {
        let bad = one_row(&s, &edited(key, |k| edit(k)), &row);
        assert_eq!(
            open(&bad, &s, Origin::Outside),
            Err(DecodeError::Key),
            "{case}"
        );
        assert!(open(&bad, &s, Origin::Process).is_ok(), "{case}");
    }
    let mut short = key.to_vec();
    short.truncate(len - 1);
    assert_eq!(
        open(&one_row(&s, &short, &row), &s, Origin::Outside),
        Err(DecodeError::Key),
        "short"
    );
    // Without strings, a key not its packing's length: a canonical one.
    let numeric = Schema::new(&[KeyKind::Int], vec![spec(AggKind::CountStar, Agg::Count)]).unwrap();
    let mut key = vec![0; numeric.max_key_bytes()];
    let len = put_key(&numeric, &[Part::Int(5)], &mut key).unwrap();
    let canonical = one_row(&numeric, &key[..len], &row);
    for origin in [Origin::Outside, Origin::Process] {
        assert_eq!(
            open(&canonical, &numeric, origin),
            Err(DecodeError::Offsets)
        );
    }
}

#[test]
fn states_the_reducer_cannot_hold_are_rejected() {
    let s = Schema::new(
        &[],
        vec![
            spec(AggKind::CountStar, Agg::Count),
            spec(AggKind::Min, Agg::MinFloat),
        ],
    )
    .unwrap();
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
    assert!(open(&one_row(&s, &[], &row), &s, Origin::Outside).is_ok());
    let too_many = [MAX_COUNT + 1, row[1], row[2]];
    assert_eq!(
        open(&one_row(&s, &[], &too_many), &s, Origin::Outside),
        Err(DecodeError::State)
    );
    // A MIN's key of `-0.0`: not one `agg` writes.
    let negative_zero = [1, 1, !(-0.0f64).to_bits()];
    assert_eq!(
        open(&one_row(&s, &[], &negative_zero), &s, Origin::Outside),
        Err(DecodeError::State)
    );
    // Empty, it may hold anything.
    assert!(open(&one_row(&s, &[], &[1, 0, 12345]), &s, Origin::Outside).is_ok());
}

#[test]
fn sketches_out_of_place_or_invalid_are_rejected() {
    let s = schema();
    let payload = encoded(&s, groups(3).all());
    let header = open(&payload, &s, Origin::Outside).unwrap();
    let rw = s.row_words();
    // The sketch slot of row `r`, and where the sketches start.
    let slot_at = move |r: usize| HEADER + 8 * (r * rw + rw - 1);
    let sketches = header.tail.0;
    let cases: [(&str, Edit); 9] = [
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
        (
            // On a 32-bit target, its end wraps to before its start.
            "a slot that ends past 2^32",
            Box::new(move |p| p[slot_at(2) + 4..][..4].fill(0xff)),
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
        assert_eq!(
            open(&bad, &s, Origin::Outside),
            Err(DecodeError::Sketch),
            "{case}"
        );
    }
    let dense = [&[DENSE][..], &[0; agg::REGISTERS][..]].concat();
    assert!(crate::sketch::is_valid(&dense));
    assert!(!crate::sketch::is_valid(&dense[..dense.len() - 1]));
}

/// Nor decoding what it opens, from either origin: a frame this process wrote, its keys not
/// read, still decodes within its bytes.
#[test]
fn no_byte_changed_anywhere_makes_open_panic() {
    let s = schema();
    let payload = encoded(&s, groups(5).all());
    let origins = [Origin::Outside, Origin::Process];
    for (at, origin) in (0..payload.len()).flat_map(|at| origins.map(|o| (at, o))) {
        for flip in [1u8, 0x80, 0xff] {
            let bad = edited(&payload, |p| p[at] ^= flip);
            if let Ok(header) = open(&bad, &s, origin) {
                let (rw, n) = (s.row_words(), header.rows);
                let (mut offsets, mut rows) = (vec![0; n + 1], vec![0; n * rw]);
                let mut hashes = vec![0; n];
                decode_rows(
                    &bad,
                    &s,
                    &header,
                    0..n,
                    RowsOut {
                        key_offsets: &mut offsets,
                        hashes: &mut hashes,
                        states: &mut rows,
                    },
                );
            }
        }
    }
}

/// Row `v`'s key parts, its NULL-able part NULL when asked.
type KeyParts<'a> = &'a dyn Fn(i64, bool) -> Vec<Part<'static>>;

/// GROUP BY (int, float, int) with COUNT(*): the first int proven to fit 2 bytes and never
/// NULL, the float and the last int NULL-able, the last proven to fit 4. Its tables store a
/// key in 15 bytes: a one-byte NULL mask, 2, 8 and 4.
fn packed_schema() -> Schema {
    let specs = vec![spec(AggKind::CountStar, Agg::Count)];
    let proofs = Proofs {
        key_widths: vec![2, 8, 4],
        nullable_keys: 0b110,
        ..Proofs::none(3, &specs)
    };
    let s = Schema::new(&[KeyKind::Int, KeyKind::Float, KeyKind::Int], specs).unwrap();
    s.with_proofs(proofs).unwrap()
}

/// `n` groups of `s`, a [`packed_schema`], with canonical keys: negative and positive ints,
/// NULLs, and row 0's float neither NULL nor zero.
fn packed_groups(s: &Schema, n: usize) -> Groups {
    let mut g = Groups::of(s);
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

/// A frame of `canonical`, groups of `s`, its keys packed as `s`'s tables store them.
fn encoded_packed(s: &Schema, canonical: &Groups) -> Vec<u8> {
    assert!(matches!(s.packing(), Packing::Fixed(_)));
    encoded(s, canonical.stored(s.packing()).all())
}

#[test]
fn packed_keys_go_as_tables_store_them_and_unpack_to_the_same_groups() {
    let s = packed_schema();
    let g = packed_groups(&s, 40);
    let payload = encoded_packed(&s, &g);
    for slice in [1, 7, 40] {
        let (header, back) = decoded(&s, &payload, slice);
        assert_eq!((header.label, header.rows), (LABEL, 40));
        assert_eq!(header.keys(&payload).len(), 40 * 15);
        assert_eq!(back, g, "slices of {slice}");
    }
}

#[test]
fn packed_keys_are_read_only_by_their_schema_and_only_when_they_pack_canonical_keys() {
    let s = packed_schema();
    let payload = encoded_packed(&s, &packed_groups(&s, 4));
    let header = open(&payload, &s, Origin::Outside).unwrap();
    let key = header.keys.0;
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
            "keys not their packing's length",
            Box::new(move |p| {
                bump(p, 36);
                p.push(0);
            }),
            DecodeError::Offsets,
        ),
    ];
    // A frame this process wrote is not read key by key: only the keys' length fails it.
    for (case, edit, error) in cases {
        let bad = edited(&payload, |p| edit(p));
        assert_eq!(open(&bad, &s, Origin::Outside), Err(error), "{case}");
        let process = (error == DecodeError::Offsets).then_some(error);
        assert_eq!(open(&bad, &s, Origin::Process).err(), process, "{case}");
    }
    // Packed otherwise: its first int at 4 bytes, so its keys are 17.
    let specs = vec![spec(AggKind::CountStar, Agg::Count)];
    let wider = Proofs {
        key_widths: vec![4, 8, 4],
        nullable_keys: 0b110,
        ..Proofs::none(3, &specs)
    };
    let wider = Schema::new(&[KeyKind::Int, KeyKind::Float, KeyKind::Int], specs)
        .unwrap()
        .with_proofs(wider)
        .unwrap();
    assert_eq!(
        open(&payload, &wider, Origin::Outside),
        Err(DecodeError::Schema)
    );
    // Version 2's packed keys flag is no flag of version 3's.
    let packed_flag = edited(&payload, |p| p[5] |= 2);
    assert_eq!(
        open(&packed_flag, &s, Origin::Outside),
        Err(DecodeError::Header)
    );
}

#[test]
fn packed_keys_are_accepted_only_when_each_packs_a_canonical_key() {
    // Grouped, pairs, pairs of an ungrouped COUNT(DISTINCT), a float, a [`packed_schema`], and
    // integers proven never NULL: frames of keys without strings, with and without a NULL part.
    // Flipping any offset or key byte, `open` accepts exactly the keys of the packing's length
    // that unpack to canonical keys: checked key by key, and as a whole for integers never
    // NULL, whose every key of that length packs one.
    let count = || vec![spec(AggKind::CountStar, Agg::Count)];
    let distinct = spec(AggKind::CountDistinct, Agg::Count);
    let ints = |a: i64, b: Option<i64>| [Part::Int(a), b.map_or(Part::Null, Part::Int)];
    let or_null = |null: bool, part| if null { Part::Null } else { part };
    let never_null = Proofs {
        key_widths: vec![2, 4],
        nullable_keys: 0,
        ..Proofs::none(2, &count())
    };
    let never_null = Schema::new(&[KeyKind::Int; 2], count())
        .unwrap()
        .with_proofs(never_null)
        .unwrap();
    let cases: [(Schema, KeyParts); 6] = [
        (
            Schema::new(&[KeyKind::Int; 2], count()).unwrap(),
            &|v, null| ints(v * 1000 + 7, (!null).then_some(-v)).to_vec(),
        ),
        (
            Schema::new(&[KeyKind::Int; 2], vec![distinct]).unwrap(),
            &|v, null| ints(v, (!null).then_some(v << 40)).to_vec(),
        ),
        (
            Schema::new(&[KeyKind::Int], vec![distinct]).unwrap(),
            &|v, null| ints(0, (!null).then_some(v))[1..].to_vec(),
        ),
        (
            Schema::new(&[KeyKind::Float], count()).unwrap(),
            &|v, null| vec![or_null(null, Part::Float(v as f64 / 2.0))],
        ),
        (packed_schema(), &|v, null| {
            let float = or_null(null, Part::Float(v as f64 / 2.0));
            vec![Part::Int(v - 2), float, or_null(null, Part::Int(-v << 20))]
        }),
        (never_null, &|v, _| {
            vec![Part::Int(v - 2), Part::Int(v << 20)]
        }),
    ];
    for (s, parts) in &cases {
        let Packing::Fixed(fixed) = s.packing() else {
            panic!("a schema whose tables pack keys")
        };
        for null_row in [None, Some(2)] {
            let mut g = Groups::of(s);
            let mut key = vec![0; s.max_key_bytes()];
            for v in 0..4 {
                let len = put_key(s, &parts(v, null_row == Some(v)), &mut key).unwrap();
                g.push(&key[..len], &[1]);
            }
            let payload = encoded_packed(s, &g);
            let header = open(&payload, s, Origin::Outside).unwrap();
            for at in header.keys.0..header.keys.1 {
                for flip in [1u8, 0x80, 0xff] {
                    let bad = edited(&payload, |p| p[at] ^= flip);
                    let opened = open(&bad, s, Origin::Outside);
                    let mut canonical = [0; MAX_FIXED];
                    let canonical = header
                        .keys(&bad)
                        .chunks(fixed.key_len())
                        .all(|k| is_canonical_key(s, s.packing().unpack(k, &mut canonical)));
                    assert_eq!(opened.is_ok(), canonical, "byte {at} ^ {flip:#x}");
                }
            }
        }
    }
}

/// GROUP BY a string with a text MIN, a COUNT and a text MAX.
fn text_schema() -> Schema {
    let specs = vec![
        spec(AggKind::Min, Agg::MinText),
        spec(AggKind::CountStar, Agg::Count),
        spec(AggKind::Max, Agg::MaxText),
    ];
    Schema::new(&[KeyKind::String], specs).unwrap()
}

fn text_state(value: &[u8]) -> Vec<u8> {
    let mut state = vec![crate::text::TEXT];
    state.extend((value.len() as u32).to_le_bytes());
    state.extend_from_slice(value);
    state
}

/// `n` groups of [`text_schema`], every third with empty states, empty and longer values.
fn text_groups(n: usize) -> Groups {
    let s = text_schema();
    let mut g = Groups::of(&s);
    let mut key = vec![0; s.max_key_bytes()];
    for i in 0..n {
        let name = format!("k{i}");
        let len = put_key(&s, &[Part::Bytes(name.as_bytes())], &mut key).unwrap();
        let count = (i % 3) as u64;
        let mut row = vec![0; s.row_words()];
        let mut held = Vec::new();
        for (a, span) in agg::spans(s.aggs()) {
            agg::write(a, &mut row[span.clone()], State::Count(count)).unwrap();
            if a.held().is_some() && count > 0 {
                let state = text_state(WORDS[(i + span.start) % 4]);
                row[span.start + 1] = Slot::of(held.len()..held.len() + state.len()).word();
                held.extend(state);
            }
        }
        g.push_sketched(s.aggs(), &key[..len], &row, &held);
    }
    g
}

#[test]
fn text_states_round_trip_and_invalid_ones_are_rejected() {
    let s = text_schema();
    let g = text_groups(9);
    let payload = encoded(&s, g.all());
    for slice in [1, 4, 9] {
        assert_eq!(decoded(&s, &payload, slice).1, g, "slices of {slice}");
    }
    // Row 1's MIN is the first state: the empty value.
    let held = open(&payload, &s, Origin::Outside).unwrap().tail.0;
    assert_eq!(payload[held..held + 5], text_state(b"")[..]);
    let longest = (crate::text::MAX_TEXT as u32 + 1).to_le_bytes();
    let cases: [(&str, Edit); 3] = [
        ("a sketch's tag", Box::new(move |p| p[held] = SPARSE)),
        (
            "a length past its slot",
            Box::new(move |p| bump(p, held + 1)),
        ),
        (
            "a length past the longest",
            Box::new(move |p| p[held + 1..held + 5].copy_from_slice(&longest)),
        ),
    ];
    for (case, edit) in cases {
        assert_eq!(
            open(&edited(&payload, edit), &s, Origin::Outside),
            Err(DecodeError::Sketch),
            "{case}"
        );
    }
}

#[test]
fn a_text_longer_than_its_schemas_limit_is_rejected() {
    let specs = vec![spec(AggKind::Min, Agg::MinText); 4];
    let s = Schema::new(&[KeyKind::String], specs).unwrap();
    assert!(s.max_text() < crate::text::MAX_TEXT);
    let mut key = vec![0; s.max_key_bytes()];
    let len = put_key(&s, &[Part::Bytes(b"k")], &mut key).unwrap();
    for (bytes, accepted) in [(s.max_text(), true), (s.max_text() + 1, false)] {
        let mut row = vec![0; s.row_words()];
        let mut held = Vec::new();
        for (a, span) in agg::spans(s.aggs()) {
            agg::write(a, &mut row[span.clone()], State::Count(1)).unwrap();
            let state = text_state(&vec![b'x'; bytes]);
            row[span.start + 1] = Slot::of(held.len()..held.len() + state.len()).word();
            held.extend(state);
        }
        let mut g = Groups::of(&s);
        g.push_sketched(s.aggs(), &key[..len], &row, &held);
        let payload = encoded(&s, g.all());
        let opened = open(&payload, &s, Origin::Outside).map(drop);
        let expected = match accepted {
            true => Ok(()),
            false => Err(DecodeError::Sketch),
        };
        assert_eq!(opened, expected, "{bytes} bytes");
    }
}
