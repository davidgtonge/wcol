use super::row_key::fold;
use super::*;
use crate::frame;
use crate::pack::{CANONICAL, MAX_FIXED};
use crate::stream::{HEADER_BYTES, MAX_PAYLOAD};
use crate::testutil::spec;
use crate::text::MAX_TEXT;
use crate::{ConfigError, Invalid};

#[test]
fn put_key_rejects_parts_that_do_not_fit_the_schema() {
    // GROUP BY (string, int, string).
    let s = Schema::new(
        &[KeyKind::String, KeyKind::Int, KeyKind::String],
        vec![spec(AggKind::CountStar, Agg::Count)],
    )
    .unwrap();
    let mut key = vec![0; s.max_key_bytes() + 1];
    let a = Part::Bytes(b"a");
    assert_eq!(
        put_key(&s, &[a, Part::Int(1)], &mut key),
        Err(KeyError::Parts)
    );
    assert_eq!(
        put_key(&s, &[a, Part::Int(1), a, a], &mut key),
        Err(KeyError::Parts)
    );
    let float = [a, Part::Float(1.0), a];
    assert_eq!(put_key(&s, &float, &mut key), Err(KeyError::Type(1)));
    let int = [Part::Int(3), Part::Int(1), a];
    assert_eq!(put_key(&s, &int, &mut key), Err(KeyError::Type(0)));
    let f = Schema::new(
        &[KeyKind::Float],
        vec![spec(AggKind::CountStar, Agg::Count)],
    )
    .unwrap();
    assert_eq!(
        put_key(&f, &[Part::Int(1)], &mut key),
        Err(KeyError::Type(0))
    );
    // The longest key fits; a byte more does not.
    let room = s.max_key_bytes() - s.key_fixed();
    let long = vec![b'x'; room];
    let longest = [Part::Bytes(&long), Part::Null, Part::Null];
    assert_eq!(put_key(&s, &longest, &mut key), Ok(s.max_key_bytes()));
    let over = vec![b'x'; room - 1];
    let too_long = [Part::Bytes(&over), Part::Null, Part::Bytes(b"ab")];
    assert_eq!(put_key(&s, &too_long, &mut key), Err(KeyError::TooLong));
}

#[test]
fn invalid_schemas_are_rejected() {
    let count = spec(AggKind::CountStar, Agg::Count);
    assert!(Schema::new(&[], vec![]).is_err());
    assert!(Schema::new(
        &[KeyKind::Int],
        vec![AggSpec {
            kind: AggKind::Sum,
            ..count
        }]
    )
    .is_err());
    assert!(Schema::new(&[KeyKind::Int; 33], vec![count]).is_err());
    let most = Schema::new(&[KeyKind::Float; 32], vec![count]).unwrap();
    assert_eq!((most.float_keys(), most.string_keys()), (u32::MAX, 0));
    let state = Err(ConfigError::Invalid(Invalid::AggregateState));
    assert_eq!(
        Schema::new(
            &[KeyKind::Int],
            vec![spec(AggKind::ApproxDistinct, Agg::Count)]
        )
        .map(drop),
        state
    );
    assert_eq!(
        Schema::new(&[KeyKind::Int], vec![spec(AggKind::Sum, Agg::Sketch)]).map(drop),
        state
    );
}

/// A fingerprint must be the same on every host, whichever build it runs: each kind's number, and
/// so the fingerprint made of them, stays as it is.
#[test]
fn an_aggregate_s_kind_keeps_its_number_and_a_schema_its_fingerprint() {
    use AggKind::*;
    let kinds = [
        CountStar,
        Count,
        Sum,
        Avg,
        Min,
        Max,
        ApproxDistinct,
        CountDistinct,
        VarPop,
        VarSamp,
    ];
    let numbers = kinds.map(|kind| kind as u8);
    assert_eq!(numbers, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    let specs = vec![spec(Sum, Agg::SumInt), spec(VarSamp, Agg::Codeviation)];
    let s = Schema::new(&[KeyKind::Float, KeyKind::String], specs).unwrap();
    assert_eq!(s.fingerprint(), 0x9cf4_cd51_32e2_88a4);
}

/// A run's shape marks which held states are text, by their order among the held states
/// ([`run::Shape::texts`]). Three sketches fill a frame; a fourth held state is a text, which
/// holds less.
#[test]
fn held_states_mark_their_texts() {
    let s = held(&[Agg::MinText, Agg::Count, Agg::Sketch, Agg::MaxText]).unwrap();
    assert_eq!((s.sketches(), s.texts()), (3, 0b101));
    let too_large = Err(ConfigError::Invalid(Invalid::RowTooLarge));
    assert_eq!(held(&[Agg::Sketch; 4]).map(drop), too_large);
    // A run's shape has a bit for each of 32 held states.
    assert_eq!(held(&[Agg::MinText; 32]).unwrap().texts(), u32::MAX);
    assert_eq!(held(&[Agg::MinText; 33]).map(drop), too_large);
}

/// The longest value each text holds: [`MAX_TEXT`] while a row of such values fits a frame,
/// then an equal share of the frame, of which string keys take one too.
#[test]
fn the_more_texts_a_row_holds_the_shorter_each_may_be() {
    let max = |keys: &[KeyKind], texts| {
        let specs = vec![spec(AggKind::Min, Agg::MinText); texts];
        Schema::new(keys, specs).unwrap()
    };
    let int: &[KeyKind] = &[KeyKind::Int];
    let string: &[KeyKind] = &[KeyKind::String];
    for keys in [int, string] {
        assert_eq!(max(keys, 3).max_text(), MAX_TEXT);
    }
    for (texts, of_int, of_string) in [(4, 16338, 13069), (8, 8158, 7251), (16, 4068, 3829)] {
        assert_eq!(max(int, texts).max_text(), of_int, "{texts}");
        assert_eq!(max(string, texts).max_text(), of_string, "{texts}");
    }
    for keys in [&[][..], int, string] {
        for texts in 1..=32 {
            let s = max(keys, texts);
            let longest = frame::one_row_bytes(&s, s.key_fixed());
            assert!(HEADER_BYTES + longest <= MAX_PAYLOAD, "{texts} texts");
            // A string key keeps a share of the frame as long as a value's.
            let room = s.max_key_bytes() - s.key_fixed();
            assert!(
                keys != string || room >= s.max_text().min(MAX_TEXT - 200),
                "{texts} texts leave {room}"
            );
        }
    }
}

fn held(aggs: &[Agg]) -> Result<Schema, ConfigError> {
    let kind = |agg| match agg {
        Agg::MinText => AggKind::Min,
        Agg::MaxText => AggKind::Max,
        Agg::Sketch => AggKind::ApproxDistinct,
        _ => AggKind::CountStar,
    };
    let specs = aggs.iter().map(|&agg| spec(kind(agg), agg)).collect();
    Schema::new(&[KeyKind::Int], specs)
}

#[test]
fn read_key_gives_back_what_put_key_wrote() {
    // GROUP BY (string, int, float), and pairs whose value is a float.
    let groups = Schema::new(
        &[KeyKind::String, KeyKind::Int, KeyKind::Float],
        vec![spec(AggKind::CountStar, Agg::Count)],
    )
    .unwrap();
    let pairs = Schema::new(
        &[KeyKind::String, KeyKind::Int, KeyKind::Float],
        vec![spec(AggKind::CountDistinct, Agg::Count)],
    )
    .unwrap();
    let cases: [&[Part]; 4] = [
        &[Part::Bytes(b"ab"), Part::Int(-7), Part::Float(2.5)],
        &[Part::Null, Part::Null, Part::Null],
        &[
            Part::Bytes(b""),
            Part::Int(i64::MIN),
            Part::Float(f64::INFINITY),
        ],
        &[Part::Bytes(b"x"), Part::Null, Part::Float(-1.0)],
    ];
    for s in [groups, pairs] {
        let mut key = vec![0; s.max_key_bytes()];
        for parts in cases {
            let len = put_key(&s, parts, &mut key).unwrap();
            assert_eq!(read_key(&s, &key[..len]).collect::<Vec<_>>(), parts);
        }
    }
    // Floats come back canonical.
    let s = Schema::new(
        &[KeyKind::Float],
        vec![spec(AggKind::CountStar, Agg::Count)],
    )
    .unwrap();
    let mut key = vec![0; s.max_key_bytes()];
    let len = put_key(&s, &[Part::Float(-0.0)], &mut key).unwrap();
    let back: Vec<_> = read_key(&s, &key[..len]).collect();
    assert_eq!(back, [Part::Float(0.0)]);
    assert!(matches!(back[0], Part::Float(v) if v.is_sign_positive()));
}

#[test]
fn proofs_that_do_not_fit_their_schema_are_rejected() {
    // GROUP BY (int, float): COUNT(*), SUM.
    let s = || {
        Schema::new(
            &[KeyKind::Int, KeyKind::Float],
            vec![
                spec(AggKind::CountStar, Agg::Count),
                spec(AggKind::Sum, Agg::SumInt),
            ],
        )
        .unwrap()
    };
    assert_eq!(
        s().proofs(),
        &Proofs {
            key_widths: vec![8, 8],
            nullable_keys: 0b11,
            counts_rows: vec![true, false],
        },
        "nothing proven but COUNT(*)"
    );
    let proofs = |key_widths: Vec<u8>, counts_rows: Vec<bool>| Proofs {
        key_widths,
        nullable_keys: 0,
        counts_rows,
    };
    assert!(s()
        .with_proofs(proofs(vec![4, 8], vec![true, true]))
        .is_ok());
    let invalid = Err(ConfigError::Invalid(Invalid::Proofs));
    for wrong in [
        proofs(vec![4], vec![true, true]),
        proofs(vec![3, 8], vec![true, true]),
        proofs(vec![4, 4], vec![true, true]),
        proofs(vec![4, 8], vec![true]),
    ] {
        assert_eq!(s().with_proofs(wrong).map(drop), invalid);
    }
    let nulls_past_the_parts = Proofs {
        nullable_keys: 0b100,
        ..proofs(vec![4, 8], vec![true, true])
    };
    assert_eq!(s().with_proofs(nulls_past_the_parts).map(drop), invalid);
    let pairs = Schema::new(
        &[KeyKind::Int; 2],
        vec![spec(AggKind::CountDistinct, Agg::Count)],
    )
    .unwrap();
    let distinct = pairs.with_proofs(proofs(vec![8, 8], vec![true]));
    assert_eq!(distinct.map(drop), invalid, "a COUNT(DISTINCT) folds");
    let count = Schema::new(&[KeyKind::Int], vec![spec(AggKind::Count, Agg::Count)]).unwrap();
    let column = count.with_proofs(proofs(vec![8], vec![true]));
    assert_eq!(
        column.map(drop),
        invalid,
        "folded, a COUNT(DISTINCT) is a COUNT"
    );
}

/// A key's values folded in order, as a scan folds its columns: each segment's mask, then its
/// numeric words, NULL as 0. With its group's fold, stopped after the first segment.
fn folded(s: &Schema, parts: &[Part]) -> (u64, u64) {
    let segment = |mut fold: key::Fold, range: Range<usize>| {
        if range.is_empty() {
            return fold;
        }
        let nulls = range.clone().map(|p| matches!(parts[p], Part::Null));
        let mask = nulls
            .rev()
            .fold(0, |mask, null| mask << 1 | u64::from(null));
        fold = fold.word(mask);
        for p in range {
            fold = match parts[p] {
                Part::Null => fold.word(0),
                Part::Int(v) => fold.word(v as u64),
                Part::Float(v) => fold.word(agg::canonical(v).to_bits()),
                Part::Bytes(b) => fold.string(b),
            };
        }
        fold
    };
    let [(_, group), (_, value)] = s.segments();
    let after_group = segment(key::Fold::START, group);
    (segment(after_group, value).finish(), after_group.finish())
}

#[test]
fn a_key_hashes_alike_in_every_form() {
    let count = spec(AggKind::CountStar, Agg::Count);
    let distinct = spec(AggKind::CountDistinct, Agg::Count);
    // (INT32 nullable, float, INT8) as groups, then as a pair's group with an INT64 value
    // that may be NULL.
    let groups = Schema::new(&[KeyKind::Int, KeyKind::Float, KeyKind::Int], vec![count]).unwrap();
    let pairs = Schema::new(
        &[KeyKind::Int, KeyKind::Float, KeyKind::Int, KeyKind::Int],
        vec![count, distinct],
    )
    .unwrap();
    let schemas = [
        groups.with_proofs(Proofs {
            key_widths: vec![4, 8, 1],
            nullable_keys: 0b001,
            counts_rows: vec![true],
        }),
        pairs.with_proofs(Proofs {
            key_widths: vec![4, 8, 1, 8],
            nullable_keys: 0b1001,
            counts_rows: vec![true, false],
        }),
    ];
    let floats = [
        0.0,
        -0.0,
        1.5,
        -2.25,
        f64::NAN,
        -f64::NAN,
        f64::MAX,
        f64::MIN_POSITIVE,
    ];
    let mut rng = crate::testutil::Rng::new(41);
    for s in schemas.map(Result::unwrap) {
        let Packing::Fixed(fixed) = s.packing() else {
            panic!("numeric keys pack")
        };
        let (mut key, mut packed) = (vec![0; s.max_key_bytes()], [0; MAX_FIXED]);
        for _ in 0..2000 {
            let x = rng.next();
            let mut parts = vec![
                Part::Int(i64::from(x as i32)),
                Part::Float(floats[(x >> 32) as usize % floats.len()]),
                Part::Int(i64::from((x >> 40) as i8)),
                Part::Int(rng.next() as i64),
            ];
            parts.truncate(s.key_parts());
            for p in [0, 3].into_iter().filter(|&p| p < s.key_parts()) {
                if (x >> (48 + p)).is_multiple_of(4) {
                    parts[p] = Part::Null;
                }
            }
            let len = put_key(&s, &parts, &mut key).unwrap();
            let canonical = &key[..len];
            fixed.pack(canonical, &mut packed).unwrap();
            let packed = &packed[..fixed.key_len()];
            let (hash, group) = folded(&s, &parts);
            assert_eq!(canonical_key_hash(&s, canonical), hash, "{parts:?}");
            assert_eq!(key_hash(&s, packed), hash, "{parts:?}");
            assert_eq!(
                fold(&s, &CANONICAL, canonical, 1).finish(),
                group,
                "{parts:?}"
            );
            assert_eq!(group_hash(&s, packed), group, "{parts:?}");
            if s.pairs() {
                // The group's own key, in the schema its pairs fold into.
                let out = s.output();
                let group_len = s.pair_value_at(canonical).unwrap();
                let own = canonical_key_hash(out, &canonical[..group_len]);
                assert_eq!(own, group, "{parts:?}");
                let Packing::Fixed(out_fixed) = out.packing() else {
                    panic!("numeric keys pack")
                };
                let own_packed = key_hash(out, &packed[..out_fixed.key_len()]);
                assert_eq!(own_packed, group, "{parts:?}");
                // The pair's packed group part is its group's key as the output packs it,
                // which is how a folded group is held.
                let present = !matches!(parts[3], Part::Null);
                let at = out_fixed.key_len();
                assert_eq!(s.pair_group(packed), Some((at, present)), "{parts:?}");
                let mut own_key = [0; MAX_FIXED];
                out_fixed
                    .pack(&canonical[..group_len], &mut own_key)
                    .unwrap();
                assert_eq!(&packed[..at], &own_key[..at], "{parts:?}");
            }
        }
    }
}

#[test]
fn keys_hash_apart_by_their_nulls_and_strings_and_alike_by_canonical_floats() {
    let count = spec(AggKind::CountStar, Agg::Count);
    let hash = |s: &Schema, parts: &[Part]| {
        let mut key = vec![0; s.max_key_bytes()];
        let len = put_key(s, parts, &mut key).unwrap();
        canonical_key_hash(s, &key[..len])
    };
    let ints = Schema::new(&[KeyKind::Int; 2], vec![count]).unwrap();
    let null = hash(&ints, &[Part::Null, Part::Int(7)]);
    assert_ne!(null, hash(&ints, &[Part::Int(0), Part::Int(7)]), "NULL, 0");
    assert_ne!(
        null,
        hash(&ints, &[Part::Int(7), Part::Null]),
        "parts swapped"
    );
    let strings = Schema::new(&[KeyKind::String; 2], vec![count]).unwrap();
    let pair = |a: Part, b: Part| hash(&strings, &[a, b]);
    let (empty, null) = (Part::Bytes(b""), Part::Null);
    assert_ne!(
        pair(empty, empty),
        pair(null, empty),
        "NULL, the empty string"
    );
    assert_ne!(
        pair(Part::Bytes(b"ab"), Part::Bytes(b"c")),
        pair(Part::Bytes(b"a"), Part::Bytes(b"bc")),
        "a string's bytes moved to the next"
    );
    let floats = Schema::new(&[KeyKind::Float], vec![count]).unwrap();
    let float = |v: f64| hash(&floats, &[Part::Float(v)]);
    assert_eq!(float(0.0), float(-0.0));
    assert_eq!(float(f64::NAN), float(-f64::NAN));
    assert_ne!(float(1.0), float(-1.0));
}
