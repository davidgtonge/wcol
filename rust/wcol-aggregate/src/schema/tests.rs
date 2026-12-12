use super::*;
use crate::testutil::spec;
use crate::{ConfigError, Invalid};

#[test]
fn put_key_rejects_parts_that_do_not_fit_the_schema() {
    // GROUP BY (string, int, string).
    let s = Schema::new(3, 0, 0b101, vec![spec(0, Agg::Count)]).unwrap();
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
    let f = Schema::new(1, 0b1, 0, vec![spec(0, Agg::Count)]).unwrap();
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
    let count = spec(0, Agg::Count);
    assert!(Schema::new(0, 0, 0, vec![]).is_err());
    assert!(Schema::new(1, 0b10, 0, vec![count]).is_err());
    assert!(Schema::new(1, 0, 0b10, vec![count]).is_err());
    assert!(Schema::new(2, 0b10, 0b10, vec![count]).is_err());
    assert!(Schema::new(1, 0, 0, vec![AggSpec { kind: 2, ..count }]).is_err());
    assert!(Schema::new(33, 0, 0, vec![count]).is_err());
    let state = Err(ConfigError::Invalid(Invalid::AggregateState));
    assert_eq!(
        Schema::new(1, 0, 0, vec![spec(6, Agg::Count)]).map(drop),
        state
    );
    assert_eq!(
        Schema::new(1, 0, 0, vec![spec(2, Agg::Sketch)]).map(drop),
        state
    );
}

#[test]
fn read_key_gives_back_what_put_key_wrote() {
    // GROUP BY (string, int, float), and pairs whose value is a float.
    let groups = Schema::new(3, 0b100, 0b001, vec![spec(0, Agg::Count)]).unwrap();
    let pairs = Schema::new(3, 0b100, 0b001, vec![spec(COUNT_DISTINCT, Agg::Count)]).unwrap();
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
    let s = Schema::new(1, 1, 0, vec![spec(0, Agg::Count)]).unwrap();
    let mut key = vec![0; s.max_key_bytes()];
    let len = put_key(&s, &[Part::Float(-0.0)], &mut key).unwrap();
    let back: Vec<_> = read_key(&s, &key[..len]).collect();
    assert_eq!(back, [Part::Float(0.0)]);
    assert!(matches!(back[0], Part::Float(v) if v.is_sign_positive()));
}

#[test]
fn proofs_that_do_not_fit_their_schema_are_rejected() {
    // GROUP BY (int, float): COUNT(*), SUM.
    let s = || Schema::new(2, 0b10, 0, vec![spec(0, Agg::Count), spec(2, Agg::SumInt)]).unwrap();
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
    let pairs = Schema::new(2, 0, 0, vec![spec(COUNT_DISTINCT, Agg::Count)]).unwrap();
    let distinct = pairs.with_proofs(proofs(vec![8, 8], vec![true]));
    assert_eq!(distinct.map(drop), invalid, "a COUNT(DISTINCT) folds");
    let count = Schema::new(1, 0, 0, vec![spec(1, Agg::Count)]).unwrap();
    let column = count.with_proofs(proofs(vec![8], vec![true]));
    assert_eq!(
        column.map(drop),
        invalid,
        "folded, a COUNT(DISTINCT) is a COUNT"
    );
}
