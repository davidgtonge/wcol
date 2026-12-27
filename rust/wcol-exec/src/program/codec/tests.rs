use super::*;

/// ORs nest in a program as deep as its reader takes them, and no deeper.
#[test]
fn ors_round_trip_as_deep_as_a_program_may_nest_them() {
    let null = |column| Predicate::IsNull {
        column,
        negated: false,
    };
    let nested = |depth| {
        (0..depth).fold(null(0), |inner, _| {
            Predicate::Or(vec![vec![inner, null(1)], vec![null(2)]])
        })
    };
    let read = |depth| {
        let mut wire = Vec::new();
        encode_predicate(&nested(depth), &mut wire);
        let mut cur = Cursor::new(&wire);
        let read = decode_predicate(&mut cur)?;
        cur.end().map(|()| read)
    };
    for depth in [1, MAX_OR_DEPTH] {
        assert_eq!(read(depth), Ok(nested(depth)));
    }
    assert_eq!(read(MAX_OR_DEPTH + 1), Err(Malformed::TooDeep));
}

/// A regular expression and LIKE share a layout under their own tags, each read back as
/// itself.
#[test]
fn a_regex_and_a_like_round_trip_as_themselves() {
    let like = |negated| Predicate::Like {
        column: 3,
        pattern: "%é%".into(),
        negated,
    };
    let regex = |negated| Predicate::Regex {
        column: 3,
        pattern: "(?i)^(?:é+)$".into(),
        negated,
    };
    for predicate in [like(false), like(true), regex(false), regex(true)] {
        let mut wire = Vec::new();
        encode_predicate(&predicate, &mut wire);
        let mut cur = Cursor::new(&wire);
        assert_eq!(decode_predicate(&mut cur), Ok(predicate));
        assert!(cur.exhausted());
    }
}
