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

/// A flag's byte is 0 or 1, whatever follows it: nothing, a value only where it is set, or a
/// value either way. Any other byte is a damaged program, not a flag that is set.
#[test]
fn a_flag_of_another_byte_is_refused() {
    fn refuses<T: std::fmt::Debug>(
        what: &'static str,
        wire: Vec<u8>,
        at: usize,
        read: fn(&mut Cursor<'_>) -> Result<T, Malformed>,
    ) {
        let mut damaged = wire.clone();
        assert_eq!(std::mem::replace(&mut damaged[at], 2), 1);
        assert!(read(&mut Cursor::new(&wire)).is_ok());
        let error = read(&mut Cursor::new(&damaged)).unwrap_err();
        assert_eq!(error, Malformed::UnknownTag { what, tag: 2 });
    }
    let mut key = Vec::new();
    let target = SortTarget::Column(4);
    let order = KeyOrder::DESCENDING;
    encode_sort_key(&SortKey { target, order }, &mut key);
    refuses("sort order's flag", key, 5, decode_sort_key);
    let mut sum = Vec::new();
    let agg = AggExpr {
        kind: AggKind::Sum,
        column: Some(4),
        offset: 0,
    };
    encode_agg(&agg, &mut sum);
    refuses("option's flag", sum, 1, decode_agg);
    let mut frame = Vec::new();
    let (start, end) = (Some(-1), None);
    encode_frame(Frame::Rows { start, end }, &mut frame);
    refuses("frame bound's flag", frame, 1, decode_frame);
}
