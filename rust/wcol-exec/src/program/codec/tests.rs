use super::*;

#[test]
fn varints_round_trip_at_the_edges() {
    let mut out = Vec::new();
    let unsigned = [
        0,
        1,
        127,
        128,
        16_383,
        16_384,
        u64::from(u32::MAX),
        u64::MAX,
    ];
    let signed = [0, -1, 1, -64, 64, i64::MIN, i64::MAX];
    unsigned.iter().for_each(|v| push_var(&mut out, *v));
    signed.iter().for_each(|v| push_var_signed(&mut out, *v));
    let mut cur = out.as_slice();
    assert!(unsigned.iter().all(|v| read_var(&mut cur) == Ok(*v)));
    assert!(signed.iter().all(|v| read_var_signed(&mut cur) == Ok(*v)));
    assert!(cur.is_empty());
    assert_eq!(
        read_var(&mut [0x80u8].as_slice()),
        Err(LogicalWireError::UnexpectedEnd)
    );
}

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
        let mut cur = wire.as_slice();
        decode_predicate(&mut cur).map(|predicate| (predicate, cur.len()))
    };
    for depth in [1, MAX_OR_DEPTH] {
        assert_eq!(read(depth), Ok((nested(depth), 0)));
    }
    assert_eq!(read(MAX_OR_DEPTH + 1), Err(LogicalWireError::TooDeep));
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
        let mut cur = wire.as_slice();
        assert_eq!(decode_predicate(&mut cur), Ok(predicate));
        assert!(cur.is_empty());
    }
}

#[test]
fn a_list_count_beyond_the_input_is_rejected_before_allocating() {
    let mut wire = u32::MAX.to_le_bytes().to_vec();
    wire.extend_from_slice(&[0; 8]);
    assert_eq!(
        read_list(&mut &wire[..], read_u32),
        Err(LogicalWireError::UnexpectedEnd)
    );
    assert!(PlanCursor::new(&wire).list(PlanCursor::u32).is_err());
    assert!(PlanCursor::new(&wire).catalog().is_err());
}

#[test]
fn a_list_reads_its_items() {
    let mut wire = Vec::new();
    push_u32(&mut wire, 2);
    push_u32(&mut wire, 7);
    push_u32(&mut wire, 9);
    assert_eq!(read_list(&mut &wire[..], read_u32), Ok(vec![7, 9]));
}

/// A fixed-width read of fewer bytes than its width fails and leaves them where they were.
#[test]
fn a_fixed_width_read_cut_short_takes_nothing() {
    let end = LogicalWireError::UnexpectedEnd;
    let wire = [1, 2, 3, 4, 5, 6, 7, 8, 9];
    let mut cur = &wire[..];
    assert_eq!(read_u64(&mut cur), Ok(0x0807_0605_0403_0201));
    assert_eq!((read_u32(&mut cur), cur), (Err(end), &[9][..]));
    assert_eq!((read_u64(&mut cur), cur), (Err(end), &[9][..]));
    assert_eq!(take::<2>(&mut cur), None);
    assert_eq!((take(&mut cur), cur), (Some([9]), &[][..]));
    for tag in [1, 2] {
        let mut literal = vec![tag];
        literal.extend_from_slice(&7u64.to_le_bytes());
        let whole = match tag {
            1 => Literal::Int(7),
            _ => Literal::Float(7),
        };
        assert_eq!(decode_literal(&mut &literal[..]), Ok(whole));
        let mut cur = &literal[..8];
        assert_eq!(decode_literal(&mut cur), Err(end));
        assert_eq!(cur, &literal[1..8]);
    }
}
