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
    let agg = AggExpr::of(AggKind::Sum, 4);
    encode_agg(&agg, &mut sum);
    refuses("option's flag", sum, 1, decode_agg);
    let mut frame = Vec::new();
    let (start, end) = (Some(-1), None);
    encode_frame(Frame::Rows { start, end }, &mut frame);
    refuses("frame bound's flag", frame, 1, decode_frame);
}

/// The bytes of an aggregate of each kind: another build may read them.
#[test]
fn an_aggregate_s_bytes_are_these() {
    let of = |kind, offset| AggExpr::Of {
        kind,
        column: 0x0405,
        offset,
    };
    let aggregates = [
        (AggExpr::CountStar, vec![1, 0, 0]),
        (of(AggKind::Count, 0), vec![2, 1, 5, 4, 0, 0, 0]),
        (of(AggKind::Sum, 3), vec![3, 1, 5, 4, 0, 0, 3]),
        (of(AggKind::Avg, 0), vec![4, 1, 5, 4, 0, 0, 0]),
        (of(AggKind::Min, -1), vec![5, 1, 5, 4, 0, 0, 255]),
        (of(AggKind::Max, 0), vec![6, 1, 5, 4, 0, 0, 0]),
        (of(AggKind::CountDistinct, 0), vec![7, 1, 5, 4, 0, 0, 0]),
        (of(AggKind::ApproxDistinct, 0), vec![8, 1, 5, 4, 0, 0, 0]),
        (of(AggKind::VarPop, 0), vec![9, 1, 5, 4, 0, 0, 0]),
        (of(AggKind::VarSamp, 0), vec![10, 1, 5, 4, 0, 0, 0]),
    ];
    for (aggregate, wire) in aggregates {
        let mut out = Vec::new();
        encode_agg(&aggregate, &mut out);
        assert_eq!(out, wire, "{aggregate:?}");
        assert_eq!(decode_agg(&mut Cursor::new(&wire)), Ok(aggregate));
    }
}

/// Only COUNT(*) is of no column, and nothing is added to it.
#[test]
fn an_aggregate_whose_kind_and_column_disagree_is_refused() {
    for wire in [
        // COUNT(*) of column 5, and plus 3; a SUM and a COUNT(DISTINCT) of no column.
        vec![1, 1, 5, 0, 0, 0, 0],
        vec![1, 0, 3],
        vec![3, 0, 0],
        vec![7, 0, 0],
    ] {
        assert_eq!(
            decode_agg(&mut Cursor::new(&wire)),
            Err(Malformed::Invalid(
                "COUNT(*) of a column or constant, or another aggregate of no column"
            )),
            "{wire:?}"
        );
    }
}

/// A window of `function` in hex: column 9, partitioned by column 2, ordered by column 1
/// descending; `limit` its last bytes.
fn window_wire(function: &str, limit: &str) -> Vec<u8> {
    let wire = format!("09000000{function}01000000020000000100000001010000000100{limit}");
    (0..wire.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&wire[at..at + 2], 16).unwrap())
        .collect()
}

const NO_LIMIT: &str = "000000000000000000";
const THREE: &str = "010300000000000000";

/// The bytes of a window of each function: another build may read them.
#[test]
fn a_window_s_bytes_are_these() {
    use WindowAggregate::{Avg, Count, CountStar, Sum};
    let rank = |rank, at_most| WindowFunction::Rank { rank, at_most };
    let over = |frame| move |of| WindowFunction::Aggregate { of, frame };
    let peers = over(Frame::Peers);
    let two_back = over(Frame::Rows {
        start: Some(-2),
        end: None,
    });
    let shift = |by, default| WindowFunction::Shift {
        column: 6,
        by,
        default,
    };
    let ntile = WindowFunction::Ntile {
        buckets: NonZeroU64::new(4).unwrap(),
    };
    let pick = |row| WindowFunction::Pick {
        column: 6,
        row,
        frame: Frame::Peers,
    };
    let limited = [
        (rank(Rank::RowNumber, Some(3)), "01", THREE),
        (
            rank(Rank::DenseRank, Some(u64::MAX)),
            "03",
            "01ffffffffffffffff",
        ),
    ];
    let unlimited = [
        (rank(Rank::Rank, None), "02"),
        (WindowFunction::PercentRank, "07"),
        (WindowFunction::CumeDist, "08"),
        (ntile, "090400000000000000"),
        (peers(CountStar), "0401000000000002"),
        (peers(Count(6)), "0402010600000002"),
        (
            two_back(Sum(6)),
            "0403010600000004\
             01feffffffffffffff000000000000000000",
        ),
        (
            two_back(Avg {
                column: 6,
                scale: 0,
            }),
            "0404010600000004\
             01feffffffffffffff000000000000000000",
        ),
        (
            two_back(Avg {
                column: 6,
                scale: 2,
            }),
            "0a04010600000004\
             01feffffffffffffff00000000000000000002",
        ),
        (shift(-1, Some(7)), "0506000000ffffffffffffffff0107000000"),
        (shift(1, None), "050600000001000000000000000000000000"),
        (pick(Pick::First), "06060000000102"),
        (pick(Pick::Last), "06060000000202"),
        (pick(Pick::Least), "06060000000302"),
        (pick(Pick::Greatest), "06060000000402"),
        (pick(Pick::FirstPresent), "06060000000502"),
        (pick(Pick::LastPresent), "06060000000602"),
    ]
    .map(|(function, wire)| (function, wire, NO_LIMIT));
    for (function, wire, limit) in limited.into_iter().chain(unlimited) {
        let window = Window {
            column: 9,
            function,
            partition: vec![2],
            order: vec![SortKey {
                target: SortTarget::Column(1),
                order: KeyOrder::DESCENDING,
            }],
        };
        let wire = window_wire(wire, limit);
        let mut encoded = Vec::new();
        encode_window(&window, &mut encoded);
        assert_eq!(encoded, wire, "{function:?}");
        assert_eq!(decode_window(&mut Cursor::new(&wire)), Ok(window));
    }
}

/// Bytes that say what no window does are refused as they are read: a limit on another window
/// than a rank, whose rows it would drop by their counts, and an aggregate no window has.
#[test]
fn what_no_window_does_is_refused() {
    let limited = Malformed::Invalid("a limit on a window that is not a rank");
    let aggregate = Malformed::Invalid("an aggregate no window has");
    for (wire, limit, why) in [
        // COUNT(*), COUNT, SUM and NTILE.
        ("0401000000000002", THREE, limited),
        ("0402010600000002", THREE, limited),
        ("0403010600000002", THREE, limited),
        ("090400000000000000", THREE, limited),
        // COUNT(*) of a column, SUM of none, and MIN.
        ("0401010600000002", NO_LIMIT, aggregate),
        ("0403000000000002", NO_LIMIT, aggregate),
        ("0405010600000002", NO_LIMIT, aggregate),
    ] {
        let wire = window_wire(wire, limit);
        assert_eq!(decode_window(&mut Cursor::new(&wire)), Err(why));
    }
}
