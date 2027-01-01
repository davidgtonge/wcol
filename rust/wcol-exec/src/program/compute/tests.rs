use wcol_predicate::{CmpOp, Literal};

use super::*;
use crate::program::Cursor;

/// Expressions cross the wire whole, and a cut one does not decode.
#[test]
fn expressions_round_trip() {
    let exprs = [
        ColumnExpr::Constant(Value::Int(-3)),
        ColumnExpr::Constant(Value::Text("a'b".into())),
        ColumnExpr::Constant(Value::Float((-0.5f64).to_bits())),
        ColumnExpr::CharLength { text: 3 },
        ColumnExpr::Fingerprint { text: 3 },
        ColumnExpr::Printed {
            column: 3,
            print: PrintedTime::Date,
        },
        ColumnExpr::Printed {
            column: 300,
            print: PrintedTime::Timestamp {
                unit: TimeUnit::Nanos,
                utc: true,
            },
        },
        ColumnExpr::FingerprintHigh { low: 4 },
        ColumnExpr::DatePart {
            column: 3,
            field: DateField::Second,
            ticks: Ticks::Of(TimeUnit::Nanos),
        },
        ColumnExpr::DateTrunc {
            column: 3,
            field: DateField::Month,
            ticks: Ticks::Days,
        },
        ColumnExpr::DateSub {
            field: DateField::Millisecond,
            from: 3,
            to: 300,
            ticks: [Ticks::Days, Ticks::Of(TimeUnit::Micros)],
        },
        ColumnExpr::Round {
            column: 3,
            places: -2,
        },
        ColumnExpr::AddDays {
            column: 3,
            days: 300,
        },
        ColumnExpr::Like {
            text: 3,
            pattern: 300,
        },
        ColumnExpr::Strftime {
            column: 3,
            ticks: Ticks::Of(TimeUnit::Millis),
            format: "%Y é".into(),
        },
        ColumnExpr::AddInterval {
            column: 3,
            ticks: Ticks::Days,
            unit: TimeUnit::Micros,
            months: -14,
            add: i64::MIN,
        },
        ColumnExpr::MapText {
            text: 3,
            map: TextMap::RegexpReplace {
                pattern: r"^https?://([^/]+)/.*$".into(),
                replacement: r"\1".into(),
                matches: Matches::All,
            },
        },
        ColumnExpr::MapText {
            text: 9,
            map: TextMap::Replace {
                from: "a".into(),
                to: String::new(),
            },
        },
        ColumnExpr::MapText {
            text: 9,
            map: TextMap::Substring {
                start: 2,
                length: Some(0),
            },
        },
        ColumnExpr::MapText {
            text: 9,
            map: TextMap::Substring {
                start: 1,
                length: None,
            },
        },
        ColumnExpr::MapText {
            text: 9,
            map: TextMap::Upper,
        },
        ColumnExpr::MapText {
            text: 3,
            map: TextMap::Md5,
        },
        ColumnExpr::MapText {
            text: 9,
            map: TextMap::Trim {
                ends: Ends::End,
                of: "\t é".into(),
            },
        },
        ColumnExpr::Case {
            branches: vec![
                Branch {
                    when: vec![Predicate::Compare {
                        column: 1,
                        op: CmpOp::Eq,
                        value: Literal::Int(0),
                    }],
                    then: 3,
                },
                Branch {
                    when: Vec::new(),
                    then: 4,
                },
            ],
            otherwise: Some(5),
            of: Type::Text,
        },
        ColumnExpr::Case {
            branches: Vec::new(),
            otherwise: None,
            of: Type::Int,
        },
        ColumnExpr::Arith {
            op: ArithOp::Rem,
            left: 3,
            right: 300,
            of: Type::Float,
        },
        ColumnExpr::Cast {
            column: 4,
            to: CastTo::Float,
        },
        ColumnExpr::Cast {
            column: 4,
            to: CastTo::Digits(18),
        },
        ColumnExpr::Cast {
            column: 4,
            to: CastTo::TryDigits(0),
        },
        ColumnExpr::Cast {
            column: 4,
            to: CastTo::Shortened(3),
        },
        ColumnExpr::Day {
            column: 4,
            unit: TimeUnit::Micros,
        },
        ColumnExpr::Math {
            column: 5,
            f: MathFn::Floor,
        },
        ColumnExpr::Math {
            column: 5,
            f: MathFn::Exp,
        },
        ColumnExpr::Arith {
            op: ArithOp::Pow,
            left: 5,
            right: 6,
            of: Type::Float,
        },
        ColumnExpr::Compare {
            op: CmpOp::GtEq,
            left: 5,
            right: 6,
        },
        ColumnExpr::MapText {
            text: 2,
            map: TextMap::Affix {
                before: "a:".into(),
                after: String::new(),
            },
        },
        ColumnExpr::MapText {
            text: 2,
            map: TextMap::SplitPart {
                separator: "/".into(),
                part: -2,
            },
        },
        ColumnExpr::Concat {
            parts: vec![2, 300, 2],
        },
    ];
    for (id, expr) in (7..).zip(exprs) {
        let computed = Computed { id, expr };
        let mut wire = Vec::new();
        encode_computed(&computed, &mut wire);
        let mut cur = Cursor::new(&wire);
        assert_eq!(decode_computed(&mut cur).unwrap(), computed);
        assert!(cur.exhausted());
        assert!(decode_computed(&mut Cursor::new(&wire[..wire.len() - 1])).is_err());
    }
}

/// A day is written as a cast to a DATE, as it was when it was one.
#[test]
fn a_day_is_a_cast_on_the_wire() {
    let wire = |expr| {
        let mut wire = Vec::new();
        encode_computed(&Computed { id: 7, expr }, &mut wire);
        wire
    };
    let units = [
        TimeUnit::Seconds,
        TimeUnit::Millis,
        TimeUnit::Micros,
        TimeUnit::Nanos,
    ];
    for (tag, unit) in (3..).zip(units) {
        assert_eq!(wire(ColumnExpr::Day { column: 4, unit }), [7, 9, 4, tag]);
    }
    let casts = [
        (CastTo::Int32, 0),
        (CastTo::Float, 2),
        (CastTo::TryInt32, 7),
        (CastTo::TryFloat, 9),
    ];
    for (to, tag) in casts {
        assert_eq!(wire(ColumnExpr::Cast { column: 4, to }), [7, 9, 4, tag]);
    }
    // One of an integer's digits is followed by how many.
    let casts = [
        (CastTo::Digits(18), [10, 18]),
        (CastTo::TryDigits(0), [11, 0]),
        (CastTo::Shortened(3), [12, 3]),
    ];
    for (to, [tag, digits]) in casts {
        let wired = wire(ColumnExpr::Cast { column: 4, to });
        assert_eq!(wired, [7, 9, 4, tag, digits]);
    }
    // 10^19 is past 64 bits.
    let past = [7, 9, 4, 10, 19];
    assert!(decode_computed(&mut Cursor::new(&past)).is_err());
}
