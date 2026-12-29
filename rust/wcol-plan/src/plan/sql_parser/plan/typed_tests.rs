//! Columns of a logical type WCOL prints its own way: literals in their units, results printed
//! as they are, and what no function or sum takes.

use super::*;
use crate::plan::sql_parser::parse_query;
use wcol_data::catalog::TimeUnit;
use wcol_exec::program::compute::{
    Branch, CastTo, ColumnExpr, DateField, PrintedTime, Ticks, Type, Value,
};
use wcol_predicate::Literal;

const TIME: Print = Print::Time {
    unit: TimeUnit::Millis,
    utc: false,
};

const DEC: u32 = 0;
const D: u32 = 1;
const T: u32 = 2;
const TS: u32 = 3;
const TZ: u32 = 4;
const N: u32 = 6;

const TIMESTAMP: Print = Print::Timestamp {
    unit: TimeUnit::Micros,
    utc: false,
};

/// A DECIMAL(18, 2), a DATE, a TIME in milliseconds, a local TIMESTAMP in microseconds, an
/// instant in milliseconds, a UUID and a plain integer.
fn columns() -> Vec<Column<'static>> {
    let column = |name, kind, print| Column {
        name,
        kind,
        numbers: (kind == ColumnKind::Number).then_some(Numbers::Int64),
        print,
        side: None,
        read: true,
    };
    let number = ColumnKind::Number;
    vec![
        column("dec", number, Print::Decimal { scale: 2 }),
        column("d", number, Print::Date),
        column("t", number, TIME),
        column("ts", number, TIMESTAMP),
        column(
            "tz",
            number,
            Print::Timestamp {
                unit: TimeUnit::Millis,
                utc: true,
            },
        ),
        column("u", ColumnKind::Text, Print::Uuid),
        column("n", number, Print::Plain),
    ]
}

fn plan(sql: &str) -> Result<(WcolLogicalPlan, Vec<OutputItem>), PlanError> {
    plan_query(&parse_query(sql).unwrap(), &columns())
}

/// The one comparison `filter` plans to.
fn compare(filter: &str) -> Result<(u32, CmpOp, Literal), PlanError> {
    let (plan, _) = plan(&format!("SELECT COUNT(*) FROM t WHERE {filter}"))?;
    match &plan.filter[..] {
        [Predicate::Compare { column, op, value }] => Ok((*column, *op, value.clone())),
        other => panic!("{filter}: {other:?}"),
    }
}

/// A literal of a type compares as the text it holds, with a column that holds it; a DATE is
/// its midnight beside a TIMESTAMP.
#[test]
fn a_typed_literal_compares_as_its_time() {
    use CmpOp::{Eq, Gt, GtEq, Lt, LtEq};
    let int = Literal::Int;
    const SECOND: i64 = 1_000_000;
    for (filter, expected) in [
        (
            "ts >= TIMESTAMP '1970-01-01 00:00:01'",
            (TS, GtEq, int(SECOND)),
        ),
        (
            "ts < CAST('1970-01-02' AS TIMESTAMP)",
            (TS, Lt, int(86_400 * SECOND)),
        ),
        (
            "tz = TIMESTAMPTZ '1970-01-01 01:00:00+01'",
            (TZ, Eq, int(0)),
        ),
        ("d <= TIMESTAMP '1970-01-02 00:00:00'", (D, LtEq, int(1))),
        ("d < TIMESTAMP '1970-01-02 00:00:00.5'", (D, LtEq, int(1))),
        ("d > TIMESTAMP '1969-12-31 12:00:00'", (D, Gt, int(-1))),
        // A TIMESTAMPTZ the query writes is taken in UTC.
        (
            "ts > TIMESTAMPTZ '1970-01-01 01:00:00+02'",
            (TS, Gt, int(-3_600 * SECOND)),
        ),
        ("d > TIMESTAMPTZ '1970-01-01 01:00:00+02'", (D, Gt, int(-1))),
        (
            "d = CAST(TIMESTAMPTZ '1970-01-01 01:00:00+02' AS DATE)",
            (D, Eq, int(-1)),
        ),
        (
            "ts = CAST(TIMESTAMPTZ '1970-01-01 01:00:00+01' AS TIMESTAMP)",
            (TS, Eq, int(0)),
        ),
    ] {
        assert_eq!(compare(filter), Ok(expected), "{filter}");
    }
    for filter in [
        "tz > TIMESTAMP '1970-01-01 00:00:00'",
        "tz > CAST(TIMESTAMPTZ '1970-01-01 00:00:00' AS TIMESTAMP)",
        "tz > DATE '1970-01-01'",
        "n > TIMESTAMP '1970-01-01 00:00:00'",
        "ts > TIMESTAMP '1970-01-32 00:00:00'",
        "ts > TRUE",
        "ts",
    ] {
        assert!(compare(filter).is_err(), "{filter}");
    }
}

/// A literal compares as the integer it is in the column's units; one between two integers as
/// the rows on its side of it; one past `i64` as every row or none.
#[test]
fn a_literal_compares_in_its_columns_units() {
    use CmpOp::{Eq, Gt, GtEq, Lt, LtEq};
    let int = Literal::Int;
    let (all, none) = ((LtEq, int(i64::MAX)), (Gt, int(i64::MAX)));
    let cases = [
        ("dec = 1.15", (DEC, Eq, int(115))),
        ("d = DATE '2020-01-02'", (D, Eq, int(18263))),
        ("'2020-01-02 03:04:05'::DATE <= d", (D, GtEq, int(18263))),
        (
            "ts < CAST('1970-01-02' AS DATE)",
            (TS, Lt, int(86_400_000_000)),
        ),
        ("n = DATE '1970-01-02'", (N, Eq, int(1))),
        ("dec > 2", (DEC, Gt, int(200))),
        ("dec < -0.5e1", (DEC, Lt, int(-500))),
        ("dec > 1.155", (DEC, Gt, int(115))),
        ("dec >= 1.155", (DEC, Gt, int(115))),
        ("dec < 1.155", (DEC, LtEq, int(115))),
        ("dec <= -1.155", (DEC, LtEq, int(-116))),
        ("1.155 < dec", (DEC, Gt, int(115))),
        ("dec = 1.155", (DEC, none.0, none.1.clone())),
        ("dec <> 1.155", (DEC, all.0, all.1.clone())),
        ("dec < 1e30", (DEC, all.0, all.1.clone())),
        ("dec >= -1e30", (DEC, all.0, all.1.clone())),
        ("dec = 1e30", (DEC, none.0, none.1.clone())),
        ("dec = 0.000", (DEC, Eq, int(0))),
        ("d = '2020-01-02'", (D, Eq, int(18263))),
        ("d < '1969-12-31'", (D, Lt, int(-1))),
        ("t = '00:00:01.5'", (T, Eq, int(1500))),
        ("t > '00:00:01.0015'", (T, Gt, int(1001))),
        ("t = '00:00:01.0015'", (T, none.0, none.1.clone())),
        ("t <= '24:00:00'", (T, LtEq, int(86_400_000))),
        ("ts >= '1970-01-01'", (TS, GtEq, int(0))),
        ("ts > '1970-01-01 00:00:01.5'", (TS, Gt, int(1_500_000))),
        (
            "ts < '1969-12-31T23:59:59.0000019'",
            (TS, Lt, int(-999_999)),
        ),
        ("tz < '1970-01-01 01:00:00+01'", (TZ, Lt, int(0))),
        ("tz = '1970-01-01 00:00:00.25Z'", (TZ, Eq, int(250))),
        (
            "tz >= '1970-01-01 00:00:00-00:30'",
            (TZ, GtEq, int(1_800_000)),
        ),
        (
            "tz <> '1970-01-01 00:00:00.0005'",
            (TZ, all.0, all.1.clone()),
        ),
    ];
    for (filter, want) in cases {
        assert_eq!(compare(filter), Ok(want), "{filter}");
    }
    let (plan, _) =
        plan("SELECT COUNT(*) FROM t WHERE dec IN (1.15, 1.155, -2) AND d IN ('1970-01-02')")
            .unwrap();
    let ins: Vec<_> = plan
        .filter
        .iter()
        .map(|filter| match filter {
            Predicate::In { values, .. } => values.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(ins, [vec![int(115), int(-200)], vec![int(1)]]);
}

/// A literal not of its column's type is refused, not compared as some other value.
#[test]
fn a_literal_not_of_its_columns_type_is_refused() {
    for filter in [
        "dec > 'x'",
        "dec = '1.5'",
        "d > 5",
        "d = '2020-01-02 00:00:00'",
        "d = 'NaN'",
        "t = '1:00:00'",
        "t = '00:60:00'",
        "t = '00:00:00.'",
        "t = '00:00:00.0000000001'",
        "ts = 5",
        "ts = '2020-01-02 00:00:00+02'",
        "ts = '2020-01-02Z'",
        "tz = '2020-01-02 00:00:00+2'",
    ] {
        assert!(
            matches!(compare(filter), Err(PlanError::LiteralType(_))),
            "{filter}: {:?}",
            compare(filter)
        );
    }
    let refused = PlanError::Unsupported("a UUID column compared with a literal");
    assert_eq!(compare("u = 'abc'"), Err(refused));
}

/// A function, a constant added, a sum of anything but a DECIMAL, a pattern, or an expression
/// over its key or aggregate would take a typed column's stored integer or bytes for its value.
#[test]
fn what_a_typed_value_does_not_mean_is_refused() {
    for sql in [
        "SELECT SUM(d) FROM t",
        "SELECT AVG(ts) FROM t",
        "SELECT MIN(ts + 1) FROM t",
        "SELECT d * 2, COUNT(*) FROM t GROUP BY d * 2",
        "SELECT 1 - d FROM t",
        "SELECT d + d FROM t",
        "SELECT 1 - MAX(d) FROM t",
        "SELECT (MAX(d) + 1) * 2 FROM t",
        "SELECT LENGTH(u), COUNT(*) FROM t GROUP BY LENGTH(u)",
        "SELECT DATE_TRUNC('minute', ts) + 1, COUNT(*) FROM t GROUP BY 1",
        "SELECT COUNT(*) FROM t WHERE u LIKE 'a%'",
        "SELECT COUNT(*) FROM t WHERE u ILIKE 'a%'",
        "SELECT COUNT(*) FROM t WHERE u GLOB 'a*'",
        "SELECT COUNT(*) FROM t WHERE u SIMILAR TO 'a.*'",
        "SELECT COUNT(*) FROM t WHERE NOT regexp_matches(u, 'a')",
        "SELECT COUNT(*) FROM t WHERE n = 1 OR u ~ 'a'",
        "SELECT MAX(d) + MIN(d) FROM t",
        "SELECT MAX(ts) - MIN(ts) FROM t",
        "SELECT d, COUNT(*) FROM t GROUP BY d HAVING d > 3",
        "SELECT n, MAX(d) FROM t GROUP BY n HAVING MAX(d) > 1",
        "SELECT SUM(dec * d) FROM t",
        "SELECT n FROM t GROUP BY n ORDER BY MAX(ts) - MIN(ts)",
    ] {
        assert_eq!(
            plan(sql).err(),
            Some(PlanError::Unsupported(TYPED)),
            "{sql}"
        );
    }
    let of_a_uuid = PlanError::NotNumbers(Box::new(NotNumbers {
        aggregate: "sum(u)".into(),
        value: "u".into(),
        is: "a UUID",
    }));
    assert_eq!(plan("SELECT SUM(u) FROM t").err(), Some(of_a_uuid));
    // A plain column takes them still, and a typed column's count.
    plan("SELECT SUM(n + 1), MIN(n - 1), n + 1 AS k FROM t GROUP BY n + 1").unwrap();
    plan(
        "SELECT n, MAX(n) * 2, COUNT(d) + 1 FROM t GROUP BY n HAVING COUNT(dec) > 1 OR \
         SUM(n) > 2 ORDER BY MAX(d)",
    )
    .unwrap();
}

/// What DuckDB has as an INTEGER moves a DATE, in a row or a group: a whole number of 32 bits, a cast
/// to one, or arithmetic or a CASE of them. Column `n` is a BIGINT.
#[test]
fn an_integer_of_days_moves_a_date() {
    let constant = |value| ColumnExpr::Constant(Value::Int(value));
    let moved = |days| ColumnExpr::AddDays { column: D, days };
    for (value, exprs) in [
        ("d + 7", vec![constant(7), moved(8)]),
        ("7 + d", vec![constant(7), moved(8)]),
        ("d - 7", vec![constant(7), constant(-7), moved(9)]),
    ] {
        let (planned, output) = plan(&format!("SELECT {value} AS v FROM t")).expect(value);
        let computed = planned.computed.into_iter().map(|column| column.expr);
        assert_eq!(
            (output[0].print, computed.collect::<Vec<_>>()),
            (Print::Date, exprs),
            "{value}"
        );
    }
    for value in [
        "d - CAST(n AS INTEGER)",
        "d + CAST(n AS INTEGER) * 2",
        "d + CASE WHEN n > 1 THEN 1 ELSE CAST(n AS INTEGER) END",
        "d - 1 + 2",
        "MAX(d) - 1",
        "7 + MAX(d)",
        "MAX(d) - MIN(CAST(n AS INTEGER))",
        "MAX(d - 1) + 2 - 1",
    ] {
        let (_, output) = plan(&format!("SELECT {value} AS v FROM t")).expect(value);
        assert_eq!(output[0].print, Print::Date, "{value}");
    }
    let (_, output) = plan("SELECT MAX(d) - 1 - MIN(d) AS v FROM t").unwrap();
    assert_eq!(output[0].print, Print::Plain);
    for refused in [
        "d + n",
        "d - n * 2",
        "d + 2147483648",
        "d + 1.5",
        "MAX(d) - MAX(n)",
        "MAX(d) - COUNT(*)",
        "MAX(d) - SUM(CAST(n AS INTEGER))",
        "MAX(d) - 0.5",
    ] {
        assert_eq!(
            plan(&format!("SELECT {refused} AS v FROM t")).err(),
            Some(PlanError::Unsupported(day::DAYS)),
            "{refused}"
        );
    }
}

/// EXTRACT gives a date's or time's field as an integer, and DATE_TRUNC its start as a
/// TIMESTAMP of the same unit, or of microseconds of a DATE; of a TIME or a plain integer they are
/// refused, but the minute of integer seconds, as ClickBench reads them.
#[test]
fn dates_and_times_give_their_fields_and_starts() {
    let (planned, output) = plan(
        "SELECT EXTRACT(HOUR FROM ts) AS h, DATE_TRUNC('day', d) AS day, \
         MIN(DATE_TRUNC('month', ts)), COUNT(*) FROM t GROUP BY h, day",
    )
    .unwrap();
    let micros = Ticks::Of(TimeUnit::Micros);
    let exprs: Vec<_> = planned.computed.iter().map(|c| c.expr.clone()).collect();
    assert_eq!(
        exprs,
        [
            ColumnExpr::DatePart {
                column: TS,
                field: DateField::Hour,
                ticks: micros,
            },
            ColumnExpr::DateTrunc {
                column: D,
                field: DateField::Day,
                ticks: Ticks::Days,
            },
            ColumnExpr::AddInterval {
                column: 9,
                ticks: Ticks::Of(TimeUnit::Seconds),
                unit: TimeUnit::Micros,
                months: 0,
                add: 0,
            },
            ColumnExpr::DateTrunc {
                column: TS,
                field: DateField::Month,
                ticks: micros,
            },
        ]
    );
    let prints: Vec<_> = output.iter().map(|item| item.print).collect();
    let timestamp = |unit| Print::Timestamp { unit, utc: false };
    assert_eq!(
        prints,
        [
            Print::Plain,
            timestamp(TimeUnit::Micros),
            timestamp(TimeUnit::Micros),
            Print::Plain
        ]
    );
    let (planned, _) = plan("SELECT EXTRACT(MINUTE FROM n), COUNT(*) FROM t GROUP BY 1").unwrap();
    assert_eq!(
        planned.computed[0].expr,
        ColumnExpr::MinuteOfHour { seconds: 6 }
    );
    for sql in [
        "SELECT EXTRACT(HOUR FROM n) FROM t",
        "SELECT EXTRACT(HOUR FROM t) FROM t",
        "SELECT DATE_TRUNC('decade', ts) FROM t",
        "SELECT DATE_TRUNC('epoch', ts) FROM t",
        "SELECT EXTRACT(decade FROM ts) FROM t",
    ] {
        assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
    }
    // The field names the function, in any case.
    let computed = |sql: &str| plan(sql).unwrap().0.computed;
    for (field, function) in [("Epoch", "EPOCH"), ("dow", "DAYOFWEEK"), ("Year", "YEAR")] {
        let extracted = computed(&format!("SELECT EXTRACT({field} FROM ts) + 1 AS x FROM t"));
        let called = computed(&format!("SELECT {function}(ts) + 1 AS x FROM t"));
        assert_eq!(extracted, called, "{field}");
    }
}

/// A key, a column, and a SUM, MIN or MAX print as their column; a count plainly, and an AVG,
/// a double.
#[test]
fn a_result_prints_as_the_column_it_holds_or_aggregates() {
    let prints = |sql: &str| -> Vec<Print> {
        let (_, output) = plan(sql).unwrap();
        output.iter().map(|item| item.print).collect()
    };
    let decimal = Print::Decimal { scale: 2 };
    assert_eq!(
        prints(
            "SELECT d, MIN(dec), SUM(dec), AVG(dec), MAX(t), COUNT(ts), \
             COUNT(DISTINCT u), MIN(u) FROM t GROUP BY d"
        ),
        [
            Print::Date,
            decimal,
            decimal,
            Print::Plain,
            TIME,
            Print::Plain,
            Print::Plain,
            Print::Uuid,
        ]
    );
    assert_eq!(
        prints("SELECT u, n FROM t")[..],
        [Print::Uuid, Print::Plain]
    );
    assert_eq!(prints("SELECT * FROM t")[..3], [decimal, Print::Date, TIME]);
}

/// Two columns compare as they are stored where they are of one type, and a DATE beside a local
/// TIMESTAMP as its midnight in that TIMESTAMP's unit. Other pairs are refused.
#[test]
fn two_columns_compare_as_one_type() {
    let exprs = |filter: &str| -> Vec<ColumnExpr> {
        let (planned, _) = plan(&format!("SELECT COUNT(*) FROM t WHERE {filter}")).unwrap();
        planned.computed.into_iter().map(|c| c.expr).collect()
    };
    let compare = |op, left, right| ColumnExpr::Compare { op, left, right };
    assert_eq!(exprs("d < d"), [compare(CmpOp::Lt, D, D)]);
    assert_eq!(exprs("tz >= tz"), [compare(CmpOp::GtEq, TZ, TZ)]);
    let midnight = ColumnExpr::AddInterval {
        column: D,
        ticks: Ticks::Days,
        unit: TimeUnit::Micros,
        months: 0,
        add: 0,
    };
    assert_eq!(
        exprs("ts = d"),
        [midnight.clone(), compare(CmpOp::Eq, TS, 8)]
    );
    assert_eq!(
        exprs("d > ts"),
        [midnight.clone(), compare(CmpOp::Gt, 8, TS)]
    );
    let start = exprs("DATE_TRUNC('month', d) = d");
    assert_eq!(start[2..], [midnight, compare(CmpOp::Eq, 9, 10)]);
    for filter in [
        "tz > d", "ts = tz", "dec > d", "t < ts", "u = u", "n = d", "n > u",
    ] {
        let refused = plan(&format!("SELECT COUNT(*) FROM t WHERE {filter}")).err();
        assert_eq!(refused, Some(PlanError::Unsupported(TYPED)), "{filter}");
    }
}

/// TIMESTAMPs of two units compare in the finer, and a DATE in the TIMESTAMP's own, which leaves
/// that column as it is stored. So does a constant, which the statistics of a file then answer.
#[test]
fn a_timestamp_in_milliseconds_compares_as_it_is_stored_where_it_can() {
    let millis = Print::Timestamp {
        unit: TimeUnit::Millis,
        utc: false,
    };
    let columns = [("ms", millis), ("ts", TIMESTAMP), ("d", Print::Date)].map(|(name, print)| {
        let one = columns().swap_remove(TS as usize);
        Column { name, print, ..one }
    });
    let planned = |filter: &str| {
        let sql = format!("SELECT COUNT(*) FROM t WHERE {filter}");
        plan_query(&parse_query(&sql).unwrap(), &columns).unwrap().0
    };
    let day = 86_400_000;
    for (filter, op, value) in [
        ("ms >= DATE '1970-01-02'", CmpOp::GtEq, day),
        ("ms < TIMESTAMP '1970-01-02 00:00:00'", CmpOp::Lt, day),
        (
            "ms < TIMESTAMP '1970-01-02 00:00:00.0005'",
            CmpOp::LtEq,
            day,
        ),
        ("'1970-01-02' > ms", CmpOp::Lt, day),
    ] {
        let plan = planned(filter);
        let value = Literal::Int(value);
        let column = 0;
        assert_eq!(plan.filter, [Predicate::Compare { column, op, value }]);
        assert!(plan.computed.is_empty(), "{filter}");
    }
    let to = |column, ticks, unit| ColumnExpr::AddInterval {
        column,
        ticks,
        unit,
        months: 0,
        add: 0,
    };
    let micros = to(0, Ticks::Of(TimeUnit::Millis), TimeUnit::Micros);
    let midnight = to(2, Ticks::Days, TimeUnit::Millis);
    for (filter, cast, left, right) in [
        ("ms = ts", micros.clone(), 4, 1),
        ("ts = ms", micros, 1, 4),
        ("ms = d", midnight, 0, 4),
    ] {
        let exprs: Vec<_> = planned(filter)
            .computed
            .into_iter()
            .map(|c| c.expr)
            .collect();
        let op = CmpOp::Eq;
        assert_eq!(
            exprs,
            [cast, ColumnExpr::Compare { op, left, right }],
            "{filter}"
        );
    }
}

/// A `CASE` prints as its values do. An integer beside a float is cast to DOUBLE, a constant
/// where it is written; a NULL branch is a `CASE` of none, and `ELSE NULL` is no `ELSE`.
#[test]
fn a_case_is_of_its_values_type() {
    let select = |value: &str| plan(&format!("SELECT {value} FROM t"));
    let print = |value: &str| select(value).unwrap().1[0].print;
    assert_eq!(print("CASE WHEN n > 1 THEN d END"), Print::Date);
    assert_eq!(print("CASE WHEN n > 1 THEN NULL ELSE ts END"), TIMESTAMP);
    assert_eq!(print("COALESCE(dec, dec)"), Print::Decimal { scale: 2 });
    assert_eq!(print("CASE WHEN d IS NULL THEN n END"), Print::Plain);
    let exprs = |value: &str| -> Vec<ColumnExpr> {
        let computed = select(value).unwrap().0.computed;
        computed.into_iter().map(|c| c.expr).collect()
    };
    let float = |value: f64| ColumnExpr::Constant(Value::Float(value.to_bits()));
    let case = |thens: &[u32], otherwise, of| match &exprs("CASE WHEN n > 1 THEN 1.5 END")[1] {
        ColumnExpr::Case { branches, .. } => ColumnExpr::Case {
            branches: (thens.iter())
                .map(|&then| Branch {
                    then,
                    ..branches[0].clone()
                })
                .collect(),
            otherwise,
            of,
        },
        expr => panic!("{expr:?}"),
    };
    let mixed = exprs("CASE WHEN n > 1 THEN 1.5 WHEN n > 1 THEN n ELSE 0 END");
    let cast = ColumnExpr::Cast {
        column: N,
        to: CastTo::Float,
    };
    let [first, zero, casted, zero_float, whole] = &mixed[..] else {
        panic!("{mixed:?}")
    };
    assert_eq!(*first, float(1.5));
    assert_eq!(*zero, ColumnExpr::Constant(Value::Int(0)));
    assert_eq!((zero_float, casted), (&float(0.0), &cast));
    assert_eq!(*whole, case(&[8, 10], Some(11), Type::Float));
    let null = exprs("CASE WHEN n > 1 THEN NULL WHEN n > 1 THEN n ELSE NULL END");
    let none = ColumnExpr::Case {
        branches: Vec::new(),
        otherwise: None,
        of: Type::Int,
    };
    assert_eq!(null, [none.clone(), case(&[8, N], None, Type::Int)]);
    assert_eq!(exprs("CASE WHEN n > 1 THEN NULL END"), [none]);
    for value in [
        "CASE WHEN n > 1 THEN tz ELSE ts END",
        "CASE WHEN n > 1 THEN tz ELSE d END",
        "CASE WHEN n > 1 THEN d ELSE 0 END",
        "CASE WHEN n > 1 THEN u END",
    ] {
        assert!(
            matches!(select(value), Err(PlanError::Unsupported(_))),
            "{value}"
        );
    }
}

/// A TIMESTAMP cast to a DATE is its day, by its unit, and prints as one; a DATE is itself.
#[test]
fn a_timestamp_casts_to_its_day() {
    let (planned, output) = plan("SELECT CAST(ts AS DATE), COUNT(*) FROM t GROUP BY 1").unwrap();
    assert_eq!(
        planned.computed[0].expr,
        ColumnExpr::Day {
            column: TS,
            unit: TimeUnit::Micros
        }
    );
    assert_eq!(output[0].print, Print::Date);
    let (planned, output) = plan("SELECT CAST(DATE_TRUNC('month', d) AS DATE) FROM t").unwrap();
    assert_eq!(
        planned.computed[2].expr,
        ColumnExpr::Day {
            column: 9,
            unit: TimeUnit::Micros
        }
    );
    assert_eq!(output[0].print, Print::Date);
    assert!(plan("SELECT CAST(d AS DATE) FROM t")
        .unwrap()
        .0
        .computed
        .is_empty());
    for value in [
        "n",
        "tz",
        "t",
        "dec",
        "u",
        "'2020-1-2'",
        "'2020-02-30'",
        "'x'",
    ] {
        let refused = plan(&format!("SELECT CAST({value} AS DATE) FROM t"));
        assert!(matches!(refused, Err(PlanError::Unsupported(_))), "{value}");
    }
}

/// A time or a DATE an INTERVAL moves is a TIMESTAMP literal: months first, the day clamped to
/// a shorter month's end, as DuckDB adds them. A day of an instant is a time zone's.
#[test]
fn a_constant_an_interval_moves_compares_as_its_time() {
    use CmpOp::{Eq, GtEq, Lt, LtEq};
    let int = Literal::Int;
    const DAY: i64 = 86_400_000_000;
    for (filter, expected) in [
        (
            "ts >= DATE '1970-01-31' + INTERVAL 1 MONTH",
            (TS, GtEq, int(58 * DAY)),
        ),
        (
            "ts = INTERVAL '1 month 1 day' + TIMESTAMP '1970-01-30'",
            (TS, Eq, int(59 * DAY)),
        ),
        (
            "d < DATE '1970-01-02' - INTERVAL '1' DAY + INTERVAL 1 HOUR",
            (D, LtEq, int(0)),
        ),
        (
            "d >= CAST('1971-01-01' AS DATE) - CAST('1 year' AS INTERVAL)",
            (D, GtEq, int(0)),
        ),
        (
            "tz < TIMESTAMPTZ '1970-01-01' + '36 hours'::INTERVAL",
            (TZ, Lt, int(129_600_000)),
        ),
        (
            "tz < TIMESTAMPTZ '1970-01-31' + INTERVAL 1 MONTH",
            (TZ, Lt, int(58 * DAY / 1000)),
        ),
        (
            "ts > TIMESTAMPTZ '1970-01-02' - INTERVAL 1 DAY",
            (TS, CmpOp::Gt, int(0)),
        ),
    ] {
        assert_eq!(compare(filter), Ok(expected), "{filter}");
    }
    for filter in [
        "tz < DATE '1970-01-01' + INTERVAL 1 HOUR",
        "ts < '1970-01-01' + INTERVAL 1 DAY",
        "n < 1 + INTERVAL 1 DAY",
        "ts < DATE '1970-01-01' + INTERVAL '1 fortnight'",
        "ts < DATE '1970-01-01' - INTERVAL '01:00:00'",
    ] {
        assert!(compare(filter).is_err(), "{filter}");
    }
}

/// A DATE or TIMESTAMP column an INTERVAL moves is a TIMESTAMP in microseconds, of an instant
/// an instant's; a day or more moves no instant.
#[test]
fn a_column_an_interval_moves_is_a_timestamp() {
    const HOUR: i64 = 3_600_000_000;
    let moved = |column, ticks, months, add| ColumnExpr::AddInterval {
        column,
        ticks,
        unit: TimeUnit::Micros,
        months,
        add,
    };
    let millis = Ticks::Of(TimeUnit::Millis);
    for (value, expected, utc) in [
        ("d + INTERVAL 1 MONTH", moved(D, Ticks::Days, 1, 0), false),
        (
            "INTERVAL 2 DAY + d",
            moved(D, Ticks::Days, 0, 48 * HOUR),
            false,
        ),
        (
            "ts - INTERVAL '1 year 1 hour'",
            moved(TS, Ticks::Of(TimeUnit::Micros), -12, -HOUR),
            false,
        ),
        ("tz + INTERVAL 1 HOUR", moved(TZ, millis, 0, HOUR), true),
    ] {
        let (plan, items) =
            plan(&format!("SELECT {value} AS v, COUNT(*) FROM t GROUP BY v")).unwrap();
        let [computed] = &plan.computed[..] else {
            panic!("{value}: {:?}", plan.computed);
        };
        assert_eq!(computed.expr, expected, "{value}");
        let unit = TimeUnit::Micros;
        assert_eq!(items[0].print, Print::Timestamp { unit, utc }, "{value}");
    }
    for value in [
        "tz + INTERVAL 1 DAY",
        "tz - INTERVAL 1 MONTH",
        "t + INTERVAL 1 HOUR",
        "n + INTERVAL 1 DAY",
        "d + INTERVAL 1 DAY + INTERVAL 1 DAY * 2",
        "INTERVAL 1 DAY - d",
        "INTERVAL 1 DAY",
    ] {
        assert!(plan(&format!("SELECT {value} FROM t")).is_err(), "{value}");
    }
}

/// A TIMESTAMP the query writes, moved by an INTERVAL or not, is a constant column of its
/// microseconds, and so is a text beside a DATE or a TIMESTAMP. Of two units, the times are in
/// microseconds, and a DATE is its midnight.
#[test]
fn a_time_the_query_writes_is_a_column() {
    const DAY: i64 = 86_400_000_000;
    let unit = TimeUnit::Micros;
    let int = |value| ColumnExpr::Constant(Value::Int(value));
    let as_timestamp = |column, ticks| ColumnExpr::AddInterval {
        column,
        ticks,
        unit,
        months: 0,
        add: 0,
    };
    let instant = Print::Timestamp { unit, utc: true };
    for (value, columns, print) in [
        ("TIMESTAMP '1970-01-02'", vec![int(DAY)], TIMESTAMP),
        (
            "TIMESTAMP '1970-01-01' + INTERVAL 1 DAY",
            vec![int(DAY)],
            TIMESTAMP,
        ),
        (
            "TIMESTAMPTZ '1970-01-01 02:00:00+02'",
            vec![int(0)],
            instant,
        ),
        (
            "CAST(TIMESTAMPTZ '1970-01-01 02:00:00+01' AS TIMESTAMP)",
            vec![int(3_600_000_000)],
            TIMESTAMP,
        ),
        ("CAST(ts AS TIMESTAMP)", vec![], TIMESTAMP),
        (
            "CAST(d AS TIMESTAMP)",
            vec![as_timestamp(D, Ticks::Days)],
            TIMESTAMP,
        ),
    ] {
        let (plan, items) = plan(&format!("SELECT {value} AS v FROM t")).unwrap();
        let computed: Vec<_> = plan.computed.into_iter().map(|c| c.expr).collect();
        assert_eq!((computed, items[0].print), (columns, print), "{value}");
    }
    for (value, columns, print) in [
        ("COALESCE(ts, '1970-01-02')", vec![int(DAY)], TIMESTAMP),
        (
            "COALESCE(ts, TIMESTAMP '1970-01-02')",
            vec![int(DAY)],
            TIMESTAMP,
        ),
        (
            "COALESCE(ts, d)",
            vec![as_timestamp(D, Ticks::Days)],
            TIMESTAMP,
        ),
        // Beside a constant instant a TIMESTAMP is one of UTC.
        (
            "COALESCE(ts, TIMESTAMPTZ '1970-01-02 01:00:00+01')",
            vec![int(DAY), as_timestamp(TS, Ticks::Of(TimeUnit::Micros))],
            instant,
        ),
        (
            "COALESCE(tz, TIMESTAMPTZ '1970-01-02 00:00:00+00')",
            vec![int(DAY), as_timestamp(TZ, Ticks::Of(TimeUnit::Millis))],
            instant,
        ),
    ] {
        let (plan, items) = plan(&format!("SELECT {value} AS v FROM t")).unwrap();
        let mut computed: Vec<_> = plan.computed.into_iter().map(|c| c.expr).collect();
        assert!(matches!(computed.pop(), Some(ColumnExpr::Case { .. })));
        assert_eq!((computed, items[0].print), (columns, print), "{value}");
    }
    for value in [
        "TIMESTAMP '1970-13-01'",
        "TIMESTAMP 'infinity'",
        "COALESCE(ts, 'x')",
        "COALESCE(ts, 1)",
        "COALESCE(tz, TIMESTAMP '1970-01-02')",
        "CAST(tz AS TIMESTAMP)",
        "CAST(ts AS TIMESTAMPTZ)",
        // Such a constant is an integer to the scan, and no number.
        "TIMESTAMP '1970-01-02' + 1",
        "COALESCE(1, TIMESTAMP '1970-01-02')",
        "SUM(TIMESTAMP '1970-01-02')",
        "CAST(n AS TIMESTAMP)",
    ] {
        assert!(plan(&format!("SELECT {value} FROM t")).is_err(), "{value}");
    }
}

/// STRFTIME of a DATE or TIMESTAMP, an instant in UTC, is a text column of one constant format.
#[test]
fn strftime_is_a_text_of_a_date_or_time() {
    for (value, column, ticks) in [
        ("strftime(d, '%Y-%m')", D, Ticks::Days),
        (
            "STRFTIME(ts, '%Y' || '-%m')",
            TS,
            Ticks::Of(TimeUnit::Micros),
        ),
        ("strftime(tz, '%Y-%m')", TZ, Ticks::Of(TimeUnit::Millis)),
    ] {
        let (plan, items) =
            plan(&format!("SELECT {value} AS v, COUNT(*) FROM t GROUP BY v")).unwrap();
        let expected = ColumnExpr::Strftime {
            column,
            ticks,
            format: "%Y-%m".into(),
        };
        assert!(plan.computed.iter().any(|c| c.expr == expected), "{value}");
        assert_eq!(items[0].print, Print::Plain, "{value}");
    }
    for value in [
        "strftime(t, '%H')",
        "strftime(n, '%Y')",
        "strftime(d, '%f')",
        "strftime(d, '')",
        "strftime(d, NULL)",
        "strftime(d, u)",
        "strftime(d)",
        "strftime('%Y', d)",
    ] {
        assert!(plan(&format!("SELECT {value} FROM t")).is_err(), "{value}");
    }
}

/// A DATE or TIMESTAMP cast to VARCHAR is a text column of how it prints, joined to a text too; as
/// it is, it is no part of a text, by which Trino's SQL refuses its cast.
#[test]
fn a_time_is_cast_to_the_text_it_prints_as() {
    let time = |unit, utc| PrintedTime::Timestamp { unit, utc };
    for (value, column, print) in [
        ("CAST(d AS VARCHAR)", D, PrintedTime::Date),
        ("TRY_CAST(ts AS TEXT)", TS, time(TimeUnit::Micros, false)),
        (
            "CAST(tz AS VARCHAR) || '-'",
            TZ,
            time(TimeUnit::Millis, true),
        ),
        ("COALESCE(CAST(d AS VARCHAR), '-')", D, PrintedTime::Date),
        ("CONCAT(d, '-')", D, PrintedTime::Date),
    ] {
        let (plan, items) =
            plan(&format!("SELECT {value} AS v, COUNT(*) FROM t GROUP BY v")).unwrap();
        let expected = ColumnExpr::Printed { column, print };
        assert!(plan.computed.iter().any(|c| c.expr == expected), "{value}");
        assert_eq!(items[0].print, Print::Plain, "{value}");
    }
    for value in ["CAST(t AS VARCHAR)", "d || '-'", "CAST(d || '' AS VARCHAR)"] {
        assert!(plan(&format!("SELECT {value} FROM t")).is_err(), "{value}");
    }
}

/// Of an INTEGER, or of the type it is cast to; one cast to a type WCOL has no column of is
/// refused.
#[test]
fn a_null_is_a_column_of_its_type() {
    let unit = TimeUnit::Micros;
    for (value, of, print) in [
        ("NULL", Type::Int, Print::Plain),
        ("CAST(NULL AS BIGINT)", Type::Int, Print::Plain),
        ("CAST(NULL AS DOUBLE)", Type::Float, Print::Plain),
        ("NULL::VARCHAR", Type::Text, Print::Plain),
        ("CAST(NULL AS BOOLEAN)", Type::Int, Print::Boolean),
        ("CAST(NULL AS REAL)", Type::Int, Print::Plain),
        (
            "CAST(CAST(NULL AS VARCHAR) AS DATE)",
            Type::Int,
            Print::Date,
        ),
        ("CAST(NULL AS TIMESTAMP)", Type::Int, TIMESTAMP),
        (
            "CAST(NULL AS TIMESTAMPTZ)",
            Type::Int,
            Print::Timestamp { unit, utc: true },
        ),
    ] {
        let (plan, items) = plan(&format!("SELECT {value} AS v FROM t")).unwrap();
        let computed: Vec<_> = plan.computed.into_iter().map(|c| c.expr).collect();
        let expected = (vec![ColumnExpr::null(of)], print);
        assert_eq!((computed, items[0].print), expected, "{value}");
    }
}
