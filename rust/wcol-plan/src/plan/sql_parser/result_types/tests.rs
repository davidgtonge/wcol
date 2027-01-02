use super::ResultType::*;
use super::*;
use crate::plan::sql_parser::{
    inline, parse, parse_query, plan_lowered, plan_query, Answer, Column, NumberKind, Numbers,
    Value,
};
use wcol_data::catalog::ColumnKind;

const PRICE: ResultType = Decimal {
    precision: 9,
    scale: 2,
};
const RATE: ResultType = Decimal {
    precision: 18,
    scale: 4,
};
const AT: ResultType = Timestamp {
    unit: TimeUnit::Micros,
    utc: true,
};

/// A column of each type a file may hold.
fn columns() -> Vec<(&'static str, ResultType)> {
    vec![
        ("flag", Boolean),
        ("small", Int32),
        ("unsigned", Int53),
        ("big", Int64),
        ("half", Float32),
        ("x", Float64),
        ("price", PRICE),
        ("name", Text),
        ("id", Uuid),
        ("day", Date),
        ("at", AT),
        ("raw", Bytes),
    ]
}

/// The types of the result columns of `sql` over `t`, of those [`columns`], and `u`.
fn types(sql: &str) -> Vec<ResultType> {
    let query = parse_query(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    let tables = vec![
        ("t", columns()),
        ("u", vec![("key", Int64), ("rate", RATE)]),
    ];
    result_types(&query, tables).unwrap_or_else(|err| panic!("{sql}: {err:?}"))
}

/// A name that is not settled is of no type, though `t` has a column it reads as.
#[test]
fn a_name_that_is_not_settled_is_a_bug() {
    let query = parse("SELECT small FROM t").unwrap();
    let types = result_types(&query, vec![("t", columns())]);
    assert_eq!(types, Err(PlanError::Unsettled("small".into())));
}

/// The type of `value` selected from `t`.
fn of(value: &str) -> ResultType {
    types(&format!("SELECT {value} FROM t"))[0]
}

#[test]
fn a_column_keeps_its_type_and_a_star_gives_them_all() {
    let all = types("SELECT * FROM t");
    assert_eq!(all.len(), 12);
    assert_eq!(types("SELECT T.FLAG, t.at FROM t"), [all[0], all[10]]);
    assert_eq!(types("SELECT a.price FROM t AS a"), [PRICE]);
}

#[test]
fn a_condition_is_a_boolean() {
    for value in [
        "small > 1",
        "small IS NULL",
        "NOT flag",
        "contains(strftime(day, '%Y'), '2')",
        "strftime(day, '%Y') ILIKE 'x'",
        "CAST(small AS BOOLEAN)",
        "TRUE",
    ] {
        assert_eq!(of(value), Boolean, "{value}");
    }
}

#[test]
fn a_written_time_is_a_text() {
    assert_eq!(of("strftime(day, '%Y')"), Text);
}

/// The type of a time an INTERVAL moves is the TIMESTAMP its print makes it.
#[test]
fn a_moved_date_is_a_timestamp() {
    let print = Print::Timestamp {
        unit: TimeUnit::Micros,
        utc: false,
    };
    for value in [
        "day + INTERVAL 1 DAY",
        "INTERVAL 1 DAY + day",
        "at - INTERVAL 1 MONTH",
    ] {
        assert_eq!(of(value).printed(print).print(), print, "{value}");
    }
}

/// A plan's print says what a column's values are, but not of a plain one, which may be NULL.
#[test]
fn the_plans_print_decides_a_type() {
    let scaled = |precision, scale| Decimal { precision, scale };
    for (ty, print, expected) in [
        (PRICE, Print::Decimal { scale: 4 }, scaled(9, 4)),
        (Float64, Print::Decimal { scale: 1 }, scaled(38, 1)),
        (Text, Print::Date, Date),
        (AT, AT.print(), AT),
        (PRICE, Print::Plain, PRICE),
        (Int53, Print::Plain, Int53),
    ] {
        assert_eq!(ty.printed(print), expected, "{ty:?} printed as {print:?}");
    }
}

/// A count is told apart from a column of 64-bit integers, and a sum from both.
#[test]
fn an_aggregate_is_typed_by_what_it_reads() {
    for (value, ty) in [
        ("COUNT(*)", Int53),
        ("COUNT(big)", Int53),
        ("COUNT(DISTINCT big)", Int53),
        ("SUM(small)", IntegerSum),
        ("SUM(big + 1)", IntegerSum),
        ("SUM(flag)", IntegerSum),
        ("SUM(half)", Float64),
        (
            "SUM(price)",
            Decimal {
                precision: 38,
                scale: 2,
            },
        ),
        ("AVG(small)", Float64),
        ("AVG(price)", Float64),
        ("MIN(big)", Int64),
        ("MAX(half)", Float32),
        ("MIN(name)", Text),
        ("MAX(raw)", Bytes),
        ("MAX(day)", Date),
        ("SUM(small) / COUNT(*)", Float64),
        ("SUM(small) - COUNT(*)", IntegerSum),
        ("COUNT(*) + COUNT(big)", Int53),
        ("COUNT(*) * 2", Int64),
        ("COUNT(*) * 1.5", Float64),
    ] {
        assert_eq!(of(value), ty, "{value}");
    }
}

#[test]
fn a_window_is_typed_as_its_function() {
    for (value, ty) in [
        ("ROW_NUMBER() OVER (ORDER BY big)", Int53),
        ("COUNT(*) OVER (PARTITION BY small)", Int53),
        ("SUM(flag) OVER ()", IntegerSum),
        ("LAG(flag) OVER (ORDER BY big)", Boolean),
        ("LEAD(at, 2) OVER (ORDER BY big)", AT),
        ("FIRST_VALUE(price) OVER (ORDER BY big)", PRICE),
        ("LAST_VALUE(price IGNORE NULLS) OVER (ORDER BY big)", PRICE),
        ("AVG(small) OVER ()", Float64),
    ] {
        assert_eq!(of(value), ty, "{value}");
    }
}

#[test]
fn an_expression_is_typed_by_its_parts() {
    let day = Timestamp {
        unit: TimeUnit::Micros,
        utc: false,
    };
    for (value, ty) in [
        ("1", Int32),
        ("-1", Int32),
        ("3000000000", Int64),
        ("0.5", Float64),
        ("'a'", Text),
        ("small + 1", Int53),
        ("small - 1 - 2", Int53),
        ("small * 2", Int64),
        ("small * 2 + 1", Int64),
        ("big - small", Int64),
        ("small / 2", Float64),
        ("small % 7", Int32),
        ("MOD(big, 7)", Int64),
        ("half * 2", Float64),
        ("name || small", Text),
        ("CAST(big AS INTEGER)", Int32),
        ("small::DOUBLE", Float64),
        ("CAST(small AS VARCHAR)", Text),
        ("CAST(at AS DATE)", Date),
        ("LENGTH(name)", Int53),
        ("STRPOS(name, 'a')", Int53),
        ("POSITION('a' IN name)", Int53),
        ("UPPER(name)", Text),
        ("UPPER(raw)", Text),
        ("MD5(name)", Text),
        ("CONCAT(name, small)", Text),
        ("EXTRACT(YEAR FROM day)", Int53),
        ("YEAR(day)", Int53),
        ("DATE_PART('month', at)", Int53),
        ("EXTRACT(EPOCH FROM at)", Float64),
        ("DATE_TRUNC('month', day)", day),
        ("DATE_TRUNC('hour', at)", AT),
        ("DATE_TRUNC('minute', toDateTime(big))", Int64),
        ("DATE_DIFF('day', day, day)", Int53),
        ("DATE_DIFF('millisecond', day, day)", Int64),
        ("ABS(small)", Int53),
        ("ABS(big)", Int64),
        ("SIGN(x)", Int32),
        ("FLOOR(x)", Float64),
        ("CEIL(small)", Int32),
        ("ROUND(half, 1)", Float64),
        ("NULLIF(small, 0)", Int32),
        ("COALESCE(small, big)", Int64),
        ("COALESCE(NULL, day)", Date),
        ("COALESCE(half, 0)", Float64),
        ("COALESCE(raw, 'a')", Bytes),
        ("COALESCE(name, raw)", Bytes),
        ("GREATEST(small, 1, 2)", Int32),
        ("CASE WHEN small > 1 THEN small ELSE 0.5 END", Float64),
        ("CASE WHEN flag THEN name END", Text),
        ("IF(small > 1, big, NULL)", Int64),
        ("NULL", Int32),
    ] {
        assert_eq!(of(value), ty, "{value}");
    }
}

/// A subquery's value, which may be NULL, is typed by its own column, whatever its rows give.
#[test]
fn a_nested_query_gives_its_columns_types() {
    for (sql, expected) in [
        ("SELECT (SELECT MAX(day) FROM t) AS d, (SELECT COUNT(*) FROM t) AS n", vec![Date, Int53]),
        ("SELECT (SELECT MAX(o.small) FROM t AS o WHERE o.big = t.big) FROM t", vec![Int32]),
        ("SELECT small - (SELECT COUNT(*) FROM t) FROM t", vec![Int53]),
        ("WITH c (n, d) AS (SELECT COUNT(*), day FROM t GROUP BY day) SELECT * FROM c", vec![Int53, Date]),
        ("WITH c AS (SELECT COUNT(*) AS n FROM t), t AS (SELECT n AS m FROM c) SELECT m, m * 2 FROM t", vec![Int53, Int64]),
        ("SELECT \"count_star()\" FROM (SELECT COUNT(*) FROM t)", vec![Int53]),
        ("SELECT SUM(n) FROM (SELECT COUNT(*) AS n FROM t GROUP BY day) AS c", vec![IntegerSum]),
        ("SELECT day, GROUPING(day) FROM t GROUP BY ROLLUP (day)", vec![Date, Int53]),
    ] {
        assert_eq!(types(sql), expected, "{sql}");
    }
}

#[test]
fn a_join_reads_both_sides_and_a_semi_join_its_left() {
    let join = |kind: &str, select: &str| {
        types(&format!("SELECT {select} FROM (SELECT big, day FROM t) a {kind} JOIN (SELECT big, name FROM t) b ON a.big = b.big"))
    };
    assert_eq!(join("", "a.day, b.name, name"), [Date, Text, Text]);
    assert_eq!(join("LEFT", "*"), [Int64, Date, Int64, Text]);
    assert_eq!(join("SEMI", "*"), [Int64, Date]);
}

/// A set operation's column holds the values of all its queries, a NULL one of any type.
#[test]
fn a_set_operation_holds_every_operands_values() {
    let union = |select: &str| {
        types(&format!(
            "SELECT small, NULL, day FROM t UNION ALL {select}"
        ))
    };
    assert_eq!(union("SELECT big, name, day FROM t"), [Int64, Text, Date]);
    assert_eq!(union("SELECT x, 1, NULL FROM t"), [Float64, Int32, Date]);
    let nested = "SELECT n FROM (SELECT small AS n FROM t INTERSECT SELECT COUNT(*) FROM t) AS u";
    assert_eq!(types(nested), [Int53]);
}

/// A bare name is a column of whichever table has it.
#[test]
fn a_join_of_tables_names_the_columns_of_each() {
    let sql = "SELECT name, rate, T.price * rate, u.key FROM t JOIN u ON big = key";
    let product = Decimal {
        precision: COMPUTED_DIGITS,
        scale: 6,
    };
    assert_eq!(types(sql), [Text, RATE, product, Int64]);
}

/// [`columns`] as a plan reads them.
fn planned() -> Vec<Column<'static>> {
    let column = |(name, ty): (_, ResultType)| Column {
        name,
        kind: match ty {
            Text | Bytes | Uuid => ColumnKind::Text,
            _ => ColumnKind::Number,
        },
        numbers: match ty {
            Text | Bytes | Uuid => None,
            Float32 | Float64 => Some(Numbers::Float(NumberKind::Double)),
            Int32 => Some(Numbers::Int32),
            _ => Some(Numbers::Int64),
        },
        print: ty.print(),
        side: None,
        read: true,
    };
    columns().into_iter().map(column).collect()
}

/// The scale the query gives a DECIMAL, which one that is always NULL has, is the one its plan
/// computes it in, and no other column has one.
#[test]
fn a_decimals_scale_is_its_plans() {
    let columns = planned();
    for value in [
        "price",
        "0 - price",
        "price + small",
        "price - 0.125",
        "0.125 + 1.5 + price",
        "0.125 * price",
        "price * price * small",
        "price * (1 - price)",
        "price * 1e0",
        "price * x",
        "price / 2",
        "price % 0.125",
        "MOD(small, price)",
        "ABS(price * 0.5)",
        "SIGN(price)",
        "ROUND(price, 2)",
        "CAST(price AS DOUBLE)",
        "GREATEST(price, 0.125, small)",
        "COALESCE(price, 0)",
        "NULLIF(price, 0.125)",
        "CASE WHEN flag THEN 0.125 ELSE price END",
        "CASE WHEN flag THEN price ELSE x END",
        "CASE WHEN flag THEN 0.5 ELSE 1 END",
        "0.5 * small",
        "SUM(price)",
        "SUM(price * 0.5)",
        "SUM(price) * 0.5",
        "SUM(price) + COUNT(*)",
        "SUM(price) - MIN(price * price)",
        "SUM(price) / 2",
        "MAX(price)",
        "AVG(price)",
        "AVG(price) + 1",
        "AVG(price) * MAX(price)",
        "DATE_TRUNC('month', day)",
        "MAX(day)",
        "MAX(DATE_TRUNC('month', day))",
    ] {
        let query = format!("SELECT {value} AS v FROM t");
        let query = parse_query(&query).unwrap();
        let Ok((_, output)) = plan_query(&query, &columns) else {
            panic!("{value} has no plan");
        };
        assert_eq!(of(value).print(), output[0].print, "{value}");
    }
}

/// So is the scale of what a subquery's DECIMAL is computed into, by then its answer.
#[test]
fn a_subquerys_decimal_is_typed_as_it_is_planned() {
    let answers = [Answer::Values(vec![Value::Decimal {
        units: 361,
        scale: 2,
    }])];
    let scaled = |scale| Print::Decimal { scale };
    for (value, print) in [
        ("(SELECT MAX(price) FROM t)", scaled(2)),
        ("0 - (SELECT MAX(price) FROM t)", scaled(2)),
        ("small * (SELECT MAX(price) FROM t)", scaled(2)),
        ("price * (SELECT MAX(price) FROM t)", scaled(4)),
        ("COALESCE(price, (SELECT MAX(price) FROM t))", scaled(2)),
        ("COUNT(*) + (SELECT MAX(price) FROM t)", scaled(2)),
        ("x * (SELECT MAX(price) FROM t)", Print::Plain),
        ("price / (SELECT MAX(price) FROM t)", Print::Plain),
    ] {
        let query = format!("SELECT {value} AS v FROM t");
        let query = parse_query(&query).unwrap();
        let (query, written) = inline(&query, &answers).unwrap();
        let (_, output) = plan_lowered(query, &written, &planned()).unwrap();
        assert_eq!(
            (of(value).print(), output[0].print),
            (print, print),
            "{value}"
        );
    }
}

#[test]
fn a_date_and_a_number_of_days_is_a_date() {
    for date in ["day + 1", "7 + day", "MAX(day) - 1", "day - 1 + 2"] {
        assert_eq!(of(date), Date, "{date}");
    }
}

/// DuckDB's BIGINT, of days that are far within 2^53.
#[test]
fn the_days_between_two_dates_are_a_number() {
    for days in [
        "day - day",
        "MAX(day) - DATE '2024-01-01'",
        "'2024-01-01' - day + 1",
    ] {
        assert_eq!(of(days), Int53, "{days}");
    }
}
