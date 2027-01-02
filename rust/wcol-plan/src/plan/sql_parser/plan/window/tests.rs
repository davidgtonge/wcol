use super::super::{plan_query, Body, Column, Numbers, OutputSource, WcolLogicalPlan};
use super::*;
use crate::plan::sql_parser::{parse_query, unnest, FrameBound, OutputItem, ParseErrorKind};
use wcol_exec::program::compute::Value;
use wcol_exec::program::result_columns::Print;
use wcol_exec::program::types::{KeyOrder, SortKey};

/// `a` and `b` integers, `t` text, `d` a DATE.
fn columns() -> Vec<Column<'static>> {
    let column = |name, kind, print| Column {
        name,
        kind,
        numbers: (kind == ColumnKind::Number).then_some(Numbers::Int64),
        print,
        side: None,
        read: true,
    };
    vec![
        column("a", ColumnKind::Number, Print::Plain),
        column("b", ColumnKind::Number, Print::Plain),
        column("t", ColumnKind::Text, Print::Plain),
        column("d", ColumnKind::Number, Print::Date),
    ]
}

fn plan(sql: &str) -> Result<(WcolLogicalPlan, Vec<OutputItem>), PlanError> {
    let query = unnest(parse_query(sql).unwrap(), &[], Box::leak(Box::default()))?;
    plan_query(&query, &columns())
}

fn refusal(sql: &str) -> &'static str {
    match plan(sql) {
        Err(PlanError::Unsupported(why)) => why,
        other => panic!("{sql}: {other:?}"),
    }
}

fn windows(plan: &WcolLogicalPlan) -> &[types::Window] {
    match &plan.body {
        Body::Rows { windows, .. } => windows,
        Body::Aggregate(_) => panic!("an aggregate"),
    }
}

fn key(column: u32, descending: bool) -> SortKey {
    SortKey {
        target: SortTarget::Column(column),
        order: KeyOrder {
            descending,
            nulls_first: false,
        },
    }
}

#[test]
fn over_parses_partition_order_and_frame() {
    let sql = "SELECT sum(b) OVER (PARTITION BY a, t ORDER BY b DESC ROWS BETWEEN 6 PRECEDING \
               AND UNBOUNDED FOLLOWING) w, row_number() OVER () FROM x";
    let query = parse_query(sql).unwrap();
    let Expr::Window(window) = &query.select[0].expr else {
        panic!("not a window");
    };
    assert!(matches!(
        window.function,
        Expr::Agg {
            func: AggFn::Sum,
            ..
        }
    ));
    assert_eq!(window.partition.len(), 2);
    assert!(window.order[0].order.descending);
    let frame = window.frame.unwrap();
    assert_eq!(frame.unit, FrameUnit::Rows);
    assert_eq!(
        (frame.start, frame.end),
        (FrameBound::Preceding(6), FrameBound::UnboundedFollowing)
    );
    assert_eq!(query.select[0].alias.unwrap().0, "w");
    assert!(matches!(&query.select[1].expr, Expr::Window(w) if w.frame.is_none()));
    let short = parse_query("SELECT count(*) OVER (ORDER BY a RANGE UNBOUNDED PRECEDING) FROM x");
    let Expr::Window(window) = &short.unwrap().select[0].expr else {
        panic!("not a window");
    };
    let frame = window.frame.unwrap();
    assert_eq!(
        (frame.unit, frame.start, frame.end),
        (
            FrameUnit::Range,
            FrameBound::UnboundedPreceding,
            FrameBound::CurrentRow
        )
    );
    assert!(parse_query("SELECT rank() OVER (ROWS 3 FOLLOWING AND) FROM x").is_err());
}

/// DuckDB's parser refuses a frame that ends before it starts by the kinds of its bounds, whatever
/// function it is of. One of two bounds of a kind has no rows.
#[test]
fn a_frame_that_ends_before_it_starts_is_not_sql() {
    let parses = |frame: &str| {
        let sql = format!("SELECT rank() OVER (ORDER BY a {frame}) FROM x");
        parse_query(&sql).map(drop).map_err(|err| err.kind)
    };
    for frame in [
        "ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING",
        "ROWS BETWEEN CURRENT ROW AND 0 PRECEDING",
        "ROWS BETWEEN 0 FOLLOWING AND CURRENT ROW",
        "ROWS 1 FOLLOWING",
        "ROWS UNBOUNDED FOLLOWING",
        "ROWS BETWEEN UNBOUNDED FOLLOWING AND UNBOUNDED FOLLOWING",
        "ROWS BETWEEN 1 PRECEDING AND UNBOUNDED PRECEDING",
        "RANGE BETWEEN CURRENT ROW AND 1 PRECEDING",
    ] {
        assert_eq!(parses(frame), Err(ParseErrorKind::Invalid), "{frame}");
    }
    for frame in [
        "ROWS BETWEEN 3 PRECEDING AND 5 PRECEDING",
        "ROWS BETWEEN 5 FOLLOWING AND 3 FOLLOWING",
        "ROWS CURRENT ROW",
    ] {
        assert_eq!(parses(frame), Ok(()), "{frame}");
    }
}

/// Each window adds a column after the table's and its row id's, which the projection keeps
/// and ORDER BY may name; the scan reads what the windows read.
#[test]
fn a_row_query_gains_a_column_for_each_window() {
    let sql = "SELECT a, row_number() OVER (PARTITION BY t ORDER BY b DESC) AS rn, \
               sum(b) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
               count(*) OVER () AS n FROM x ORDER BY rn";
    let (logical, output) = plan(sql).unwrap();
    assert_eq!(logical.columns, vec![0, 1, 2]);
    assert_eq!(logical.project(), Some(&[0, 5, 6, 7][..]));
    assert_eq!(logical.sort, vec![key(5, false)]);
    let made = windows(&logical);
    assert_eq!(
        made[0],
        types::Window {
            column: 5,
            function: WindowFunction::Rank {
                rank: Rank::RowNumber,
                at_most: None,
            },
            partition: vec![2],
            order: vec![key(1, true)],
        }
    );
    let functions: Vec<_> = made[1..].iter().map(|w| w.function).collect();
    assert_eq!(
        functions,
        vec![
            WindowFunction::Aggregate {
                of: WindowAggregate::Sum(1),
                frame: Frame::Rows {
                    start: None,
                    end: Some(0)
                }
            },
            WindowFunction::Aggregate {
                of: WindowAggregate::CountStar,
                frame: Frame::PARTITION
            },
        ]
    );
    let names: Vec<_> = output.iter().map(|item| item.name.as_str()).collect();
    let sum = "sum(b) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)";
    assert_eq!(names, vec!["a", "rn", sum, "n"]);
    assert_eq!(output[1].source, OutputSource::Column(5));
}

/// A frame is a part of a window's name but where it is the one an ordered window has anyway.
#[test]
fn a_window_is_named_with_its_frame() {
    let whole = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
    for (over, name) in [
        (
            "ORDER BY b ROWS 1 PRECEDING",
            "ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
        ),
        (
            "ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING",
            "ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING",
        ),
        (whole, whole),
        (
            "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
            whole,
        ),
        ("ORDER BY b RANGE UNBOUNDED PRECEDING", "ORDER BY b"),
        ("", ""),
    ] {
        let (_, output) = plan(&format!("SELECT sum(a) OVER ({over}) FROM x")).unwrap();
        assert_eq!(output[0].name, format!("sum(a) OVER ({name})"));
    }
}

#[test]
fn a_frame_ends_at_the_peers_by_default_and_as_written() {
    let frame = |over: &str| {
        let (logical, _) = plan(&format!("SELECT sum(a) OVER ({over}) FROM x")).unwrap();
        match windows(&logical)[0].function {
            WindowFunction::Aggregate { frame, .. } => frame,
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(frame("ORDER BY b"), Frame::Peers);
    assert_eq!(frame("PARTITION BY b"), Frame::PARTITION);
    assert_eq!(
        frame("ORDER BY b RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"),
        Frame::Peers
    );
    assert_eq!(
        frame("ORDER BY b ROWS UNBOUNDED PRECEDING"),
        Frame::Rows {
            start: None,
            end: Some(0)
        }
    );
    assert_eq!(
        frame("ORDER BY b ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"),
        Frame::PARTITION
    );
    let rows = |start, end| Frame::Rows { start, end };
    assert_eq!(
        frame("ORDER BY b ROWS 6 PRECEDING"),
        rows(Some(-6), Some(0))
    );
    assert_eq!(
        frame("ORDER BY b ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING"),
        rows(Some(-1), Some(2))
    );
    assert_eq!(
        frame("ORDER BY b ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING"),
        rows(None, Some(-1))
    );
    assert_eq!(
        frame("ORDER BY b ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"),
        rows(Some(0), None)
    );
    for over in [
        "ORDER BY b RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
        "ORDER BY b RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
    ] {
        assert_eq!(
            refusal(&format!("SELECT sum(a) OVER ({over}) FROM x")),
            FRAMES,
            "{over}"
        );
    }
    // A rank takes no frame.
    assert!(plan("SELECT rank() OVER (ORDER BY b ROWS 6 PRECEDING) FROM x").is_ok());
}

#[test]
fn windows_it_does_not_compute_are_refused() {
    for sql in [
        "SELECT count(DISTINCT a) OVER () FROM x",
        "SELECT nth_value(a, 2) OVER (ORDER BY a) FROM x",
    ] {
        assert_eq!(refusal(sql), FUNCTIONS, "{sql}");
    }
    for buckets in ["0", "-1", "NULL", "2.5", "a"] {
        let sql = format!("SELECT ntile({buckets}) OVER (ORDER BY a) FROM x");
        assert_eq!(refusal(&sql), BUCKETS, "{buckets}");
    }
    let not_a_number = "a window SUM or AVG of a column that is not a number";
    assert_eq!(refusal("SELECT avg(d) OVER () FROM x"), not_a_number);
    let grouped = "a window function in a grouped or aggregate query";
    assert_eq!(
        refusal("SELECT a, rank() OVER (ORDER BY count(*)) FROM x GROUP BY a"),
        grouped
    );
    assert_eq!(refusal("SELECT count(*), rank() OVER () FROM x"), grouped);
    // An unnamed expression over a window keeps DuckDB's name only where it stands.
    assert_eq!(
        refusal("SELECT a - row_number() OVER () FROM x"),
        "an expression the scan cannot compute"
    );
}

/// A named expression over a window reads it from a query nested for it
/// ([`super::super::super::lift`]), which runs as a step of a query job.
#[test]
fn an_expression_over_a_window_reads_it_from_a_nested_query() {
    assert_eq!(
        refusal("SELECT a - row_number() OVER () AS d FROM x"),
        "a CTE or derived table that groups, cuts or windows its rows, outside a query job"
    );
}

/// A window reads columns the scan computes, as any SELECT item and ORDER BY key may be, and
/// its own column follows all of them, whichever comes first.
#[test]
fn a_window_reads_computed_columns_and_follows_them() {
    let sql = "SELECT a + b AS p, rank() OVER (ORDER BY a * b DESC), b - a FROM x ORDER BY p";
    let (logical, output) = plan(sql).unwrap();
    assert_eq!(logical.columns, vec![0, 1]);
    let ids: Vec<u32> = logical.computed.iter().map(|column| column.id).collect();
    assert_eq!(ids, vec![5, 6, 7]);
    assert_eq!(logical.project(), Some(&[5, 8, 7][..]));
    assert_eq!(logical.sort, vec![key(5, false)]);
    assert_eq!(windows(&logical)[0].order, vec![key(6, true)]);
    assert_eq!(windows(&logical)[0].column, 8);
    assert_eq!(output[2].source, OutputSource::Column(7));
}

/// A windowed query is not merged into its reader, whose filter would run first: outside a job
/// that writes it as a table first, it is refused.
#[test]
fn a_reader_does_not_merge_a_windowed_query() {
    let sql = "SELECT a FROM (SELECT a, rank() OVER (ORDER BY b) AS r FROM x) WHERE r = 1";
    assert_eq!(
        refusal(sql),
        "a CTE or derived table that groups, cuts or windows its rows, outside a query job"
    );
}

/// LAG and LEAD read another row's value, a frame clause ignored, and a negative offset the
/// other's.
#[test]
fn lag_and_lead_shift_a_column() {
    let shift = |over: &str| {
        let (logical, _) = plan(&format!("SELECT {over} FROM x")).unwrap();
        windows(&logical)[0].function
    };
    let by = |column, by| WindowFunction::Shift {
        column,
        by,
        default: None,
    };
    assert_eq!(shift("lag(a) OVER (ORDER BY b)"), by(0, -1));
    assert_eq!(shift("lag(a, -2) OVER (ORDER BY b)"), by(0, 2));
    assert_eq!(shift("lag(d, 1) OVER (ORDER BY b)"), by(3, -1));
    assert_eq!(
        shift("lead(b, 3) OVER (PARTITION BY t ORDER BY a ROWS UNBOUNDED PRECEDING)"),
        by(1, 3)
    );
    for rows in ["b", "1.5"] {
        assert_eq!(
            refusal(&format!("SELECT lead(a, {rows}) OVER () FROM x")),
            "a LAG or LEAD but of a whole number of rows"
        );
    }
}

/// `IGNORE NULLS` and `RESPECT NULLS` are inside a window function's parentheses, as in DuckDB.
#[test]
fn ignore_nulls_is_of_first_value_and_last_value() {
    for over in [
        "lag(a IGNORE NULLS) OVER (ORDER BY b)",
        "lead(a, 2 IGNORE NULLS) OVER (ORDER BY b)",
        "max(a IGNORE NULLS) OVER (ORDER BY b)",
        "abs(a RESPECT NULLS)",
        "first_value(a IGNORE) OVER (ORDER BY b)",
        "first_value(a IGNORE NULLS)",
    ] {
        let sql = format!("SELECT {over} FROM x");
        assert!(parse_query(&sql).is_err() || plan(&sql).is_err(), "{over}");
    }
    let after = parse_query("SELECT first_value(a) IGNORE NULLS OVER (ORDER BY b) FROM x");
    assert!(after.unwrap_err().msg.contains("write it inside them"));
    let (_, output) = plan(
        "SELECT last_value(a IGNORE NULLS) OVER (ORDER BY b), lag(a RESPECT NULLS) OVER () FROM x",
    )
    .unwrap();
    let names: Vec<_> = output.iter().map(|column| &*column.name).collect();
    assert_eq!(
        names,
        [
            "last_value(a IGNORE NULLS) OVER (ORDER BY b)",
            "lag(a) OVER ()"
        ]
    );
}

/// FIRST_VALUE, LAST_VALUE, MIN and MAX read a row of their frame, which is SUM's: to the
/// peers when ordered, else the partition, or as written. Their values print as their column's.
/// Text is a value as any other.
#[test]
fn a_value_of_a_frame_is_a_row_it_picks() {
    let planned = |over: &str| {
        let (logical, output) = plan(&format!("SELECT {over} FROM x")).unwrap();
        (windows(&logical)[0].function, output[0].print)
    };
    let pick = |column, row, frame| WindowFunction::Pick { column, row, frame };
    let plain = |function| (function, Print::Plain);
    assert_eq!(
        planned("first_value(a) OVER (PARTITION BY t ORDER BY b)"),
        plain(pick(0, Pick::First, Frame::Peers))
    );
    let rows = |start, end| Frame::Rows { start, end };
    let after = "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING";
    assert_eq!(
        planned(&format!("last_value(a / 2) OVER (ORDER BY b {after})")),
        plain(pick(6, Pick::Last, rows(Some(0), None)))
    );
    assert_eq!(
        planned("max(a) OVER (ORDER BY b ROWS 6 PRECEDING)"),
        plain(pick(0, Pick::Greatest, rows(Some(-6), Some(0))))
    );
    assert_eq!(
        planned("min(d) OVER (PARTITION BY a)"),
        (pick(3, Pick::Least, Frame::PARTITION), Print::Date)
    );
    assert_eq!(
        planned("max(t) OVER (ORDER BY a)"),
        plain(pick(2, Pick::Greatest, Frame::Peers))
    );
    for (over, row) in [
        ("first_value(a RESPECT NULLS)", Pick::First),
        ("first_value(a IGNORE NULLS)", Pick::FirstPresent),
        ("last_value(a ignore nulls)", Pick::LastPresent),
    ] {
        let planned = planned(&format!("{over} OVER (ORDER BY b)"));
        assert_eq!(planned, plain(pick(0, row, Frame::Peers)), "{over}");
    }
}

/// A default is a column of its LAG's or LEAD's type, which the window reads too: an integer
/// cast for a float, a date's text its days. One DuckDB would round, or cast between other
/// types, is refused.
#[test]
fn a_shift_s_default_is_of_its_column_s_type() {
    let planned = |shift: &str| {
        let sql = format!("SELECT {shift} OVER (ORDER BY b) AS v FROM x");
        let (logical, output) = plan(&sql).unwrap();
        let window = windows(&logical)[0].clone();
        let WindowFunction::Shift { default, .. } = window.function else {
            panic!("{shift}: {window:?}");
        };
        assert!(window.inputs().any(|id| Some(id) == default), "{shift}");
        let of = (logical.computed.iter())
            .find(|column| Some(column.id) == default)
            .map(|column| column.expr.clone());
        (default, of, output[0].print)
    };
    assert_eq!(planned("lag(a, 1, b)"), (Some(1), None, Print::Plain));
    assert_eq!(planned("lag(d, 1, d)"), (Some(3), None, Print::Date));
    let int = |value| Some(ColumnExpr::Constant(Value::Int(value)));
    assert_eq!(planned("lag(a, 1, -1)").1, int(-1));
    assert_eq!(planned("lead(d, 1, '1970-01-03')").1, int(2));
    let none = Value::Text("none".to_string());
    assert_eq!(
        planned("lag(t, 1, 'none')").1,
        Some(ColumnExpr::Constant(none))
    );
    let (_, of, _) = planned("lag(a / 2, 1, 0)");
    assert!(matches!(
        of,
        Some(ColumnExpr::Cast {
            to: CastTo::Float,
            ..
        })
    ));
    for default in [
        "lag(a, 1, 0.5)",
        "lag(a, 1, d)",
        "lag(d, 1, a)",
        "lag(a, 1, t)",
        "lag(t, 1, 0)",
    ] {
        assert_eq!(
            refusal(&format!("SELECT {default} OVER () FROM x")),
            "a LAG or LEAD default of another type than its column",
            "{default}"
        );
    }
    assert!(plan("SELECT lag(d, 1, 5) OVER () FROM x").is_err());
    // A computed DECIMAL is held in a double, which does not say its places.
    for default in ["lag(a * 0.5, 1, 0.35)", "lead(a + 0.1, 2, a * 0.35)"] {
        let refused = refusal(&format!("SELECT {default} OVER () FROM x"));
        assert!(refused.contains("a computed DECIMAL"), "{refused}");
    }
    planned("lag(a * 0.5, 1, 0)");
    planned("lag(a * 5e-1, 1, 0.35)");
}

/// A SUM of a DECIMAL is one of its digits, and prints as it; its AVG is a double, of the values
/// its scale says they are. Neither takes a DATE.
#[test]
fn a_windows_sum_and_avg_of_a_decimal_are_as_the_aggregates_are() {
    let mut columns = columns();
    columns.push(Column {
        name: "m",
        print: Print::Decimal { scale: 2 },
        ..columns[0]
    });
    let query = parse_query("SELECT sum(m) OVER (), avg(m) OVER () FROM x").unwrap();
    let (logical, output) = plan_query(&query, &columns).unwrap();
    let of = |at: usize| match windows(&logical)[at].function {
        WindowFunction::Aggregate { of, .. } => of,
        other => panic!("{other:?}"),
    };
    assert_eq!(of(0), WindowAggregate::Sum(4));
    assert_eq!(
        of(1),
        WindowAggregate::Avg {
            column: 4,
            scale: 2
        }
    );
    assert_eq!(output[0].print, Print::Decimal { scale: 2 });
    assert_eq!(output[1].print, Print::Plain);
}
