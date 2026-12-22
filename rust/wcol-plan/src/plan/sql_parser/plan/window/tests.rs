use super::super::{plan_query, Body, Column, OutputSource, WcolLogicalPlan};
use super::*;
use crate::plan::sql_parser::{parse_sql_v0, unnest, FrameBound, OutputItem};

/// `a` and `b` integers, `t` text, `d` a DATE.
fn columns() -> Vec<Column<'static>> {
    let column = |name, kind, print| Column {
        name,
        kind,
        integer: kind == ColumnKind::Number,
        float: false,
        print,
        side: None,
    };
    vec![
        column("a", ColumnKind::Number, Print::Plain),
        column("b", ColumnKind::Number, Print::Plain),
        column("t", ColumnKind::Text, Print::Plain),
        column("d", ColumnKind::Number, Print::Date),
    ]
}

fn plan(sql: &str) -> Result<(WcolLogicalPlan, Vec<OutputItem>), PlanError> {
    let query = unnest(parse_sql_v0(sql).unwrap(), Box::leak(Box::default()))?;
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
        descending,
        nulls_first: false,
    }
}

#[test]
fn over_parses_partition_order_and_frame() {
    let sql = "SELECT sum(b) OVER (PARTITION BY a, t ORDER BY b DESC ROWS BETWEEN 6 PRECEDING \
               AND UNBOUNDED FOLLOWING) w, row_number() OVER () FROM x";
    let query = parse_sql_v0(sql).unwrap();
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
    assert!(window.order[0].desc);
    let frame = window.frame.unwrap();
    assert!(frame.rows);
    assert_eq!(
        (frame.start, frame.end),
        (FrameBound::Preceding(6), FrameBound::UnboundedFollowing)
    );
    assert_eq!(query.select[0].alias.unwrap().0, "w");
    assert!(matches!(&query.select[1].expr, Expr::Window(w) if w.frame.is_none()));
    let short = parse_sql_v0("SELECT count(*) OVER (ORDER BY a RANGE UNBOUNDED PRECEDING) FROM x");
    let Expr::Window(window) = &short.unwrap().select[0].expr else {
        panic!("not a window");
    };
    let frame = window.frame.unwrap();
    assert_eq!(
        (frame.rows, frame.start, frame.end),
        (
            false,
            FrameBound::UnboundedPreceding,
            FrameBound::CurrentRow
        )
    );
    assert!(parse_sql_v0("SELECT rank() OVER (ROWS 3 FOLLOWING AND) FROM x").is_err());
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
            function: WindowFunction::RowNumber,
            partition: vec![2],
            order: vec![key(1, true)],
            at_most: None,
        }
    );
    let functions: Vec<_> = made[1..].iter().map(|w| w.function).collect();
    assert_eq!(
        functions,
        vec![
            WindowFunction::Aggregate {
                kind: AggKind::Sum,
                column: Some(1),
                frame: Frame::Rows {
                    start: None,
                    end: Some(0)
                }
            },
            WindowFunction::Aggregate {
                kind: AggKind::CountStar,
                column: None,
                frame: Frame::PARTITION
            },
        ]
    );
    let names: Vec<_> = output.iter().map(|item| item.name.as_str()).collect();
    assert_eq!(names, vec!["a", "rn", "sum(b) OVER (ORDER BY a)", "n"]);
    assert_eq!(output[1].source, OutputSource::Column(5));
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
        "ORDER BY b ROWS BETWEEN UNBOUNDED FOLLOWING AND CURRENT ROW",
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
        "SELECT min(a) OVER () FROM x",
        "SELECT count(DISTINCT a) OVER () FROM x",
        "SELECT ntile(4) OVER (ORDER BY a) FROM x",
    ] {
        assert_eq!(refusal(sql), FUNCTIONS, "{sql}");
    }
    let not_a_number = "a window SUM or AVG of a column that is not a plain number";
    assert_eq!(refusal("SELECT sum(t) OVER () FROM x"), not_a_number);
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

/// LAG and LEAD read another row's value, a frame clause ignored; a MIN or MAX of the one row
/// `k` before is LAG's `k`, and a SUM of it a frame. Text, a default or a negative offset are
/// refused.
#[test]
fn lag_lead_and_the_row_k_before_shift_a_column() {
    let shift = |over: &str| {
        let (logical, _) = plan(&format!("SELECT {over} FROM x")).unwrap();
        windows(&logical)[0].function
    };
    let by = |column, by| WindowFunction::Shift { column, by };
    assert_eq!(shift("lag(a) OVER (ORDER BY b)"), by(0, -1));
    assert_eq!(
        shift("lead(b, 3) OVER (PARTITION BY t ORDER BY a ROWS UNBOUNDED PRECEDING)"),
        by(1, 3)
    );
    let before = "OVER (ORDER BY b ROWS BETWEEN 2 PRECEDING AND 2 PRECEDING)";
    assert_eq!(shift(&format!("max(a) {before}")), by(0, -2));
    assert_eq!(shift(&format!("min(a / 2) {before}")), by(6, -2));
    let summed = WindowFunction::Aggregate {
        kind: AggKind::Sum,
        column: Some(0),
        frame: Frame::Rows {
            start: Some(-2),
            end: Some(-2),
        },
    };
    assert_eq!(shift(&format!("sum(a) {before}")), summed);
    let not_a_number = "a window LAG or LEAD of a column that is not a plain number";
    for sql in [
        "SELECT lag(t) OVER (ORDER BY a) FROM x",
        "SELECT lead(d) OVER (ORDER BY a) FROM x",
        &format!("SELECT max(t) {before} FROM x"),
    ] {
        assert_eq!(refusal(sql), not_a_number, "{sql}");
    }
    let offset = "a LAG or LEAD but of a whole number of rows, without a default";
    assert_eq!(refusal("SELECT lag(a, 1, 0) OVER () FROM x"), offset);
    assert_eq!(refusal("SELECT lead(a, b) OVER () FROM x"), offset);
    assert_eq!(
        refusal("SELECT max(a) OVER (ORDER BY b ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) FROM x"),
        FUNCTIONS
    );
}
