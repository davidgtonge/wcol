use super::*;
use crate::plan::job_plan::plan_with;
use crate::plan::physical_plan::PhysicalPlannerConfig;
use crate::plan::union_table::written_columns;
use std::path::PathBuf;
use wcol_data::catalog::PhysicalType;
use wcol_data::error::ErrorClass;

fn held(physical: PhysicalType, logical: Logical) -> CatalogColumn {
    CatalogColumn {
        name: "held".into(),
        physical,
        type_length: 0,
        logical,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    }
}

/// A row query's file types each column as its result prints: the catalog says how a scan
/// holds a computed column, an INT64 of no logical type, and its print what that integer is.
#[test]
fn a_row_export_types_a_column_as_it_prints() {
    let millis = Logical::Timestamp {
        unit: TimeUnit::Millis,
        utc: false,
    };
    let decimal = Logical::Decimal {
        precision: 4,
        scale: 2,
    };
    let cases = [
        // Computed: a DATE narrows to the INT32 Parquet stores one in.
        (
            (PhysicalType::Int64, Logical::None),
            Print::Date,
            (PhysicalType::Int32, Logical::Date),
        ),
        (
            (PhysicalType::Int64, Logical::None),
            print(millis, PhysicalType::Int64),
            (PhysicalType::Int64, millis),
        ),
        (
            (PhysicalType::Int64, Logical::None),
            Print::Plain,
            (PhysicalType::Int64, Logical::None),
        ),
        // Scanned: as the file types it, a text's annotation and a DECIMAL's digits kept.
        (
            (PhysicalType::Int32, Logical::Date),
            Print::Date,
            (PhysicalType::Int32, Logical::Date),
        ),
        (
            (PhysicalType::Int64, millis),
            print(millis, PhysicalType::Int64),
            (PhysicalType::Int64, millis),
        ),
        (
            (PhysicalType::ByteArray, Logical::String),
            Print::Plain,
            (PhysicalType::ByteArray, Logical::String),
        ),
        (
            (PhysicalType::Int32, decimal),
            print(decimal, PhysicalType::Int32),
            (PhysicalType::Int32, decimal),
        ),
    ];
    for ((physical, logical), print, typed) in cases {
        let result = ResultColumn {
            name: "x".into(),
            column: 0,
            print,
        };
        let export = row_export(&[held(physical, logical)], &[], &[result]).unwrap();
        let [column] = export.as_slice() else {
            panic!("one column, not {export:?}");
        };
        assert_eq!((column.physical, column.logical), typed, "{print:?}");
        assert_eq!((column.name.as_str(), column.optional), ("x", true));
    }
}

/// A root of window tasks is told which columns of their rows are integer sums, which a task
/// sends as text where one outgrew `i64`: not a float's sum, a count, or a column's own values.
#[test]
fn a_window_root_is_told_its_integer_sums() {
    use wcol_exec::program::types::{Frame, Rank};
    let catalog = [
        held(PhysicalType::Int64, Logical::None),
        held(PhysicalType::Double, Logical::None),
    ];
    let window = |column: u32, function: WindowFunction| Window {
        column,
        function,
        partition: vec![0],
        order: Vec::new(),
    };
    let aggregate = |of| WindowFunction::Aggregate {
        of,
        frame: Frame::PARTITION,
    };
    let windows = [
        window(7, aggregate(WindowAggregate::Sum(0))),
        window(8, aggregate(WindowAggregate::Sum(1))),
        window(9, aggregate(WindowAggregate::Count(0))),
        window(
            10,
            WindowFunction::Rank {
                rank: Rank::RowNumber,
                at_most: None,
            },
        ),
    ];
    let rows = window_root_rows(&windows, &catalog).unwrap();
    assert_eq!(rows, RowsInput::Sent { sums: vec![7] });
    let none = window_root_rows(&windows[1..], &catalog).unwrap();
    assert_eq!(none, RowsInput::PLAIN);
    // A sum of a column the catalog lacks is no float: the planner mistook its own columns.
    let lacking = [window(7, aggregate(WindowAggregate::Sum(2)))];
    let error = window_root_rows(&lacking, &catalog).unwrap_err();
    let said = "window column 2 is not in the catalog";
    assert_eq!((error.class(), error.as_str()), (ErrorClass::Bug, said));
}

/// How the export of `sql`, over a file with a column of each type, holds its one column.
fn exported_as(sql: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/types/duckdb_types.parquet");
    let footer = wcol_parquet::open_plan(&path).unwrap().1;
    let config = PhysicalPlannerConfig {
        sink: Sink::Parquet(ExportFormat::plain(1024)),
        max_nodes: 2,
        ..PhysicalPlannerConfig::default()
    };
    let (mut exec, ..) =
        plan_with(sql, ("t", &footer), 1024, &config).unwrap_or_else(|err| panic!("{sql}: {err}"));
    let written = written_columns(&mut exec);
    let [column] = written[0].as_slice() else {
        panic!("{sql}: {written:?}");
    };
    assert!(written.iter().all(|other| **other == *written[0]), "{sql}");
    let width = match column.physical {
        PhysicalType::FixedLenByteArray => format!("({})", column.type_length),
        _ => String::new(),
    };
    let or_null = if column.optional { " or NULL" } else { "" };
    let means = match column.logical {
        Logical::None => String::new(),
        logical => format!(" {logical}"),
    };
    format!("{:?}{width}{means}{or_null}", column.physical)
}

/// Each kind of result column, of each type that it may have, below the rows that it is of.
const COLUMNS: &str = "
  FROM t
    i -> Int64 INT(64, signed) or NULL
    i32 -> Int32 INT(32, signed) or NULL
    bo -> Boolean or NULL
    f -> Double or NULL
    s -> ByteArray STRING or NULL
    j -> ByteArray JSON or NULL
    uuid -> FixedLenByteArray(16) UUID or NULL
    d -> Int32 DATE or NULL
    t -> Int64 TIME(MICROS, local) or NULL
    ts -> Int64 TIMESTAMP(MICROS, local) or NULL
    ts_ms -> Int64 TIMESTAMP(MILLIS, local) or NULL
    tz -> Int64 TIMESTAMP(MICROS, UTC) or NULL
    dec4 -> Int32 DECIMAL(4, 2) or NULL
    dec18 -> Int64 DECIMAL(18, 3) or NULL
    u32 -> Int32 INT(32, unsigned) or NULL
    i32 + 1 -> Int64 or NULL
    i32 * 2 -> Int64 or NULL
    i32 % 2 -> Int64 or NULL
    i32 / 2 -> Double or NULL
    f * 2 -> Double or NULL
    -f -> Double or NULL
    lower(s) -> ByteArray or NULL
    length(s) -> Int64 or NULL
    s || 'x' -> ByteArray or NULL
    dec4 * 2 -> Int64 DECIMAL(18, 2) or NULL
    dec4 + 1 -> Int64 DECIMAL(18, 2) or NULL
    dec4 * 0.5 -> Int64 DECIMAL(18, 3) or NULL
    dec4 / 2 -> Double or NULL
    CAST(ts AS DATE) -> Int32 DATE or NULL
    date_trunc('month', ts_ms) -> Int64 TIMESTAMP(MILLIS, local) or NULL
    extract(year FROM d) -> Int64 or NULL
    CASE WHEN bo THEN i32 END -> Int64 or NULL
    coalesce(f, 0) -> Double or NULL
    coalesce(d, DATE '2000-01-01') -> Int32 DATE or NULL
    abs(i32) -> Int64 or NULL
    floor(f) -> Double or NULL
    sqrt(i32) -> Double or NULL
    round(f, 1) -> Double or NULL
    CAST(i32 AS DOUBLE) -> Double or NULL
    CAST(f AS BIGINT) -> Int64 or NULL
    TRY_CAST(f AS INTEGER) -> Int64 or NULL
    1 -> Int64
    1.5 -> Double
    'x' -> ByteArray
    DATE '2000-01-01' -> Int32 DATE
    row_number() OVER (ORDER BY i) -> Int64
    rank() OVER (ORDER BY i) -> Int64
    ntile(2) OVER (ORDER BY i) -> Int64
    percent_rank() OVER (ORDER BY i) -> Double
    cume_dist() OVER (ORDER BY i) -> Double
    COUNT(*) OVER () -> Int64
    COUNT(s) OVER () -> Int64
    SUM(i32) OVER () -> Int64 or NULL
    SUM(bo) OVER () -> Int64 or NULL
    SUM(f) OVER () -> Double or NULL
    AVG(i32) OVER () -> Double or NULL
    AVG(f) OVER () -> Double or NULL
    lag(i32) OVER (ORDER BY i) -> Int64 INT(32, signed) or NULL
    lag(i) OVER (ORDER BY i) -> Int64 INT(64, signed) or NULL
    lag(f) OVER (ORDER BY i) -> Double or NULL
    lag(bo) OVER (ORDER BY i) -> Boolean or NULL
    lag(d) OVER (ORDER BY i) -> Int32 DATE or NULL
    lag(ts_ms) OVER (ORDER BY i) -> Int64 TIMESTAMP(MILLIS, local) or NULL
    lag(dec4) OVER (ORDER BY i) -> Int64 DECIMAL(4, 2) or NULL
    lag(dec18) OVER (ORDER BY i) -> Int64 DECIMAL(18, 3) or NULL
    MIN(i32) OVER (ORDER BY i) -> Int64 INT(32, signed) or NULL
    MIN(i) OVER (ORDER BY i) -> Int64 INT(64, signed) or NULL
    MIN(f) OVER (ORDER BY i) -> Double or NULL
    MIN(bo) OVER (ORDER BY i) -> Boolean or NULL
    MIN(d) OVER (ORDER BY i) -> Int32 DATE or NULL
    MIN(ts_ms) OVER (ORDER BY i) -> Int64 TIMESTAMP(MILLIS, local) or NULL
    MIN(dec4) OVER (ORDER BY i) -> Int64 DECIMAL(4, 2) or NULL
    MIN(dec18) OVER (ORDER BY i) -> Int64 DECIMAL(18, 3) or NULL
    first_value(i32) OVER (ORDER BY i) -> Int64 INT(32, signed) or NULL
    last_value(d) OVER (ORDER BY i) -> Int32 DATE or NULL
  FROM t GROUP BY 1
    i -> Int64 or NULL
    i32 -> Int32 or NULL
    bo -> Boolean or NULL
    f -> Double or NULL
    s -> ByteArray or NULL
    j -> ByteArray or NULL
    uuid -> FixedLenByteArray(16) UUID or NULL
    d -> Int32 DATE or NULL
    t -> Int64 TIME(MICROS, local) or NULL
    ts_ms -> Int64 TIMESTAMP(MILLIS, local) or NULL
    dec4 -> Int32 DECIMAL(9, 2) or NULL
    dec18 -> Int64 DECIMAL(18, 3) or NULL
    i32 + 1 -> Int64 or NULL
    f * 2 -> Double or NULL
    lower(s) -> ByteArray or NULL
    CAST(ts AS DATE) -> Int32 DATE or NULL
    dec4 * 2 -> Int64 DECIMAL(18, 2) or NULL
  FROM t GROUP BY i
    COUNT(*) -> Int64
    COUNT(s) -> Int64
    COUNT(DISTINCT i) -> Int64
    SUM(i32) -> Int64 or NULL
    SUM(i) -> Int64 or NULL
    SUM(bo) -> Int64 or NULL
    SUM(f) -> Double or NULL
    SUM(dec4) -> Int64 DECIMAL(18, 2) or NULL
    SUM(i32 + 1) -> Int64 or NULL
    SUM(i32 * 2) -> Int64 or NULL
    AVG(i32) -> Double or NULL
    AVG(f) -> Double or NULL
    AVG(dec4) -> Double or NULL
    stddev(f) -> Double or NULL
    var_pop(i32) -> Double or NULL
    corr(i, f) -> Double or NULL
    MIN(i) -> Int64 or NULL
    MIN(i32) -> Int64 or NULL
    MIN(bo) -> Boolean or NULL
    MIN(f) -> Double or NULL
    MIN(s) -> ByteArray or NULL
    MIN(j) -> ByteArray or NULL
    MIN(uuid) -> FixedLenByteArray(16) UUID or NULL
    MIN(d) -> Int32 DATE or NULL
    MIN(t) -> Int64 TIME(MICROS, local) or NULL
    MIN(ts_ms) -> Int64 TIMESTAMP(MILLIS, local) or NULL
    MIN(dec4) -> Int64 DECIMAL(18, 2) or NULL
    MIN(dec18) -> Int64 DECIMAL(18, 3) or NULL
    MAX(CAST(ts AS DATE)) -> Int32 DATE or NULL
    MAX(i32 + 1) -> Int64 or NULL
    SUM(i32) + 1 -> Int64 or NULL
    SUM(i32 + 1) * 2 -> Int64 or NULL
    SUM(f) + 1 -> Double or NULL
    SUM(f) - SUM(i32) -> Double or NULL
    SUM(i32) / 2 -> Double or NULL
    SUM(i32) / COUNT(*) -> Double or NULL
    AVG(i32) * 2 -> Double or NULL
    round(AVG(f), 1) -> Double or NULL
    nullif(SUM(i32), 0) -> Int64 or NULL
    nullif(SUM(i32), 0.5) -> Int64 or NULL
    coalesce(SUM(i32), 0) -> Int64 or NULL
    coalesce(SUM(i32), 0.5) -> Double or NULL
    SUM(dec4) + 1 -> Int64 DECIMAL(18, 2) or NULL
    SUM(dec4) / 2 -> Double or NULL
    SUM(dec4) * COUNT(*) -> Int64 DECIMAL(18, 2) or NULL
    CAST(SUM(i32) AS DOUBLE) -> Double or NULL
  FROM t
    SUM(i) -> Int64 or NULL
  FROM t GROUP BY i, i32
    i32 + i -> Int64 or NULL
  FROM t GROUP BY i, i + 1
    i + 1 -> Int64 or NULL
  FROM t GROUP BY i32, i32 + 1
    i32 + 1 -> Int64 or NULL
  FROM t GROUP BY i, DATE '2000-01-01'
    DATE '2000-01-01' -> Int32 DATE or NULL
  FROM t ORDER BY i LIMIT 3
    i32 -> Int32 INT(32, signed) or NULL";

#[test]
fn every_kind_of_result_column_is_held_as_its_values_are() {
    let mut from = "";
    for line in COLUMNS.trim().lines().map(str::trim) {
        match line.split_once(" -> ") {
            None => from = line,
            Some((item, held)) => {
                let sql = format!("SELECT {item} AS x {from}");
                assert_eq!(exported_as(&sql), held, "{sql}");
            }
        }
    }
}

#[test]
fn a_time_in_seconds_is_not_exported_as_it_is() {
    let of = |unit| OutputItem {
        name: "x".into(),
        source: crate::plan::sql_parser::OutputSource::Column(0),
        print: Print::Timestamp { unit, utc: false },
        number: None,
    };
    assert!(check_exported(&[of(TimeUnit::Millis)]).is_ok());
    let refused = check_exported(&[of(TimeUnit::Seconds)]).unwrap_err();
    assert!(refused.as_str().contains("write CAST(.. AS TIMESTAMP)"));
}
