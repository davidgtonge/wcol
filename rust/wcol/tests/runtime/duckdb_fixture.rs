//! A DuckDB-written file through a job's scan, checked against DuckDB's answers.
//!
//! `tests/fixtures/duckdb_rle_padding.parquet` has 10 000 rows (DuckDB rounds the requested
//! row groups up to 4 096 rows): `d` is INTEGER (RLE_DICTIONARY, 50 values), `p` BIGINT
//! (PLAIN); both nullable in the schema with no NULLs, like ClickBench `hits`. A page's
//! value stream can end before the decoder sees its last run finish; row groups must
//! still complete once every row has its value.
//!
//! `tests/fixtures/duckdb_nulls.parquet` is the same shape with real NULLs: `d` is NULL on
//! every 17th row and `p` on every 23rd, so definition levels are mixed.
//!
//! `tests/fixtures/limits/duckdb_limits.parquet` holds integers at their limits ([`limits`]),
//! in a folder of its own, as the Parquet crate checks every page of the files beside it.
//!
//! `tests/fixtures/types/duckdb_types.parquet` holds a column of each logical type DuckDB
//! writes, in one row group of 40 rows, NULL on every row where `i % 7 = 3` ([`TYPES`]).

#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;

use duckdb::duckdb_answers;
use jobs::{fixture_path, json_body, native_answer, plan, same_answer};
use serde_json::{json, Value};
use wcol::run_native::{run_native, Order, Source};
use wcol_plan::plan::job_plan::JobPlan;

const LIMITS: &str = "limits/duckdb_limits.parquet";

/// Written by DuckDB 1.3.2 from `range(40) t(i)`, each column NULL where `i % 7 = 3`:
///
/// ```sql
/// CREATE TYPE mood AS ENUM ('calm', 'busy', 'idle');
/// COPY (SELECT i::BIGINT AS i,
///   (i * 3 - 60)::TINYINT AS i8, (i * 800 - 32000)::SMALLINT AS i16,
///   (i * 50000000 - 2000000000)::INTEGER AS i32,
///   (i * 200000000000000000 - 9000000000000000000)::BIGINT AS i64,
///   (i * 6)::UTINYINT AS u8, (i * 1600)::USMALLINT AS u16, (i * 50000000)::UINTEGER AS u32,
///   (i * 200000000000000000)::UBIGINT AS u64, (2147483630 + i)::UINTEGER AS u32_big,
///   (9223372036854775790::UBIGINT + i::UBIGINT) AS u64_big,
///   'name ' || (i % 6) AS s, (['calm', 'busy', 'idle'])[i % 3 + 1]::mood AS e,
///   ('{"k":' || (i % 4) || '}')::JSON AS j, ('b' || (i % 5))::BLOB AS b, i / 4 AS f,
///   i % 2 = 0 AS bo, DATE '1969-12-25' + ((i % 9) * 400)::INTEGER AS d,
///   TIME '00:00:00.000001' + INTERVAL (i * 2017) SECOND + INTERVAL (i * 13) MILLISECOND AS t,
///   TIMESTAMP '1969-12-31 23:59:58.5' + INTERVAL (i % 6 * 86400 * 97 + i) SECOND
///     + INTERVAL (i * 7) MICROSECOND AS ts,
///   (TIMESTAMP '2001-02-03 04:05:06' + INTERVAL (i % 5 * 3600) SECOND
///     + INTERVAL (i * 3) MILLISECOND)::TIMESTAMP_MS AS ts_ms,
///   TIMESTAMP_NS '2262-04-11 23:47:16.854775' - INTERVAL (i * 86400 * 30) SECOND AS ts_ns,
///   TIMESTAMPTZ '2020-06-01 12:00:00+00' + INTERVAL (i % 4 * 1800) SECOND AS tz,
///   (((i % 8) * 123 - 500) / 100)::DECIMAL(4,2) AS dec4,
///   (((i % 10) * 123456789012345 - 555555555555555)::DECIMAL(18,0) / 1000)::DECIMAL(18,3)
///     AS dec18,
///   (i * 1.5)::DECIMAL(30,5) AS dec30, md5((i % 5)::VARCHAR)::UUID AS uuid,
///   INTERVAL (i) DAY AS iv, {'x': i} AS st, [i, i + 1] AS l
/// FROM range(40) t(i)) TO 'duckdb_types.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 16);
/// ```
///
/// (each expression but `i`'s wrapped in `CASE WHEN i % 7 = 3 THEN NULL ELSE … END`). DuckDB
/// writes `u32` and `u64` with statistics below the sign bit, and `u32_big` and `u64_big` with
/// statistics across it; `e` as UTF8, `b` without an annotation, `ts_ns` in microseconds.
const TYPES: &str = "types/duckdb_types.parquet";

/// The rows of `sql` over fixture `name`, its scan reading batches of `batch_rows` rows.
fn rows(name: &str, sql: &str, batch_rows: u32) -> Vec<Value> {
    let file = std::fs::read(fixture_path(name)).unwrap();
    let plan = plan(&json_body(sql, ""), &[&file], 1, batch_rows).unwrap();
    let answer: Value = serde_json::from_str(&native_answer(&file, &plan, Order::Tiers)).unwrap();
    answer["rows"].as_array().unwrap().clone()
}

/// The count of the group whose key is `key`, if there is one.
fn count_of(groups: &[Value], key: Value) -> Option<i64> {
    groups
        .iter()
        .find(|group| group[0] == key)
        .map(|group| group[1].as_i64().unwrap())
}

#[test]
fn aggregates_match_duckdb_across_row_groups() {
    // DuckDB: count(*)=10000 count(d)=10000 sum(d)=245000 count(p)=10000
    //         sum(p)=21471420284490 min(p)=0 max(p)=4294646785
    let sql = "SELECT COUNT(*), COUNT(d), SUM(d), COUNT(p), SUM(p), MIN(p), MAX(p) FROM t";
    for batch_rows in [7, 1024, 4096] {
        assert_eq!(
            rows("duckdb_rle_padding.parquet", sql, batch_rows),
            [json!([
                10000,
                10000,
                245000,
                10000,
                21471420284490i64,
                0,
                4294646785i64
            ])],
            "batch {batch_rows}"
        );
    }
}

#[test]
fn dictionary_group_by_matches_duckdb() {
    // DuckDB: 50 groups; rows with d = 7: 200.
    let groups = rows(
        "duckdb_rle_padding.parquet",
        "SELECT d, COUNT(*) FROM t GROUP BY d",
        1024,
    );
    assert_eq!(groups.len(), 50);
    assert_eq!(count_of(&groups, Value::Null), None);
    assert_eq!(count_of(&groups, json!(7)), Some(200));
}

#[test]
fn nullable_columns_with_nulls_match_duckdb() {
    // DuckDB: count(*)=10000 count(d)=9411 sum(d)=230628 count(p)=9565
    //         sum(p)=20542334111913 min(p)=436797 max(p)=4294646785
    let sql = "SELECT COUNT(*), COUNT(d), SUM(d), COUNT(p), SUM(p), MIN(p), MAX(p) FROM t";
    for batch_rows in [7, 1024, 4096] {
        assert_eq!(
            rows("duckdb_nulls.parquet", sql, batch_rows),
            [json!([
                10000,
                9411,
                230628,
                9565,
                20542334111913i64,
                436797,
                4294646785i64
            ])],
            "batch {batch_rows}"
        );
    }
}

#[test]
fn null_group_key_matches_duckdb() {
    // DuckDB: 51 groups (50 values + NULL); d IS NULL: 589 rows, d = 7: 188 rows.
    let groups = rows(
        "duckdb_nulls.parquet",
        "SELECT d, COUNT(*) FROM t GROUP BY d",
        1024,
    );
    assert_eq!(groups.len(), 51);
    assert_eq!(count_of(&groups, Value::Null), Some(589));
    assert_eq!(count_of(&groups, json!(7)), Some(188));
}

#[test]
fn a_computed_column_is_null_where_its_input_is() {
    // From the DuckDB answers above: d - 1 has d's 51 groups, NULL among them, and the
    // aggregates of p - 1 and d + 1 skip the rows where p and d are NULL.
    let groups = rows(
        "duckdb_nulls.parquet",
        "SELECT d - 1, COUNT(*) FROM t GROUP BY d - 1",
        1024,
    );
    assert_eq!(groups.len(), 51);
    assert_eq!(count_of(&groups, Value::Null), Some(589));
    assert_eq!(count_of(&groups, json!(6)), Some(188));
    let sql = "SELECT COUNT(d + 1), SUM(d + 1), MIN(p - 1), MAX(p - 1) FROM t";
    for batch_rows in [7, 1024, 4096] {
        assert_eq!(
            rows("duckdb_nulls.parquet", sql, batch_rows),
            [json!([9411, 230628 + 9411, 436796, 4294646784i64])],
            "batch {batch_rows}"
        );
    }
}

/// `duckdb_limits.parquet`'s rows, written by DuckDB from `range(30)`: for each `i`, `g` is
/// `i % 3` (BIGINT); `s` (SMALLINT) is 32767 for even `i` and -32768 for odd, NULL where `g`
/// is 2; `b` (BIGINT) is `i64::MAX - i` for even `i` and `i64::MIN + i` for odd, NULL where
/// `g` is 2 or 5 divides `i`.
fn limits() -> Vec<(i64, Option<i64>, Option<i64>)> {
    (0..30)
        .map(|i| {
            let (g, even) = (i % 3, i % 2 == 0);
            let s = (g != 2).then_some(if even { 32767 } else { -32768 });
            let b =
                (g != 2 && i % 5 != 0).then_some(if even { i64::MAX - i } else { i64::MIN + i });
            (g, s, b)
        })
        .collect()
}

/// The exact sum of each of `values` plus `k`, as a job's JSON prints it: NULL with no
/// values, and text past JavaScript's largest exact integer.
fn sum_plus(values: impl Iterator<Item = Option<i64>>, k: i64) -> Value {
    let sum = values
        .flatten()
        .map(|x| i128::from(x) + i128::from(k))
        .reduce(|a, b| a + b);
    match sum {
        None => Value::Null,
        Some(sum) if sum.unsigned_abs() < 1 << 53 => json!(sum as i64),
        Some(sum) => json!(sum.to_string()),
    }
}

/// A SUM of an integer column plus an integer from -128 to 127 adds it to each value in
/// `i128`, past the column's own type and past INT64, and checks no row's `x + k`: SMALLINT
/// and BIGINT at their limits, in groups and with none, NULL over only NULLs or no rows.
/// (DuckDB checks each row's `x + k` at its type, unless an ungrouped SUM adds a constant.)
#[test]
fn sums_plus_a_small_constant_are_exact_at_the_integer_limits() {
    let rows_of = |g: i64| limits().into_iter().filter(move |row| row.0 == g);
    let grouped = (0..3).map(|g| {
        let s = || rows_of(g).map(|row| row.1);
        let b = || rows_of(g).map(|row| row.2);
        json!([
            g,
            sum_plus(s(), 1),
            sum_plus(s(), -128),
            sum_plus(b(), 127),
            sum_plus(b(), -128)
        ])
    });
    let positive = || limits().into_iter().map(|row| row.2.filter(|&b| b > 0));
    let cases = [
        (
            "SELECT g, SUM(s + 1) AS a, SUM(s - 128) AS m, SUM(b + 127) AS c, SUM(b - 128) AS d \
             FROM t GROUP BY g ORDER BY g",
            grouped.collect::<Vec<_>>(),
        ),
        (
            "SELECT SUM(b + 1) AS a, SUM(b - 128) AS m, SUM(b) AS f FROM t WHERE b > 0",
            vec![json!([
                sum_plus(positive(), 1),
                sum_plus(positive(), -128),
                sum_plus(positive(), 0)
            ])],
        ),
        (
            "SELECT SUM(s + 1) AS a, SUM(b - 128) AS m FROM t WHERE g = 7",
            vec![json!([null, null])],
        ),
    ];
    for (sql, expected) in cases {
        for batch_rows in [7, 1024] {
            assert_eq!(rows(LIMITS, sql, batch_rows), expected, "{sql}");
        }
    }
}

/// A larger integer is added in the column's type, and a row past it fails the scan, as
/// before sums shared a column's SUM and COUNT.
#[test]
fn a_sum_plus_a_larger_constant_fails_past_its_columns_width() {
    let file = std::fs::read(fixture_path(LIMITS)).unwrap();
    for sql in [
        "SELECT SUM(b + 1000) AS a FROM t",
        "SELECT g, SUM(b - 129) AS a FROM t GROUP BY g",
    ] {
        let Ok(JobPlan::Json { exec, .. }) = plan(&json_body(sql, ""), &[&file], 1, 1024) else {
            panic!("{sql}: expected a json plan");
        };
        let run = run_native(
            &exec,
            &[Source::Memory(&file)],
            Order::Tiers,
            u64::MAX,
            |_| Vec::new(),
        );
        let err = format!("{:?}", run.err());
        assert!(err.contains("overflows its column's width"), "{sql}: {err}");
    }
}

/// A query reading a column of a type WCOL does not read as its file means it fails as it is
/// planned, naming the column and its type, even where the footer alone would answer it.
#[test]
fn columns_of_types_wcol_does_not_read_are_refused_as_planned() {
    let file = std::fs::read(fixture_path(TYPES)).unwrap();
    let unread = "is INT(32, unsigned), and its statistics do not prove every value below 2^31";
    for (sql, why) in [
        (
            "SELECT MIN(dec30), MAX(dec30) FROM t",
            "column dec30 is DECIMAL(30, 5) in FIXED_LEN_BYTE_ARRAY",
        ),
        (
            "SELECT iv, COUNT(*) FROM t GROUP BY iv",
            "column iv is INTERVAL in FIXED_LEN_BYTE_ARRAY",
        ),
        ("SELECT MAX(u32_big) FROM t", unread),
        ("SELECT MIN(u64_big) FROM t", "below 2^63"),
        ("SELECT * FROM t", "column u32_big"),
    ] {
        let err = plan(&json_body(sql, ""), &[&file], 1, 1024)
            .err()
            .unwrap_or_else(|| panic!("{sql} was planned"));
        assert!(
            err.contains("WCOL cannot run this job") && err.contains(why),
            "{sql}: {err}"
        );
    }
    // A leaf is named by its path: `st`'s `x` is `st.x`, and no column is named `x`.
    let err = plan(&json_body("SELECT COUNT(x) FROM t", ""), &[&file], 1, 1024).err();
    assert!(err.is_some_and(|err| err.contains("unknown column")));
}

/// Columns of the types WCOL honours give DuckDB's answers, an instant's in UTC: MIN and MAX
/// from the footer and from a scan, SUM, GROUP BY, literal filters exact to each column's
/// units, and NULLs. DuckDB prints a DECIMAL through a double, to which WCOL's exact digits
/// parse; an AVG agrees to a double's rounding.
#[test]
fn columns_of_types_wcol_honours_give_duckdbs_answers() {
    let queries = [
        "SELECT MIN(d), MAX(d), MIN(t), MAX(t), MIN(ts), MAX(ts), MIN(ts_ms), MAX(ts_ms), \
         MIN(ts_ns), MAX(ts_ns), MIN(tz), MAX(tz) FROM t",
        "SELECT MIN(dec4), MAX(dec4), SUM(dec4), MIN(dec18), MAX(dec18), SUM(dec18), \
         COUNT(dec18), AVG(dec4), AVG(dec18) FROM t",
        "SELECT MIN(d), MAX(tz), MIN(uuid), MAX(uuid), SUM(dec18) FROM t WHERE i > 5",
        "SELECT i, d, t, ts, ts_ms, ts_ns, tz, dec4, dec18, uuid, u32, u64 FROM t \
         WHERE i < 12 ORDER BY i",
        "SELECT d, COUNT(*) AS c, SUM(dec4) AS s, MIN(ts) AS lo FROM t GROUP BY d ORDER BY d",
        "SELECT uuid, COUNT(*) AS c, MIN(dec18) AS lo, MAX(tz) AS hi FROM t GROUP BY uuid \
         ORDER BY uuid",
        "SELECT dec4, COUNT(*) AS c FROM t GROUP BY dec4 ORDER BY dec4 DESC LIMIT 3",
        "SELECT tz, t, COUNT(*) AS c FROM t WHERE tz > '2020-06-01 12:30:00+00' GROUP BY tz, t",
        "SELECT COUNT(*), SUM(dec4) FROM t WHERE dec4 > -2.5 AND d >= '1972-03-04' \
         AND ts < '1971-01-24 00:00:02.500028'",
        "SELECT COUNT(*) FROM t WHERE ts_ms >= '2001-02-03 05:05:06.0035'",
        "SELECT COUNT(*) FROM t WHERE ts_ms > '2001-02-03 05:05:06.003'",
        "SELECT COUNT(*) FROM t WHERE dec4 IN (-3.77, 1.15, 2.385)",
        "SELECT COUNT(*) FROM t WHERE dec4 = 2.385",
        "SELECT COUNT(*) FROM t WHERE dec4 >= 1.149 AND dec18 < 0",
        "SELECT COUNT(*) FROM t WHERE t <= '01:07:14.026001' AND tz <> '2020-06-01 12:00:00'",
        "SELECT COUNT(DISTINCT d) FROM t",
        "SELECT COUNT(DISTINCT uuid) FROM t WHERE dec4 < 0",
    ];
    let answers = duckdb_answers(&fixture_path(TYPES), "duckdb_types", &queries);
    let file = std::fs::read(fixture_path(TYPES)).unwrap();
    for (sql, duckdb) in queries.iter().zip(&answers) {
        for nodes in [1, 3] {
            let plan = plan(&json_body(sql, ""), &[&file], nodes, 7).unwrap();
            let answer = native_answer(&file, &plan, Order::Tiers);
            assert!(
                same_answer(&answer, duckdb, sql.contains("ORDER BY")),
                "{sql} on {nodes}:\n{answer}\n{duckdb}"
            );
        }
    }
}

/// Queries reading only columns WCOL honours run: unsigned integers whose statistics prove
/// them below the sign bit answered from the footer, and the rest scanned.
#[test]
fn columns_of_types_wcol_reads_match_duckdb() {
    let sql = "SELECT COUNT(*), MIN(u8), MAX(u8), MIN(u16), MAX(u16), MIN(u32), MAX(u32), \
               MIN(u64), MAX(u64) FROM t";
    assert_eq!(
        rows(TYPES, sql, 1024),
        [json!([
            40,
            0,
            234,
            0,
            62400,
            0,
            1950000000,
            0,
            "7800000000000000000"
        ])]
    );
    let sql = "SELECT s, COUNT(*), SUM(i8), MIN(i64), MAX(i32) FROM t GROUP BY s ORDER BY s";
    let big = |n: &str| json!(n);
    assert_eq!(
        rows(TYPES, sql, 7),
        [
            json!(["name 0", 6, -54, big("-9000000000000000000"), -200000000]),
            json!(["name 1", 6, -54, big("-8800000000000000000"), -150000000]),
            json!(["name 2", 6, -54, big("-8600000000000000000"), -400000000]),
            json!(["name 3", 6, 72, big("-7200000000000000000"), -50000000]),
            json!(["name 4", 5, 12, big("-8200000000000000000"), -300000000]),
            json!(["name 5", 5, 9, big("-8000000000000000000"), -250000000]),
            json!([null, 6, null, null, null]),
        ]
    );
}
