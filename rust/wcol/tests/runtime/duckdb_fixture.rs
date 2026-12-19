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
//! `tests/fixtures/text/duckdb_text.parquet` holds non-ASCII text ([`TEXT`]), in a folder of
//! its own.
//!
//! `tests/fixtures/limits/duckdb_limits.parquet` holds integers at their limits ([`limits`]),
//! in a folder of its own, as the Parquet crate checks every page of the files beside it.

#[path = "../common/jobs.rs"]
mod jobs;

use jobs::{fixture_path, json_body, native_answer, plan};
use serde_json::{json, Value};
use wcol::run_native::{run_native, Order, Source};
use wcol_plan::plan::job_plan::JobPlan;

/// Written by DuckDB 1.3.2, 12 rows in one row group:
///
/// ```sql
/// COPY (SELECT i::BIGINT AS i,
///   ['apple', '', NULL, 'Äpfel', 'naïve café', 'Москва', '日本語', '😀 ok', 'e' || chr(769),
///    chr(233), 'apple', 'Äpfel'][i + 1] AS d,
///   ['apple', '', NULL, 'Äpfel', 'naïve café', 'Москва', '日本語', '😀 ok', 'e' || chr(769),
///    chr(233), 'ÄÖÜ äöü ß', '𝄞 clef'][i + 1] AS p,
///   ['5', '05', '7', NULL][i % 4 + 1] AS code
/// FROM range(12) t(i)) TO 'duckdb_text.parquet' (FORMAT PARQUET, DICTIONARY_SIZE_LIMIT 10);
/// ```
///
/// Its text is ASCII, and characters of two, three and four bytes; `chr(769)` is a combining
/// accent, a character of its own, after an `e`, and `chr(233)` is `é` as one. `d` repeats nine
/// values and is dictionary-encoded; `p` holds eleven and is PLAIN.
const TEXT: &str = "text/duckdb_text.parquet";

const LIMITS: &str = "limits/duckdb_limits.parquet";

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

/// `length` counts characters (code points) and `strlen` bytes, as DuckDB's do, over a
/// dictionary and plain rows, grouped, filtered and counted distinct.
#[test]
fn a_length_counts_characters_and_a_strlen_bytes() {
    let cases = [
        (
            "SELECT SUM(length(d)), SUM(strlen(d)), SUM(length(p)), SUM(strlen(p)), \
             COUNT(length(p)) FROM t",
            vec![json!([46, 67, 51, 81, 11])],
        ),
        (
            "SELECT d, MAX(length(d)) AS n, MAX(strlen(d)) AS b, COUNT(*) AS c FROM t \
             GROUP BY d ORDER BY d",
            vec![
                json!(["", 0, 0, 1]),
                json!(["apple", 5, 5, 2]),
                json!(["e\u{301}", 2, 3, 1]),
                json!(["naïve café", 10, 12, 1]),
                json!(["Äpfel", 5, 6, 2]),
                json!(["\u{e9}", 1, 2, 1]),
                json!(["Москва", 6, 12, 1]),
                json!(["日本語", 3, 9, 1]),
                json!(["😀 ok", 4, 7, 1]),
                json!([null, null, null, 1]),
            ],
        ),
        (
            "SELECT length(p) AS n, COUNT(*) AS c FROM t GROUP BY n ORDER BY n",
            [0, 1, 2, 3, 4, 5, 6, 9, 10]
                .map(|n| json!([n, if n == 5 || n == 6 { 2 } else { 1 }]))
                .into_iter()
                .chain([json!([null, 1])])
                .collect(),
        ),
        (
            "SELECT MIN(length(p)), MAX(length(p)), AVG(length(d)), SUM(length(d)) FROM t \
             WHERE i > 2",
            vec![json!([1, 10, 41.0 / 9.0, 41])],
        ),
        ("SELECT COUNT(DISTINCT length(d)) FROM t", vec![json!([8])]),
    ];
    for (sql, expected) in cases {
        for batch_rows in [5, 1024] {
            assert_eq!(
                rows(TEXT, sql, batch_rows),
                expected,
                "{sql}, batch {batch_rows}"
            );
        }
    }
}

/// WCOL's other operations on text match DuckDB's on non-ASCII text: LIKE's `_` is one
/// character and REGEXP_REPLACE's `.` one code point, as in DuckDB, and `=`, `IN`, MIN, MAX,
/// ORDER BY and CASE compare and copy bytes, as DuckDB does with no collation. Functions that
/// cut, pad, search or case-fold text by characters are refused as planned (`plan.rs`).
#[test]
fn text_operations_match_duckdb_on_non_ascii_text() {
    for (filter, count) in [
        ("p LIKE '_pfel'", 1),
        ("p LIKE '%\u{e9}'", 2),
        ("p LIKE '__'", 1),
        ("d LIKE '_'", 1),
        ("d LIKE '%_ _%'", 2),
        ("p NOT LIKE '%ö%'", 10),
        ("p = 'Москва'", 1),
        ("d IN ('日本語', '\u{e9}', 'x')", 2),
    ] {
        let sql = format!("SELECT COUNT(*) FROM t WHERE {filter}");
        for batch_rows in [5, 1024] {
            assert_eq!(rows(TEXT, &sql, batch_rows), [json!([count])], "{sql}");
        }
    }
    let cases = [
        (
            "SELECT REGEXP_REPLACE(p, '^(.).*$', '\\1') AS k, COUNT(*) AS c FROM t \
             GROUP BY k ORDER BY k",
            vec![
                json!(["", 1]),
                json!(["a", 1]),
                json!(["e", 1]),
                json!(["n", 1]),
                json!(["Ä", 2]),
                json!(["\u{e9}", 1]),
                json!(["М", 1]),
                json!(["日", 1]),
                json!(["𝄞", 1]),
                json!(["😀", 1]),
                json!([null, 1]),
            ],
        ),
        (
            "SELECT REGEXP_REPLACE(d, '(.)$', '<\\1>') AS k, COUNT(*) AS c FROM t \
             GROUP BY k ORDER BY k",
            vec![
                json!(["", 1]),
                json!(["<\u{e9}>", 1]),
                json!(["appl<e>", 2]),
                json!(["e<\u{301}>", 1]),
                json!(["naïve caf<é>", 1]),
                json!(["Äpfe<l>", 2]),
                json!(["Москв<а>", 1]),
                json!(["日本<語>", 1]),
                json!(["😀 o<k>", 1]),
                json!([null, 1]),
            ],
        ),
        (
            "SELECT p FROM t ORDER BY p LIMIT 12",
            [
                "",
                "apple",
                "e\u{301}",
                "naïve café",
                "Äpfel",
                "ÄÖÜ äöü ß",
                "\u{e9}",
                "Москва",
                "日本語",
                "𝄞 clef",
                "😀 ok",
            ]
            .map(|p| json!([p]))
            .into_iter()
            .chain([json!([null])])
            .collect(),
        ),
        (
            "SELECT CASE WHEN i > 5 THEN p ELSE 'ø' END AS k, COUNT(*) AS c FROM t \
             GROUP BY k ORDER BY k",
            vec![
                json!(["e\u{301}", 1]),
                json!(["ÄÖÜ äöü ß", 1]),
                json!(["\u{e9}", 1]),
                json!(["ø", 6]),
                json!(["日本語", 1]),
                json!(["𝄞 clef", 1]),
                json!(["😀 ok", 1]),
            ],
        ),
    ];
    for (sql, expected) in cases {
        for batch_rows in [5, 1024] {
            assert_eq!(
                rows(TEXT, sql, batch_rows),
                expected,
                "{sql}, batch {batch_rows}"
            );
        }
    }
    for column in ["p", "d"] {
        let sql = format!("SELECT MIN({column}), MAX({column}) FROM t");
        for batch_rows in [5, 1024] {
            assert_eq!(
                rows(TEXT, &sql, batch_rows),
                [json!(["", "😀 ok"])],
                "{sql}"
            );
        }
    }
}

/// A text column compared with a number is refused as it is planned, as a number column
/// compared with text is. DuckDB casts the text (`code = 5` holds for '5' and '05', 6 rows;
/// `code <> 5` for 3; `code IN (5, 7)` for 9) or refuses a range; WCOL compares no text with a
/// number, and answered 0, 3 and 0 before. Text against text runs.
#[test]
fn a_text_column_against_a_number_is_refused_as_planned() {
    let file = std::fs::read(fixture_path(TEXT)).unwrap();
    for sql in [
        "SELECT COUNT(*) FROM t WHERE code = 5",
        "SELECT COUNT(*) FROM t WHERE code <> 5",
        "SELECT COUNT(*) FROM t WHERE code IN (5, 7)",
        "SELECT COUNT(*) FROM t WHERE code NOT IN (5)",
        "SELECT COUNT(*) FROM t WHERE code > 5",
        "SELECT COUNT(*) FROM t WHERE 5.0 = code",
        "SELECT CASE WHEN code = 5 THEN p END AS k, COUNT(*) FROM t GROUP BY k",
    ] {
        let err = plan(&json_body(sql, ""), &[&file], 1, 1024)
            .err()
            .unwrap_or_else(|| panic!("{sql} was planned"));
        assert!(
            err.as_str()
                .contains("a number literal is compared with a text column"),
            "{sql}: {err}"
        );
    }
    let sql = "SELECT COUNT(*) FROM t WHERE code = '5'";
    assert_eq!(rows(TEXT, sql, 1024), [json!([3])]);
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
