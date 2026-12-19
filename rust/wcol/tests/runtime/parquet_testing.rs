//! Match or refuse: every Parquet file under 1 MiB of DuckDB's `data/parquet-testing` (Apache
//! parquet-testing's files among them) and of its tests' `broken` folder, vendored in
//! `tests/fixtures/duckdb`. For each flat column WCOL's SQL engine counts rows and values and
//! takes MIN, MAX and SUM, and must give DuckDB's answer, cached in `answers.jsonl`
//! (`duckdb_answers.py` rewrites it), or refuse the query with an error: never another answer,
//! a panic, a hang or unbounded allocation. Where DuckDB refuses, as it refuses the files of a
//! `broken` folder, WCOL must refuse too.
//!
//! WCOL reads a column by its physical type and ignores logical types, so some columns it
//! answers wrongly today: [`KNOWN_WRONG`] lists each with why. An entry whose column no longer
//! answers wrongly fails the test, so the list only shrinks. Refusing a codec, an encoding or a
//! filter WCOL does not have is a pass.

#[path = "../common/counting.rs"]
mod counting;
#[path = "../common/jobs.rs"]
mod jobs;

use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};
use Why::{Footer, Logical, Statistics, Utf8};

/// DuckDB's answer to one query over one file: a line of `answers.jsonl`.
#[derive(Deserialize)]
struct Answer {
    file: String,
    column: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    sql: String,
    rows: Option<Value>,
    error: Option<String>,
}

/// Why WCOL's answers for a column differ from DuckDB's, which decides the queries it excuses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Why {
    /// WCOL reads the physical values of a logical type: a DECIMAL's unscaled integer or bytes
    /// (and one wider than 38 digits, which DuckDB reads as DOUBLE), a DATE's days, a TIME's or
    /// TIMESTAMP's ticks, an INTERVAL's bytes, an unsigned integer as signed, a FLOAT16's two
    /// bytes. Its counts must still be DuckDB's.
    Logical,
    /// DuckDB refuses the file's schema or data (an invalid converted type, a codec, encoding
    /// or page it cannot read); WCOL answers from the footer alone, the row count or a lone
    /// MIN and MAX from statistics, without reading a page.
    Footer,
    /// Text that is not UTF-8: DuckDB refuses it, or cannot print it; WCOL does not check and
    /// prints it lossily.
    Utf8,
    /// The footer's statistics are not the column's MIN and MAX, and WCOL answers a lone MIN and
    /// MAX from them. Its scan must still give DuckDB's answer.
    Statistics,
}

/// The oracle's queries, by what they ask (`duckdb_answers.py`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Query {
    /// `SELECT COUNT(*) FROM t`
    Rows,
    /// `SELECT COUNT(*), COUNT(c), MIN(c), MAX(c) FROM t`, which scans the column.
    Scan,
    /// `SELECT MIN(c), MAX(c) FROM t`, which WCOL may answer from the footer.
    Range,
    /// `SELECT SUM(c) FROM t`
    Sum,
}

fn query(sql: &str) -> Query {
    match sql {
        "SELECT COUNT(*) FROM t" => Query::Rows,
        _ if sql.starts_with("SELECT COUNT(*), COUNT(") => Query::Scan,
        _ if sql.starts_with("SELECT MIN(") => Query::Range,
        _ => Query::Sum,
    }
}

/// Each file's columns WCOL answers wrongly today, by the file's path in `parquet-testing` and
/// DuckDB's names for its columns ("" for the file's row count), and why.
const KNOWN_WRONG: &[(&str, &[&str], Why)] = &[
    ("afl/1.parquet", &["d"], Footer),
    ("afl/2.parquet", &["d"], Footer),
    ("afl/3.parquet", &["d"], Footer),
    ("afl/4.parquet", &["d"], Footer),
    ("afl/5.parquet", &["d"], Footer),
    ("afl/6.parquet", &["d"], Footer),
    ("afl/7.parquet", &["d"], Footer),
    ("afl/8.parquet", &["d"], Footer),
    ("arrow/byte_array_decimal.parquet", &["value"], Logical),
    ("arrow/fixed_length_decimal.parquet", &["value"], Logical),
    (
        "arrow/fixed_length_decimal_legacy.parquet",
        &["value"],
        Logical,
    ),
    ("arrow/hadoop_lz4_compressed.parquet", &["c0"], Footer),
    ("arrow/int32_decimal.parquet", &["value"], Logical),
    ("arrow/int64_decimal.parquet", &["value"], Logical),
    (
        "arrow/lineitem-arrow.parquet",
        &["l_extendedprice", "l_discount", "l_tax"],
        Logical,
    ),
    (
        "arrow/lineitem-arrow.parquet",
        &["l_shipdate", "l_commitdate", "l_receiptdate"],
        Logical,
    ),
    ("arrow/non_hadoop_lz4_compressed.parquet", &["c0"], Footer),
    (
        "aws1.snappy.parquet",
        &["bill_billing_period_start_date"],
        Logical,
    ),
    (
        "aws1.snappy.parquet",
        &["bill_billing_period_end_date"],
        Logical,
    ),
    (
        "aws1.snappy.parquet",
        &["line_item_usage_start_date", "line_item_usage_end_date"],
        Logical,
    ),
    ("bigdecimal.parquet", &["bigdec"], Logical),
    ("broken/broken_bigint.parquet", &[""], Footer),
    ("broken/broken_date.parquet", &[""], Footer),
    ("broken/broken_int.parquet", &[""], Footer),
    ("broken/broken_smallint.parquet", &[""], Footer),
    ("broken/broken_timestamp.parquet", &[""], Footer),
    ("broken/broken_timestamp_ms.parquet", &[""], Footer),
    ("broken/broken_tinyint.parquet", &[""], Footer),
    ("broken/broken_ubigint.parquet", &[""], Footer),
    ("broken/broken_uinteger.parquet", &[""], Footer),
    ("broken/broken_usmallint.parquet", &[""], Footer),
    ("broken/broken_utinyint.parquet", &[""], Footer),
    ("broken/dbp_empty_miniblock.parquet", &[""], Utf8),
    ("broken/interval_converted_type.parquet", &["i"], Logical),
    (
        "broken/issue22325_datapage_v2_zero_compressed_size.parquet",
        &["b"],
        Footer,
    ),
    ("broken-arrow.parquet", &["column02", "column03"], Logical),
    (
        "bug10148-wide-decimal-stats.parquet",
        &["CDCONO", "CDYMD8", "CDCYP2"],
        Logical,
    ),
    ("bug10747.parquet", &["s"], Utf8),
    ("bug4442.parquet", &["call_date"], Logical),
    ("bug4859.parquet", &["observed_at"], Logical),
    ("byte_stream_split.parquet", &["ints", "longs"], Footer),
    (
        "byte_stream_split_flba.parquet",
        &["dec_7_3_plain", "dec_19_4_plain"],
        Logical,
    ),
    (
        "byte_stream_split_flba.parquet",
        &["dec_38_10_plain", "float16_plain"],
        Logical,
    ),
    (
        "corrupt/decimal_stats_signed_overflow.parquet",
        &["val"],
        Logical,
    ),
    ("corrupt/interval_statistics.parquet", &["iv"], Logical),
    (
        "corrupt/wide_decimal_reversed_statistics.parquet",
        &["x"],
        Logical,
    ),
    (
        "corrupt/wide_decimal_stats_overflow.parquet",
        &["val"],
        Logical,
    ),
    ("corrupt_stats.parquet", &["A", "B"], Statistics),
    ("data-types.parquet", &["decimalval", "dateval"], Logical),
    (
        "date-with-timezone-int64.parquet",
        &["COL_DATE", "COL_TIME"],
        Logical,
    ),
    ("date.parquet", &["d"], Logical),
    (
        "date_stats.parquet",
        &["date_val", "time_val", "timestamp_val", "timestamps_val"],
        Logical,
    ),
    (
        "date_stats.parquet",
        &["timestampms_val", "timestampns_val"],
        Logical,
    ),
    ("dbp_int32_unwrapped_deltas.parquet", &["u", "d"], Logical),
    ("decimal/byte_array_decimal.parquet", &["value"], Logical),
    (
        "decimal/byte_array_decimal_empty_value.parquet",
        &["value"],
        Logical,
    ),
    ("decimal/byte_array_decimal_gt38.parquet", &["x"], Logical),
    ("decimal/fixed_length_decimal.parquet", &["value"], Logical),
    ("decimal/fixed_length_decimal_gt38.parquet", &["x"], Logical),
    (
        "decimal/fixed_length_decimal_gt38_len21.parquet",
        &["x"],
        Logical,
    ),
    (
        "decimal/fixed_length_decimal_gt38_row_groups.parquet",
        &["x"],
        Logical,
    ),
    (
        "decimal/fixed_length_decimal_legacy.parquet",
        &["value"],
        Logical,
    ),
    ("decimal/int32_decimal.parquet", &["value"], Logical),
    ("decimal/int64_decimal.parquet", &["value"], Logical),
    (
        "decimal/int_decimal_gt38.parquet",
        &["d32", "d64", "dict32"],
        Logical,
    ),
    (
        "decimal/pandas_decimal.parquet",
        &["value0", "value1", "value2", "value3"],
        Logical,
    ),
    ("decimal/pandas_decimal.parquet", &["value4"], Logical),
    ("decimal_stats.parquet", &["dec4", "dec9", "dec18"], Logical),
    ("decimals.parquet", &["l1", "l2", "l3", "l4"], Logical),
    ("float16.parquet", &["x"], Logical),
    ("interval_bloom_saturated_main.parquet", &["iv"], Logical),
    ("interval_bloom_saturated_v2_0.parquet", &["iv"], Logical),
    ("invalid.parquet", &["", "X1"], Utf8),
    ("invalid_decimal/dec4_stats.parquet", &[""], Footer),
    ("invalid_decimal/dec4_stats.parquet", &["d"], Logical),
    ("invalid_decimal/dec_pneg.parquet", &[""], Footer),
    ("invalid_decimal/dec_s20.parquet", &["d"], Logical),
    ("invalid_decimal/dec_s63.parquet", &["d"], Logical),
    ("invalid_decimal/dec_sneg.parquet", &[""], Footer),
    ("invalid_time/time_h100.parquet", &["t", "tn"], Logical),
    ("invalid_time/time_huge.parquet", &["t", "tn"], Logical),
    ("invalid_time/time_neg.parquet", &["t", "tn"], Logical),
    ("invalid_time/timens_h100.parquet", &["t", "tn"], Logical),
    ("invalid_utf8_dba.parquet", &["", "X1"], Utf8),
    ("invalid_utf8_dictionary.parquet", &["", "X1"], Utf8),
    ("invalid_utf8_dlba.parquet", &["", "X1"], Utf8),
    ("invalid_utf8_stats.parquet", &[""], Utf8),
    (
        "issue6630_1.parquet",
        &["timestamp", "actual_time"],
        Logical,
    ),
    (
        "issue6630_2.parquet",
        &["timestamp", "actual_time"],
        Logical,
    ),
    (
        "issue9417.parquet",
        &["record_date", "reporting_date"],
        Logical,
    ),
    (
        "issue_5533_timestamp_ms_stats.parquet",
        &["timestamp"],
        Logical,
    ),
    ("json_convertedtype.parquet", &["BLOCK_TIMESTAMP"], Logical),
    (
        "negative-timetz.parquet",
        &["col12", "col32", "col33", "col34", "col35"],
        Logical,
    ),
    ("oob_gzip/half_footer.parquet", &["i"], Footer),
    ("oob_gzip/no_footer.parquet", &["i"], Footer),
    ("oob_gzip/one_byte_footer.parquet", &["i"], Footer),
    ("out_of_range_stats.parquet", &["hcol0"], Statistics),
    (
        "page_index/arrow_row_groups_v2.parquet",
        &["dec", "ts"],
        Logical,
    ),
    ("page_index/arrow_sorted.parquet", &["dec", "ts"], Logical),
    (
        "page_index/corrupt_offset_index_other_column.parquet",
        &["ts"],
        Logical,
    ),
    (
        "page_index/corrupt_offset_index_swapped.parquet",
        &["ts"],
        Logical,
    ),
    ("page_index/spark_row_groups_v2.parquet", &["dt"], Logical),
    (
        "page_index/spark_sorted.parquet",
        &["dt", "ts", "dec"],
        Logical,
    ),
    ("pandas-date.parquet", &["foo"], Logical),
    (
        "partition_key_understated_stats.parquet",
        &["p"],
        Statistics,
    ),
    (
        "spark-store.parquet",
        &["s_rec_start_date", "s_rec_end_date", "s_gmt_offset"],
        Logical,
    ),
    ("spark-store.parquet", &["s_tax_precentage"], Logical),
    ("time-millis.parquet", &["t"], Logical),
    ("timestamp-ms.parquet", &["Time"], Logical),
    ("timestamp.parquet", &["Time"], Logical),
    ("timetz-nanos.parquet", &["arbeits_beginn"], Logical),
    ("timetz.parquet", &["tt"], Logical),
    ("timetz_4byte_stats.parquet", &["col1", "col2"], Logical),
    ("tz.parquet", &["TimeRecStart"], Logical),
    ("unsigned.parquet", &["d"], Logical),
    ("unsigned_stats.parquet", &["ubig"], Logical),
];

/// Queries that panic today, each a bug, by file and column.
/// Each file's column whose queries panic today: bugs, not wrong answers, each reproduced by an
/// ignored test that fails until it is fixed. An entry that no longer panics fails this test.
const PANICS: &[(&str, &str)] = &[
    // MIN and MAX of text over an empty dictionary: `duckdb_parquet.rs`,
    // `text_min_max_over_an_empty_dictionary`.
    (
        "parquet-testing/date-with-timezone-int64.parquet",
        "COL_VARIANT",
    ),
];

/// Longer than any query takes in a debug build, many times over.
const TIMEOUT: Duration = Duration::from_secs(60);

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/duckdb")
}

fn answers() -> Vec<Answer> {
    let text = std::fs::read_to_string(fixtures().join("answers.jsonl")).unwrap();
    let lines = text.lines().map(serde_json::from_str);
    lines.collect::<Result<_, _>>().unwrap()
}

/// How a query ended.
enum Ran {
    /// WCOL's answer or why it refused, and the most heap it held.
    Ended(Result<String, String>, usize),
    Panicked,
}

/// `sql` over the file at `path`, on a thread of its own so that a panic ends only it. A query
/// still running after [`TIMEOUT`] fails the test.
fn run(path: &Path, sql: &str) -> Ran {
    let (path, sql) = (path.to_path_buf(), sql.to_string());
    let (send, receive) = mpsc::channel();
    let label = format!("{} :: {sql}", path.display());
    std::thread::spawn(move || {
        let (answer, peak) = counting::peak_of(|| jobs::file_answer(&path, &sql, 1024));
        let _ = send.send(Ran::Ended(answer, peak));
    });
    match receive.recv_timeout(TIMEOUT) {
        Ok(ran) => ran,
        Err(RecvTimeoutError::Disconnected) => Ran::Panicked,
        Err(RecvTimeoutError::Timeout) => panic!("{label}: no answer in {TIMEOUT:?}"),
    }
}

/// How WCOL's answer to a query compares with DuckDB's.
enum Verdict {
    /// The same answer, or both refused.
    Agrees,
    /// WCOL refused a query DuckDB answers.
    Refused,
    /// WCOL answered other than DuckDB, or answered a query DuckDB refuses.
    Wrong(String),
}

fn verdict(answer: &Answer, ours: &Result<String, String>) -> Verdict {
    match (ours, &answer.rows, &answer.error) {
        (Err(_), None, Some(_)) => Verdict::Agrees,
        (Err(_), _, _) => Verdict::Refused,
        (Ok(json), Some(rows), _) => {
            let theirs = json!({ "rows": rows }).to_string();
            match jobs::same_answer(json, &theirs, true) {
                true => Verdict::Agrees,
                false => Verdict::Wrong(format!("WCOL {json}, DuckDB {theirs}")),
            }
        }
        (Ok(json), None, error) => {
            Verdict::Wrong(format!("WCOL {json}, DuckDB refuses: {error:?}"))
        }
    }
}

/// The counts that a [`Query::Scan`] answer begins with.
fn counts(json: &str) -> Option<Value> {
    let answer: Value = serde_json::from_str(json).ok()?;
    let row = answer["rows"].get(0)?.as_array()?;
    Some(Value::Array(row.get(..2)?.to_vec()))
}

/// Whether `why` excuses WCOL's answer `json` to `answer`'s query.
fn excused(why: Why, answer: &Answer, json: &str) -> bool {
    let asked = query(&answer.sql);
    match (why, &answer.rows) {
        (Logical, Some(rows)) if asked == Query::Scan => {
            counts(json) == counts(&json!({ "rows": rows }).to_string())
        }
        (Logical, _) => true,
        (Footer, None) => matches!(asked, Query::Rows | Query::Range),
        (Utf8, None) => true,
        (Statistics, Some(_)) => asked == Query::Range,
        (Footer | Utf8 | Statistics, _) => false,
    }
}

#[test]
fn every_file_matches_duckdb_or_is_refused() {
    let dir = fixtures();
    let mut failures = Vec::new();
    let mut wrong_listed = Vec::new();
    let mut panicked_listed = Vec::new();
    let (mut agreed, mut refused, mut known) = (0, 0, 0);
    for answer in answers() {
        let column = answer.column.as_deref().unwrap_or("");
        let at = format!(
            "{}\t{column}\t{}\t{}",
            answer.file,
            answer.kind.as_deref().unwrap_or(""),
            answer.sql
        );
        let listed = |list: &[(&str, &str)]| list.contains(&(answer.file.as_str(), column));
        let (ours, peak) = match run(&dir.join(&answer.file), &answer.sql) {
            Ran::Ended(ours, peak) => (ours, peak),
            Ran::Panicked if listed(PANICS) => {
                panicked_listed.push((answer.file.clone(), column.to_string()));
                continue;
            }
            Ran::Panicked => {
                failures.push(format!("PANIC\t{at}"));
                continue;
            }
        };
        if peak as u64 > jobs::FILE_BUDGET {
            failures.push(format!("HEAP\t{at}\t{peak} bytes"));
        }
        let why = KNOWN_WRONG
            .iter()
            .find(|(file, columns, _)| {
                answer.file.strip_prefix("parquet-testing/") == Some(*file)
                    && columns.contains(&column)
            })
            .map(|(_, _, why)| *why);
        match (verdict(&answer, &ours), why, &ours) {
            (Verdict::Agrees, _, _) => agreed += 1,
            (Verdict::Refused, _, _) => refused += 1,
            (Verdict::Wrong(_), Some(why), Ok(json)) if excused(why, &answer, json) => {
                known += 1;
                wrong_listed.push((answer.file.clone(), column.to_string()));
            }
            (Verdict::Wrong(detail), _, _) => failures.push(format!("WRONG\t{at}\t{detail}")),
        }
    }
    for (file, columns, why) in KNOWN_WRONG {
        for column in *columns {
            let file = format!("parquet-testing/{file}");
            if !wrong_listed.contains(&(file.clone(), column.to_string())) {
                failures.push(format!("STALE\t{file}\t{column}\t{why:?}: no longer wrong"));
            }
        }
    }
    for (file, column) in PANICS {
        if !panicked_listed.contains(&(file.to_string(), column.to_string())) {
            failures.push(format!("STALE\t{file}\t{column}\tno longer panics"));
        }
    }
    let tally = format!("{agreed} agree, {refused} refused, {known} known wrong");
    println!("{tally}");
    assert!(
        failures.is_empty(),
        "{} failures ({tally}):\n{}",
        failures.len(),
        failures.join("\n")
    );
}
