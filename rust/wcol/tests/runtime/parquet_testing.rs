//! Match or refuse: every Parquet file under 1 MiB of DuckDB's `data/parquet-testing` (Apache
//! parquet-testing's files among them) and of its tests' `broken` folder, vendored in
//! `tests/fixtures/duckdb`. For each flat column WCOL's SQL engine counts rows and values and
//! takes MIN, MAX and SUM, and must give DuckDB's answer, cached in `answers.jsonl`
//! (`duckdb_answers.py` rewrites it), or refuse the query with an error: never another answer,
//! a panic, a hang or unbounded allocation. Where DuckDB refuses, as it refuses the files of a
//! `broken` folder, WCOL must refuse too.
//!
//! WCOL refuses a column whose logical type it does not read as the file means it. Some columns
//! it answers wrongly today: [`KNOWN_WRONG`] lists each with why. An entry whose column no
//! longer answers wrongly fails the test, so the list only shrinks. Refusing a codec, an
//! encoding, a logical type or a filter WCOL does not have is a pass, if `refused.rs` lists the
//! file with that error; a file it lists and no query refuses so fails the test too.

#[path = "../common/counting.rs"]
mod counting;
#[path = "../common/jobs.rs"]
mod jobs;
#[path = "parquet_testing/refused.rs"]
mod refused;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

use refused::REFUSED;
use serde::Deserialize;
use serde_json::{json, Value};
use wcol_data::error::{WcolError, WcolResult};
use wcol_parquet::codec::Codec;
use Why::{Footer, Nanoseconds, OutOfType, Statistics, Utf8};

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
    /// DuckDB 1.3.2 reads a TIME of nanoseconds to the microsecond; WCOL prints every digit.
    Nanoseconds,
    /// DuckDB fails on statistics outside the column's type, such as a DECIMAL(4, 2)'s 99999;
    /// WCOL answers from the data.
    OutOfType,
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
    ("arrow/hadoop_lz4_compressed.parquet", &["c0"], Footer),
    ("arrow/non_hadoop_lz4_compressed.parquet", &["c0"], Footer),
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
    // Its statistics cut UTF-8 short, and DuckDB refuses them; WCOL reads its text whole from
    // its ZSTD pages.
    #[cfg(feature = "zstd")]
    ("broken/dbp_empty_miniblock.parquet", &["location"], Utf8),
    (
        "broken/issue22325_datapage_v2_zero_compressed_size.parquet",
        &["b"],
        Footer,
    ),
    ("bug10747.parquet", &["s"], Utf8),
    ("byte_stream_split.parquet", &["ints", "longs"], Footer),
    ("corrupt_stats.parquet", &["A", "B"], Statistics),
    ("invalid.parquet", &["", "X1"], Utf8),
    ("invalid_decimal/dec4_stats.parquet", &[""], Footer),
    ("invalid_decimal/dec4_stats.parquet", &["d"], OutOfType),
    ("invalid_decimal/dec_pneg.parquet", &[""], Footer),
    ("invalid_decimal/dec_sneg.parquet", &[""], Footer),
    ("invalid_time/time_h100.parquet", &["tn"], Nanoseconds),
    ("invalid_time/time_huge.parquet", &["tn"], Nanoseconds),
    ("invalid_time/time_neg.parquet", &["tn"], Nanoseconds),
    ("invalid_utf8_dba.parquet", &["", "X1"], Utf8),
    ("invalid_utf8_dictionary.parquet", &["", "X1"], Utf8),
    ("invalid_utf8_dlba.parquet", &["", "X1"], Utf8),
    ("invalid_utf8_stats.parquet", &[""], Utf8),
    // As `dbp_empty_miniblock.parquet`: DuckDB refuses the statistics' cut UTF-8.
    #[cfg(feature = "zstd")]
    (
        "invalid_utf8_stats.parquet",
        &["location", "sentiment_assessment_text", "tenant_code"],
        Utf8,
    ),
    ("oob_gzip/half_footer.parquet", &["i"], Footer),
    ("oob_gzip/no_footer.parquet", &["i"], Footer),
    ("oob_gzip/one_byte_footer.parquet", &["i"], Footer),
    ("out_of_range_stats.parquet", &["hcol0"], Statistics),
    (
        "partition_key_understated_stats.parquet",
        &["p"],
        Statistics,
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
    Ended(WcolResult<String>, usize),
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
enum Verdict<'a> {
    /// The same answer, or both refused.
    Agrees,
    /// WCOL refused a query DuckDB answers.
    Refused(&'a WcolError),
    /// WCOL answered other than DuckDB, or answered a query DuckDB refuses.
    Wrong(String),
}

fn verdict<'a>(answer: &Answer, ours: &'a WcolResult<String>) -> Verdict<'a> {
    match (ours, &answer.rows, &answer.error) {
        (Err(_), None, Some(_)) => Verdict::Agrees,
        (Err(err), _, _) => Verdict::Refused(err),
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

/// Whether `why` excuses WCOL's answer to `answer`'s query.
fn excused(why: Why, answer: &Answer) -> bool {
    let asked = query(&answer.sql);
    match (why, &answer.rows) {
        (Footer, None) => matches!(asked, Query::Rows | Query::Range),
        (Utf8, None) => true,
        (Statistics, Some(_)) => asked == Query::Range,
        (Nanoseconds, Some(_)) | (OutOfType, None) => true,
        (Footer | Utf8 | Statistics | Nanoseconds | OutOfType, _) => false,
    }
}

/// The files each entry of [`REFUSED`] lists, each as its answers name it, by the entry's place.
fn refusals() -> impl Iterator<Item = (usize, String)> {
    let files = |(entry, (_, _, files)): (usize, &(_, _, &'static str))| {
        let named = files.split_whitespace();
        named.map(move |file| match file.starts_with("test/") {
            true => (entry, file.to_owned()),
            false => (entry, format!("parquet-testing/{file}")),
        })
    };
    REFUSED.iter().enumerate().flat_map(files)
}

/// Whether `err` refuses a chunk of a codec that this build leaves out.
fn left_out(err: &WcolError) -> bool {
    let codecs = [Codec::Gzip, Codec::Zstd];
    codecs
        .into_iter()
        .filter(|codec| !codec.decodes())
        .any(|codec| {
            let why = format!("compressed with {codec}, which this build of WCOL does not read");
            err.as_str().contains(&why)
        })
}

#[test]
fn every_file_matches_duckdb_or_is_refused() {
    let dir = fixtures();
    let mut failures = Vec::new();
    let mut wrong_listed = Vec::new();
    let listed: BTreeSet<(usize, String)> = refusals().collect();
    let (mut seen, mut unread) = (BTreeSet::new(), BTreeSet::new());
    let (mut agreed, mut refused, mut known) = (0, 0, 0);
    for answer in answers() {
        let column = answer.column.as_deref().unwrap_or("");
        let at = format!(
            "{}\t{column}\t{}\t{}",
            answer.file,
            answer.kind.as_deref().unwrap_or(""),
            answer.sql
        );
        let (ours, peak) = match run(&dir.join(&answer.file), &answer.sql) {
            Ran::Ended(ours, peak) => (ours, peak),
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
            (Verdict::Refused(err), _, _) if left_out(err) => {
                refused += 1;
                unread.insert(answer.file.clone());
            }
            (Verdict::Refused(err), _, _) => {
                refused += 1;
                let says = |(entry, _): &(usize, String)| {
                    let (class, says, _) = REFUSED[*entry];
                    err.class() == class && err.as_str().contains(says)
                };
                let mut entries = listed.iter().filter(|listed| listed.1 == answer.file);
                match entries.find(|entry| says(entry)) {
                    Some(entry) => {
                        seen.insert(entry.clone());
                    }
                    None => failures.push(format!("REFUSED\t{at}\t{:?}: {err}", err.class())),
                }
            }
            (Verdict::Wrong(_), Some(why), Ok(_)) if excused(why, &answer) => {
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
    // A file this build cannot read refuses nothing else.
    for (entry, file) in listed.difference(&seen) {
        if !unread.contains(file) {
            let (class, says, _) = REFUSED[*entry];
            failures.push(format!(
                "STALE\t{file}\t{class:?}: {says}: no longer refused"
            ));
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

/// Spark's page of one NULL, in a V2 page of a Snappy chunk: its header says its values are
/// compressed and gives them no bytes, so there is nothing to decompress, whatever the chunk's
/// codec. A page that says it holds values and stores none is cut short.
#[test]
fn a_v2_page_of_nulls_alone_reads_in_a_chunk_of_any_codec() {
    // Where the file has its page's decompressed size and its chunk's codec, each a Thrift
    // integer of one byte, doubled.
    const SIZE: usize = 7;
    const CODEC: usize = 0x6c;
    let spark = fixtures().join("parquet-testing/compression/empty_datapage_v2.snappy.parquet");
    let spark = std::fs::read(spark).unwrap();
    assert_eq!((spark[SIZE], spark[CODEC]), (2 * 2, 2));
    let sql = "SELECT COUNT(*), COUNT(value), MIN(value), MAX(value) FROM t";
    let answer = |name: &str, codec: Codec, size: u8| {
        let mut file = spark.clone();
        file[SIZE] = 2 * size;
        file[CODEC] = 2 * codec.code() as u8;
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}_{codec}.parquet"));
        std::fs::write(&path, file).unwrap();
        jobs::file_answer(&path, sql, 1024)
    };
    // The builds without gzip or ZSTD refuse their chunks.
    let codecs = [Codec::Snappy, Codec::Gzip, Codec::Zstd];
    for codec in codecs.into_iter().filter(|codec| codec.decodes()) {
        let nulls = answer("nulls_alone", codec, 2).unwrap_or_else(|err| panic!("{codec}: {err}"));
        let one_null = json!({ "rows": [[1, 0, null, null]] }).to_string();
        assert!(
            jobs::same_answer(&nulls, &one_null, true),
            "{codec}: {nulls}"
        );
        let short = answer("cut_short", codec, 6).unwrap_err();
        assert!(
            short.as_str().contains("its data ends before"),
            "{codec}: {short}"
        );
    }
}
