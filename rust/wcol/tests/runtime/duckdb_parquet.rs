//! DuckDB's Parquet tests (`test/sql/copy/parquet`), ported to WCOL's SQL over the same files:
//! in `tests/fixtures/duckdb`, `parquet-testing` and `test` hold the files they read, vendored
//! from DuckDB, and `written` the files they write, written by DuckDB with their own COPY
//! statements (`written.sql`). Files whose COPY options DuckDB 1.3.2 lacks are built here page
//! by page. Answers are the DuckDB tests' own, or DuckDB's cached in
//! `tests/fixtures/golden/duckdb_parquet_*.json` where a test compares whole tables.
//!
//! WCOL's SQL has no IS NULL (asked here as COUNT(*) beside COUNT(c)), OR, NULL or NaN literals,
//! hash(), coalesce(), isnan(), signbit(), EXCEPT ALL, vector_type(), parquet_metadata(),
//! EXPLAIN ANALYZE or settings, and reads no nested column, encrypted file, or logical type
//! beyond text, integers, DATE, TIME, TIMESTAMP, DECIMAL of at most 18 digits and UUID: what
//! of each test needs those is not ported.

#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;
#[path = "../common/temp.rs"]
mod temp;

use std::path::PathBuf;

use compact_parquet_thrift::encode::{
    write_footer, write_row_group, ChunkPlace, ChunkStats, Column, ColumnValues, RowGroupFooter,
    ValueRange, UNCOMPRESSED,
};
use serde_json::{json, Value};
use temp::TempPath;
use wcol_host::run_native::{Executor, Order};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/duckdb")
        .join(name)
}

/// WCOL's rows for `sql` over fixture `name`, read in batches of `batch_rows`, or why it refused.
fn rows(name: &str, sql: &str, batch_rows: u32) -> Result<Value, String> {
    let json = jobs::file_answer(&fixture(name), sql, batch_rows).map_err(|err| err.to_string())?;
    Ok(serde_json::from_str::<Value>(&json).unwrap()["rows"].take())
}

/// WCOL answers `sql` over fixture `name` with `expected`, in batches of each of `batches`.
fn assert_rows(name: &str, sql: &str, batches: &[u32], expected: Value) {
    for &batch_rows in batches {
        let answer = rows(name, sql, batch_rows);
        assert_eq!(
            answer,
            Ok(expected.clone()),
            "{name}: {sql} in batches of {batch_rows}"
        );
    }
}

/// WCOL answers `sql` over fixture `name` with `expected`, or refuses with an error that says
/// one of `refusals`: something it does not have yet.
fn assert_rows_or_refused(name: &str, sql: &str, expected: Value, refusals: &[&str]) {
    match rows(name, sql, 1024) {
        Ok(answer) => assert_eq!(answer, expected, "{name}: {sql}"),
        Err(err) => assert!(
            refusals.iter().any(|refusal| err.contains(refusal)),
            "{name}: {sql}: {err}"
        ),
    }
}

/// WCOL gives DuckDB's answer to each of `queries` over fixture `name`, as `golden` keeps
/// them, in batches of each of `batches`. Rows compare in any order unless a query sorts them.
fn assert_duckdb_answers(name: &str, golden: &str, queries: &[&str], batches: &[u32]) {
    let expected = duckdb::duckdb_answers(&fixture(name), golden, queries);
    for (sql, theirs) in queries.iter().zip(&expected) {
        for &batch_rows in batches {
            let ours = jobs::file_answer(&fixture(name), sql, batch_rows)
                .unwrap_or_else(|err| panic!("{name}: {sql}: {err}"));
            let ordered = sql.contains("ORDER BY");
            assert!(
                jobs::same_answer(&ours, theirs, ordered),
                "{name}: {sql} in batches of {batch_rows}: WCOL {ours}, DuckDB {theirs}"
            );
        }
    }
}

/// WCOL's rows for `sql` over the in-memory Parquet `file`.
fn memory_rows(file: &[u8], sql: &str) -> Value {
    let json = jobs::query(file, sql, 1);
    serde_json::from_str::<Value>(&json).unwrap()["rows"].take()
}

/// A file of one row group whose columns are each written page by page: `pages` holds a column's
/// pages, slices of the rows of `whole`, which the footer describes with `stats`.
fn paged_file(columns: &[(Column<'_>, Vec<Column<'_>>, ChunkStats)]) -> Vec<u8> {
    let mut file = b"PAR1".to_vec();
    let mut places = Vec::new();
    // Room for any page the tests here write.
    let (mut out, mut scratch) = (vec![0u8; 1 << 16], vec![0u8; 1 << 17]);
    let mut table = vec![0u32; 256];
    for (_, pages, stats) in columns {
        let offset = file.len() as u64;
        for page in pages {
            let mut place = [ChunkPlace::default()];
            let n = write_row_group(
                &mut out,
                page.rows as i64,
                std::slice::from_ref(page),
                &mut place,
                &mut scratch,
                &mut table,
            )
            .unwrap();
            file.extend_from_slice(&out[..n]);
        }
        let size = file.len() as u64 - offset;
        places.push(ChunkPlace {
            offset,
            data_page_offset: offset,
            dictionary_page_offset: None,
            compressed_size: size,
            uncompressed_size: size,
            stats: *stats,
        });
    }
    let wholes: Vec<Column<'_>> = columns.iter().map(|(whole, _, _)| *whole).collect();
    let group = RowGroupFooter {
        num_rows: wholes[0].rows as i64,
        columns: &wholes,
        places: &places,
    };
    let mut footer = vec![0u8; 1 << 16];
    let n = write_footer(&mut footer, &wholes, &[group]).unwrap();
    file.extend_from_slice(&footer[..n]);
    file
}

/// A required column `name` of `values`, uncompressed.
fn required<'a>(name: &'a str, rows: usize, values: ColumnValues<'a>) -> Column<'a> {
    Column {
        name,
        rows,
        codec: UNCOMPRESSED,
        present: None,
        values,
    }
}

/// required_dictionary_page_boundary.test: dictionary page skipping must not expose the NULLs
/// that stand in for a skipped page's values. Each file holds `x = 1` in 6,001 rows over
/// pages that end inside a scan batch; filters that no dictionary entry passes find no rows.
#[test]
fn required_dictionary_page_boundary() {
    for file in [
        "required_dictionary_page_boundary",
        "nullable_dictionary_page_boundary",
        "required_plain_page_boundary",
        "required_dictionary_single_page",
    ] {
        let name = format!("parquet-testing/{file}.parquet");
        let batches = [7, 1024, 6000];
        let all = "SELECT COUNT(*), COUNT(x) FROM t";
        assert_rows(&name, all, &batches, json!([[6001, 6001]]));
        // DuckDB filters on hash(x) <> hash(1), which no entry passes.
        for filter in ["x <> 1", "x > 1", "x < 1"] {
            let sql = format!("{all} WHERE {filter}");
            assert_rows(&name, &sql, &batches, json!([[0, 0]]));
        }
        let groups = "SELECT x, COUNT(*) FROM t GROUP BY x";
        assert_rows(&name, groups, &batches, json!([[1, 6001]]));
    }
}

/// issue_27456_constant_stats.test: a PLAIN page whose statistics say min = max but that holds
/// NULLs must not be pruned as constant. `c` is 'x' and `b` 'y' in odd rows, NULL in even.
#[test]
fn constant_page_statistics_keep_their_nulls() {
    let name = "test/issue_27456_constant_stats.parquet";
    let batches = [1, 4, 1024];
    let column = |value: &str| {
        json!([
            [0, null],
            [1, value],
            [2, null],
            [3, value],
            [4, null],
            [5, value]
        ])
    };
    assert_rows(
        name,
        "SELECT rid, c FROM t ORDER BY rid",
        &batches,
        column("x"),
    );
    assert_rows(
        name,
        "SELECT rid, b FROM t ORDER BY rid",
        &batches,
        column("y"),
    );
    let counts = "SELECT COUNT(*), COUNT(c), COUNT(b) FROM t";
    assert_rows(name, counts, &batches, json!([[6, 3, 3]]));
    let kept = "SELECT rid, c FROM t WHERE c = 'x' ORDER BY rid";
    assert_rows(name, kept, &batches, json!([[1, "x"], [3, "x"], [5, "x"]]));
    let others = "SELECT COUNT(*) FROM t WHERE c <> 'x'";
    assert_rows(name, others, &batches, json!([[0]]));
    let groups = "SELECT c, COUNT(*) FROM t GROUP BY c ORDER BY c";
    assert_rows(name, groups, &batches, json!([["x", 3], [null, 3]]));
}

/// parquet_dictionary_partial_batches.test: nullable dictionary and level decoding keep their
/// place across partial batches and skipped rows. Each file is 65,017 rows of dictionary
/// strings, integers and booleans with NULLs, in row groups of 20,480, as Parquet V1 and V2;
/// DuckDB compares them with the table they came from, here with DuckDB's answers.
#[test]
fn dictionary_partial_batches() {
    let queries = [
        "SELECT COUNT(*), COUNT(s), COUNT(n), COUNT(b), SUM(id), SUM(filter_col), SUM(n), \
         SUM(b), MIN(s), MAX(s), MIN(n), MAX(n) FROM t",
        "SELECT COUNT(*), COUNT(s), COUNT(n), COUNT(b), SUM(id), SUM(n), SUM(b), MIN(s), \
         MAX(s), MIN(n), MAX(n) FROM t WHERE filter_col = 1",
        "SELECT s, COUNT(*), SUM(id), SUM(n), SUM(b) FROM t WHERE filter_col = 1 GROUP BY s",
        "SELECT b, COUNT(*), SUM(id), SUM(n) FROM t GROUP BY b",
        "SELECT filter_col, COUNT(*), COUNT(s), SUM(n) FROM t WHERE s = 'repeated' \
         GROUP BY filter_col",
    ];
    for version in ["v1", "v2"] {
        let name = format!("written/partial_{version}.parquet");
        let golden = format!("duckdb_parquet_partial_{version}");
        assert_duckdb_answers(&name, &golden, &queries, &[7, 1000, 2048, 4096]);
    }
}

/// parquet_single_dictionary_match.test: a filter that one dictionary entry passes keeps that
/// entry's value across row groups. `k` is NULL in 1,304 of 14,341 rows, in row groups of
/// 4,096.
#[test]
fn single_dictionary_match() {
    let name = "written/dict_single_match.parquet";
    let batches = [7, 1024, 4096];
    let counts = "SELECT COUNT(*), COUNT(k) FROM t";
    assert_rows(name, counts, &batches, json!([[14341, 13037]]));
    let one = "SELECT id, k FROM t WHERE k = 'one-off-long-string'";
    assert_rows(name, one, &batches, json!([[7000, "one-off-long-string"]]));
    let accepted = "SELECT k, COUNT(*), SUM(id), MIN(id), MAX(id) FROM t \
                    WHERE k LIKE 'accepted%' GROUP BY k ORDER BY k";
    assert_duckdb_answers(
        name,
        "duckdb_parquet_single_dictionary_match",
        &[accepted],
        &batches,
    );
}

/// parquet_all_null_column.test: columns that are NULL in every row, over row groups of 2,048
/// rows, and of each type. Its nested columns are not ported.
#[test]
fn all_null_columns() {
    let name = "written/all_null.parquet";
    let batches = [7, 1024];
    let counts = "SELECT COUNT(*), COUNT(n), MIN(n), MAX(n), SUM(n) FROM t";
    assert_rows(
        name,
        counts,
        &batches,
        json!([[10000, 0, null, null, null]]),
    );
    assert_rows(
        name,
        "SELECT COUNT(*) FROM t WHERE n > 5",
        &batches,
        json!([[0]]),
    );
    let some = "SELECT i, n FROM t WHERE i IN (0, 5000, 9999) ORDER BY i";
    assert_rows(
        name,
        some,
        &batches,
        json!([[0, null], [5000, null], [9999, null]]),
    );
    assert_rows(
        name,
        "SELECT n FROM t WHERE i = 1234",
        &batches,
        json!([[null]]),
    );

    let name = "written/all_null_types.parquet";
    let counts = "SELECT COUNT(i), COUNT(s), COUNT(d), COUNT(dt) FROM t";
    assert_rows(name, counts, &batches, json!([[5000, 0, 0, 0]]));
    let row = "SELECT s, d, dt FROM t WHERE i = 42";
    assert_rows(name, row, &batches, json!([[null, null, null]]));
    let groups = "SELECT s, COUNT(*) FROM t GROUP BY s";
    assert_rows(name, groups, &batches, json!([[null, 5000]]));
}

/// parquet_all_nan_row_group.test: a row group whose values are NaN or NULL has counts but no
/// min or max. DuckDB orders NaN above every number. Row groups of 2,048 rows hold 0 to 4,095,
/// then 1,843 NaNs and 205 NULLs.
#[test]
fn all_nan_row_group() {
    let name = "written/all_nan_row_group.parquet";
    let batches = [7, 1024, 2048];
    assert_rows(
        name,
        "SELECT COUNT(*) FROM t WHERE d < 5",
        &batches,
        json!([[5]]),
    );
    assert_rows(
        name,
        "SELECT COUNT(*) FROM t WHERE d > 5000",
        &batches,
        json!([[1843]]),
    );
    assert_rows(
        name,
        "SELECT COUNT(*) FROM t WHERE d >= 4095",
        &batches,
        json!([[1844]]),
    );
    let counts = "SELECT COUNT(*), COUNT(d) FROM t";
    assert_rows(name, counts, &batches, json!([[6144, 5939]]));
    let range = "SELECT MIN(d), MAX(d) FROM t";
    assert_rows(name, range, &batches, json!([[0, "NaN"]]));
}

/// parquet_signed_nan.test: NaNs of both signs, alternating, in FLOAT and DOUBLE columns `x`
/// and `y`, dictionary and PLAIN encoded. WCOL's SQL cannot see a NaN's sign; every NaN is
/// one value, as DuckDB groups them.
#[test]
fn signed_nan() {
    for kind in ["FLOAT", "DOUBLE"] {
        for encoding in ["RLE_DICTIONARY", "PLAIN"] {
            let name = format!("written/signed_nan_{kind}_{encoding}.parquet");
            let batches = [7, 1024];
            let counts = "SELECT COUNT(*), COUNT(x), COUNT(y) FROM t";
            assert_rows(&name, counts, &batches, json!([[4096, 4096, 4096]]));
            let groups = "SELECT x, COUNT(*) FROM t GROUP BY x";
            assert_rows(&name, groups, &batches, json!([["NaN", 4096]]));
            let range = "SELECT MIN(x), MAX(y) FROM t";
            assert_rows(&name, range, &batches, json!([["NaN", "NaN"]]));
        }
    }
}

/// parquet_deprecated_min_max_order.test: `userdata1.parquet` has only the deprecated min/max
/// statistics, ordered by signed bytes, so they must not prune its strings. Its DECIMAL
/// files are not ported: WCOL reads a FIXED_LEN_BYTE_ARRAY DECIMAL as bytes.
#[test]
fn deprecated_min_max_order() {
    let name = "parquet-testing/userdata1.parquet";
    let batches = [7, 1024];
    let rare = "SELECT COUNT(*) FROM t WHERE comments = '𠜎𠜱𠝹𠱓𠱸𠲖𠳏'";
    assert_rows(name, rare, &batches, json!([[3]]));
    assert_rows(
        name,
        "SELECT COUNT(*) FROM t WHERE id > 1000",
        &batches,
        json!([[0]]),
    );
    // WCOL's scan has no kernel for a string range filter yet.
    let refusal = "not supported by the batch kernel";
    let above = "SELECT COUNT(*) FROM t WHERE comments > 'tf'";
    assert_rows_or_refused(name, above, json!([[82]]), &[refusal]);
    let from = "SELECT COUNT(*) FROM t WHERE first_name >= 'Amanda'";
    assert_rows_or_refused(name, from, json!([[955]]), &[refusal]);
    // One column at a time: the four text aggregates of both overflow a combiner's row
    // (`RowTooLarge`).
    let ranges = [
        "SELECT MIN(comments), MAX(comments) FROM t",
        "SELECT MIN(first_name), MAX(first_name) FROM t",
    ];
    let golden = "duckdb_parquet_deprecated_min_max_order";
    assert_duckdb_answers(name, golden, &ranges, &batches);
}

/// parquet_corrupt_stats.test and corrupt_stats.test: statistics outside a column's type.
/// `out_of_range_stats.parquet` is one UTINYINT 255; `corrupt_stats.parquet`'s TIMESTAMP
/// statistics are wrong, and DuckDB groups its 5 rows' one value only with its optimizer off.
#[test]
fn corrupt_statistics() {
    let name = "parquet-testing/out_of_range_stats.parquet";
    assert_rows(name, "SELECT * FROM t", &[1024], json!([[255]]));
    // Alone, MIN and MAX are answered from the footer's statistics, whose minimum is -1: see
    // `KNOWN_WRONG` in `parquet_testing.rs`. COUNT has the column scanned.
    let range = "SELECT MIN(hcol0), MAX(hcol0), COUNT(hcol0) FROM t";
    assert_rows(name, range, &[1024], json!([[255, 255, 1]]));
    // 2021-01-01 12:00:00, as WCOL prints a TIMESTAMP. Its chunks begin with a dictionary page
    // that their footer does not list (no dictionary offset, and no dictionary encoding), so its
    // scan asks for room for them once it comes to them.
    let name = "parquet-testing/corrupt_stats.parquet";
    let groups = "SELECT A, COUNT(*) FROM t GROUP BY A";
    let group = json!([["2021-01-01 12:00:00", 5]]);
    assert_rows_or_refused(name, groups, group, &["compressed with ZSTD"]);
}

/// Parquet.Net's ranges of TIMESTAMP columns are not their rows' (`corrupt_stats.parquet`'s say
/// 04:00 of rows of 12:00), so none is used: not the footer's, to pass over row groups or to
/// answer MIN and MAX, nor its page headers', to pass over pages.
#[test]
fn parquet_net_timestamp_ranges_are_not_believed() {
    let wrong = std::fs::read(fixture("parquet-testing/corrupt_stats.parquet")).unwrap();
    let [said, is] = [1_609_473_600_000i64, 1_609_502_400_000].map(i64::to_le_bytes);
    let tail = wrong.len() - 8;
    let footer = u32::from_le_bytes(wrong[tail..][..4].try_into().unwrap()) as usize;
    let footer = tail - footer..tail;
    // The file with each range within `bytes` its rows' own.
    let corrected = |bytes: std::ops::Range<usize>| {
        let mut file = wrong.clone();
        let mut ranges = 0;
        for at in bytes {
            if file[at..][..8] == said {
                file[at..][..8].copy_from_slice(&is);
                ranges += 1;
            }
        }
        // Both columns' least and greatest, each in the current field and the deprecated one.
        assert_eq!(ranges, 8);
        file
    };
    let only_footer_wrong = corrected(4..footer.start);
    let only_pages_wrong = corrected(footer);
    let noon = "2021-01-01 12:00:00";
    let answers = [
        (
            "COUNT(*) FROM t WHERE A = '2021-01-01 12:00:00'",
            json!([[10]]),
        ),
        (
            "COUNT(*) FROM t WHERE A > '2021-01-01 10:00:00'",
            json!([[10]]),
        ),
        (
            "COUNT(*) FROM t WHERE A < '2021-01-01 10:00:00'",
            json!([[0]]),
        ),
        ("MIN(A), MAX(A) FROM t", json!([[noon, noon]])),
    ];
    // A table of the file twice, as one row group is kept of a table a filter rules out whole.
    let run = jobs::FileRun {
        table: "t",
        types: &[],
        batch_rows: 1024,
        nodes: 1,
        executor: Executor::Single(Order::Tiers),
        budget: Some(jobs::FILE_BUDGET),
        hash_reducers: None,
    };
    for (which, file) in [
        ("both", &wrong),
        ("footer", &only_footer_wrong),
        ("pages", &only_pages_wrong),
    ] {
        let paths = [0, 1].map(|copy| TempPath::new(&format!("parquet-net-{which}-{copy}")));
        for path in &paths {
            std::fs::write(path, file).unwrap();
        }
        let tables = [("t", paths.iter().map(|path| path.to_path_buf()).collect())];
        for (sql, expected) in &answers {
            let sql = format!("SELECT {sql}");
            let answer = jobs::staged_tables_answer(&tables, &sql, &run).unwrap();
            let rows = serde_json::from_str::<Value>(&answer).unwrap()["rows"].take();
            assert_eq!(rows, *expected, "{which} wrong: {sql}");
        }
    }
}

/// many_pages_per_chunk.test: more than 32,767 pages in one column chunk. DuckDB 1.3.2 cannot
/// write it (DATA_PAGE_SIZE_LIMIT), so it is built here: 40,000 booleans, one per page. The
/// encrypted file is not ported.
#[test]
fn many_pages_per_chunk() {
    let values: Vec<bool> = (0..40_000).map(|i| i % 2 == 0).collect();
    let pages = values
        .chunks(1)
        .map(|value| required("value", 1, ColumnValues::Bool(value)))
        .collect();
    let stats = ChunkStats {
        null_count: Some(0),
        range: Some(ValueRange::Bool {
            min: false,
            max: true,
        }),
    };
    let whole = required("value", values.len(), ColumnValues::Bool(&values));
    let file = paged_file(&[(whole, pages, stats)]);
    let sql = "SELECT COUNT(*), SUM(value) FROM t";
    assert_eq!(memory_rows(&file, sql), json!([[40000, 20000]]));
}

/// delta_byte_array.test: DELTA_BYTE_ARRAY and DELTA_LENGTH_BYTE_ARRAY strings. DuckDB
/// compares every row; here each column's counts, distinct count, MIN and MAX, with DuckDB's
/// answers. Its long DELTA_LENGTH_BYTE_ARRAY strings over small pages are built here page by
/// page, as DuckDB 1.3.2 cannot write them.
#[test]
fn delta_byte_arrays() {
    let columns = [
        "c_customer_id",
        "c_salutation",
        "c_first_name",
        "c_last_name",
        "c_preferred_cust_flag",
        "c_birth_country",
        "c_login",
        "c_email_address",
        "c_last_review_date",
    ];
    let queries: Vec<String> = columns
        .iter()
        .map(|c| {
            format!("SELECT COUNT(*), COUNT({c}), COUNT(DISTINCT {c}), MIN({c}), MAX({c}) FROM t")
        })
        .collect();
    let queries: Vec<&str> = queries.iter().map(String::as_str).collect();
    let name = "parquet-testing/delta_byte_array.parquet";
    assert_duckdb_answers(
        name,
        "duckdb_parquet_delta_byte_array",
        &queries,
        &[7, 1024],
    );

    // ZSTD pages, which a build without the `zstd` feature refuses.
    let name = "parquet-testing/delta_length_byte_array.parquet";
    let fruit = "SELECT COUNT(*), COUNT(DISTINCT FRUIT), MIN(FRUIT), MAX(FRUIT) FROM t";
    let expected = json!([[1000, 1000, "apple_banana_mango0", "apple_banana_mango99856"]]);
    match cfg!(feature = "zstd") {
        true => assert_rows(name, fruit, &[7, 1024], expected),
        false => assert_rows_or_refused(name, fruit, expected, &["NotBuilt(Zstd)"]),
    }

    let ids: Vec<i64> = (0..4096).collect();
    let strings: Vec<Vec<u8>> = ids
        .iter()
        .map(|i| format!("{}{i}", "page-backed-".repeat(8)).into_bytes())
        .collect();
    let values: Vec<&[u8]> = strings.iter().map(Vec::as_slice).collect();
    let pages = |rows: usize| -> Vec<(usize, usize)> {
        (0..ids.len())
            .step_by(rows)
            .map(|at| (at, (at + rows).min(ids.len())))
            .collect()
    };
    let id_pages = pages(1000)
        .into_iter()
        .map(|(from, to)| required("i", to - from, ColumnValues::I64(&ids[from..to])))
        .collect();
    let string_pages = pages(150)
        .into_iter()
        .map(|(from, to)| {
            required(
                "s",
                to - from,
                ColumnValues::DeltaLengthBytes(&values[from..to]),
            )
        })
        .collect();
    let id_stats = ChunkStats {
        null_count: Some(0),
        range: Some(ValueRange::I64 { min: 0, max: 4095 }),
    };
    let string_stats = ChunkStats {
        null_count: Some(0),
        range: None,
    };
    let file = paged_file(&[
        (
            required("i", ids.len(), ColumnValues::I64(&ids)),
            id_pages,
            id_stats,
        ),
        (
            required("s", ids.len(), ColumnValues::DeltaLengthBytes(&values)),
            string_pages,
            string_stats,
        ),
    ]);
    let prefix = "page-backed-".repeat(8);
    let sql = "SELECT COUNT(*), COUNT(DISTINCT s), MIN(s), MAX(s), SUM(STRLEN(s)) FROM t";
    // 4,096 strings of 96 bytes and the digits of 0 to 4,095.
    let expected = json!([[
        4096,
        4096,
        format!("{prefix}0"),
        format!("{prefix}999"),
        408_490
    ]]);
    assert_eq!(memory_rows(&file, sql), expected);
    let row = "SELECT i, s FROM t WHERE i = 2049";
    assert_eq!(
        memory_rows(&file, row),
        json!([[2049, format!("{prefix}2049")]])
    );
}

/// rle_bool.test: booleans RLE encoded, in a V2 data page and in a V1 one. WCOL prints a
/// boolean as 1 or 0. The list column of `datapage_v2.snappy.parquet` is not ported.
#[test]
fn rle_booleans() {
    let name = "parquet-testing/arrow/datapage_v2.snappy.parquet";
    let sql = "SELECT a, b, c, d FROM t ORDER BY b";
    let expected = json!([
        ["abc", 1, 2, 1],
        ["abc", 2, 3, 1],
        ["abc", 3, 4, 1],
        [null, 4, 5, 0],
        ["abc", 5, 2, 1]
    ]);
    assert_rows(name, sql, &[1, 1024], expected);
    // GZIP (codec 2) is a WCOL feature that a build may leave out; with it, WCOL
    // refuses this file's one page as malformed today.
    let name = "parquet-testing/rle_boolean_encoding.parquet";
    let sql = "SELECT datatype_boolean, COUNT(*) FROM t GROUP BY datatype_boolean \
               ORDER BY datatype_boolean";
    let expected = json!([[0, 26], [1, 36], [null, 6]]);
    let refusals = ["compressed with gzip", "its header is damaged"];
    assert_rows_or_refused(name, sql, expected, &refusals);
}

/// Not a DuckDB test: a NULL row's dictionary id is never read. A writer gives a column chunk
/// that is NULL in every row an empty dictionary page, past whose end any id would be.
/// `COL_VARIANT` is one NULL row of text.
#[test]
fn text_min_max_over_an_empty_dictionary() {
    let name = "parquet-testing/date-with-timezone-int64.parquet";
    let sql = "SELECT COUNT(*), COUNT(COL_VARIANT), MIN(COL_VARIANT), MAX(COL_VARIANT) FROM t";
    assert_rows(name, sql, &[1024], json!([[1, 0, null, null]]));
}

/// As [`text_min_max_over_an_empty_dictionary`], for the values `approx_count_distinct`
/// sketches: `cancelled_at` (a TIMESTAMP in INT64) and `location_id` (DOUBLE) are 187 NULL
/// rows each.
#[test]
fn approx_count_distinct_over_an_empty_dictionary() {
    let name = "parquet-testing/bug14120-dict-nulls-only.parquet";
    let sql = "SELECT COUNT(*), COUNT(cancelled_at), approx_count_distinct(cancelled_at), \
               approx_count_distinct(location_id) FROM t";
    assert_rows(name, sql, &[7, 1024], json!([[187, 0, 0, 0]]));
}
