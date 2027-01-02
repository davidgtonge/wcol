//! Vortex files as tables, as `wcol` reads them (`docs/vortex.md`): each query answers as it does
//! over the same rows of Parquet. The files are `wcol-vortex`'s fixtures, by the official writer.

#[path = "../common/jobs.rs"]
mod jobs;
#[path = "../common/temp.rs"]
mod temp;

use std::path::{Path, PathBuf};

use jobs::{same_answer, staged_tables_answer, table_answer, Failed, FileRun, FILE_BUDGET};
use temp::TempPath;
use wcol_data::error::ErrorClass;
use wcol_host::run_native::Threads;

fn fixture(name: &str) -> PathBuf {
    let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/../wcol-vortex/tests/fixtures");
    Path::new(fixtures).join(name)
}

fn run(threads: usize, budget: u64) -> FileRun<'static> {
    FileRun {
        table: "t",
        types: &[("day", "DATE")],
        batch_rows: 32_768,
        nodes: threads as u32,
        executor: Threads::new(threads).into(),
        budget: Some(budget),
        hash_reducers: None,
    }
}

/// `small`'s columns have no `day` to type.
fn untyped(threads: usize) -> FileRun<'static> {
    FileRun {
        types: &[],
        ..run(threads, FILE_BUDGET)
    }
}

/// 300,000 rows, which several scans share, with NULLs in most columns.
const LONG: [&str; 20] = [
    "SELECT COUNT(*) FROM t",
    "SELECT COUNT(*), COUNT(code), COUNT(amount), COUNT(price), COUNT(paid), COUNT(word) FROM t",
    "SELECT MIN(day), MAX(day), MIN(amount), MAX(amount), MIN(word), MAX(page) FROM t",
    "SELECT SUM(code), AVG(amount), SUM(price), SUM(minute) FROM t",
    "SELECT COUNT(*) FROM t WHERE code > 20 AND word <> 'one'",
    "SELECT COUNT(*) FROM t WHERE word IS NULL OR paid IS NULL",
    "SELECT COUNT(*) FROM t WHERE page LIKE '%99%'",
    "SELECT COUNT(DISTINCT page), COUNT(DISTINCT amount) FROM t",
    "SELECT code, COUNT(*) FROM t GROUP BY code ORDER BY code",
    "SELECT word, paid, COUNT(*), SUM(amount) FROM t GROUP BY word, paid ORDER BY word, paid",
    "SELECT page, COUNT(*) AS c, MAX(price) FROM t GROUP BY page ORDER BY c DESC, page LIMIT 20",
    "SELECT page, minute, COUNT(*) AS c FROM t GROUP BY page, minute ORDER BY page, minute LIMIT 50",
    "SELECT word, COUNT(DISTINCT minute) FROM t GROUP BY word ORDER BY word",
    "SELECT day, COUNT(*) FROM t WHERE day >= DATE '2011-02-01' GROUP BY day ORDER BY day",
    "SELECT length(page) AS l, COUNT(*) FROM t GROUP BY l ORDER BY l",
    "SELECT upper(word) AS w, AVG(price) FROM t GROUP BY w ORDER BY w",
    "SELECT * FROM t WHERE amount IS NOT NULL ORDER BY amount DESC, minute LIMIT 10",
    "SELECT minute, word FROM t WHERE minute BETWEEN 2182 AND 2186 ORDER BY minute, word",
    "SELECT page, minute FROM t ORDER BY page DESC, minute LIMIT 7 OFFSET 1000",
    "SELECT minute, ROW_NUMBER() OVER (PARTITION BY word ORDER BY minute) AS r FROM t ORDER BY r DESC, minute LIMIT 5",
];

/// One query's answer over both files.
fn assert_same(name: &str, sql: &str, run: &FileRun<'_>) {
    let answer = |kind: &str| {
        table_answer(&fixture(&format!("{name}.{kind}")), sql, run)
            .unwrap_or_else(|why| panic!("{sql}, over {kind}: {why}"))
    };
    let (vortex, parquet) = (answer("vortex"), answer("parquet"));
    let rows = |answer: &str| {
        answer
            .split_once("\"rows\":")
            .map(|(_, rows)| rows.to_owned())
    };
    assert!(rows(&parquet).is_some_and(|rows| rows != "[]}"), "{sql}");
    assert!(
        same_answer(&vortex, &parquet, true),
        "{sql}\nover Vortex: {vortex}\nover Parquet: {parquet}"
    );
}

#[test]
fn queries_answer_as_over_parquet_on_one_thread_and_on_four() {
    for sql in LONG {
        for threads in [1, 4] {
            assert_same("long", sql, &run(threads, FILE_BUDGET));
        }
    }
}

/// Groups and sorts that do not fit are spilled, and what a scan holds is within the budget.
#[test]
fn queries_answer_as_over_parquet_in_little_memory() {
    for sql in LONG {
        assert_same("long", sql, &run(2, 32 << 20));
    }
}

/// A condition on `zones`, whose columns' values rise from zone to zone, at times of others joined.
/// Not `unsigned`, whose values over Parquet are refused. Literals lie about the ends of zones, and its texts are longer than a zone's bounds.
fn condition(random: &mut impl FnMut(usize) -> usize, depth: usize) -> String {
    if depth > 0 && random(3) > 0 {
        let (left, right) = (condition(random, depth - 1), condition(random, depth - 1));
        return match random(4) {
            0 => format!("NOT ({left})"),
            1 => format!("({left} OR {right})"),
            _ => format!("({left} AND {right})"),
        };
    }
    let (zone, more) = (random(7) as i64 - 1, random(10) as i64 - 1);
    let long =
        "a text longer than the 64 bytes that a bound of it is cut to, and the same in each zone ";
    let (column, value) = match random(7) {
        0 => ("number", (1000 * zone + more - 2500).to_string()),
        1 => ("big", ((zone << 40) + more).to_string()),
        2 => ("nulls", (10 * zone + more).to_string()),
        3 => ("float", format!("{}.5", zone.max(0))),
        4 => ("text", format!("'{zone}{more}'")),
        5 => ("long", format!("'{long}{zone}{more}'")),
        _ => ("cut", format!("'{zone} {long}{more}'")),
    };
    let text = value.trim_matches('\'');
    let not = ["", "NOT "][random(2)];
    match random(10) {
        0 => format!("{column} IS {not}NULL"),
        1 => format!("{column} {not}IN ({value}, {value})"),
        2 if value.starts_with('\'') => {
            let cut = &text[..random(text.len() + 1)];
            format!("{column} {not}LIKE '{cut}%'")
        }
        3 if value.starts_with('\'') => format!("{column} {not}LIKE '%{more}'"),
        _ => {
            let op = ["=", "<>", "<", "<=", ">", ">="][random(6)];
            format!("{column} {op} {value}")
        }
    }
}

/// A zone passed over though a row of it passes would be rows lost, and no error.
#[test]
fn random_filters_over_zones_answer_as_over_parquet() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % below as u64) as usize
    };
    for _ in 0..300 {
        let wanted = condition(&mut random, 2);
        let sql = format!(
            "SELECT COUNT(*), COUNT(nulls), SUM(number), MIN(big), MAX(big), MAX(cut) FROM t \
             WHERE {wanted}"
        );
        assert_same("zones", &sql, &untyped(1));
    }
}

/// Every encoding and type that is read, each with NULLs and without.
#[test]
fn every_column_reads_as_over_parquet() {
    let leaves = table_answer(
        &fixture("small.vortex"),
        "SELECT * FROM t LIMIT 1",
        &untyped(1),
    );
    let answer: serde_json::Value = serde_json::from_str(&leaves.unwrap()).unwrap();
    let columns = answer["columns"].as_array().unwrap();
    assert_eq!(columns.len(), 42);
    for column in columns {
        let column = column.as_str().or(column["name"].as_str()).unwrap();
        // Parquet's is refused unless statistics bound it.
        if column.starts_with("u32") {
            continue;
        }
        let sql = format!(
            "SELECT {column}, COUNT(*) FROM t GROUP BY {column} ORDER BY COUNT(*) DESC, {column}"
        );
        // A binary value is no text to print.
        if column != "text_binary" {
            assert_same("small", &sql, &untyped(2));
        }
        let sql = format!("SELECT COUNT({column}), COUNT(DISTINCT {column}) FROM t");
        assert_same("small", &sql, &untyped(2));
    }
}

/// Most floats are held as integers or in two parts, with NaNs, infinities and zeros patched in.
#[test]
fn floats_answer_as_over_parquet() {
    for sql in [
        "SELECT SUM(f64_price), AVG(f32_price), MIN(f64_gauss), MAX(f32_random) FROM t",
        "SELECT COUNT(f64_price_nulls), SUM(f64_price_nulls), SUM(f32_gauss_odd) FROM t WHERE f64_few > 1",
        "SELECT COUNT(*) FROM t WHERE f64_odd > 500",
        "SELECT COUNT(*), SUM(f64_whole) FROM t WHERE f32_odd_nulls <= 250.5 AND f64_price < 900",
        "SELECT COUNT(*) FROM t WHERE f64_odd_nulls IS NULL AND f32_quarter_nulls IS NOT NULL",
        "SELECT f64_quarter, COUNT(*) FROM t GROUP BY f64_quarter ORDER BY 2 DESC, 1 LIMIT 20",
        "SELECT f32_few, f64_few, COUNT(*) FROM t GROUP BY f32_few, f64_few ORDER BY 3, 1, 2",
        "SELECT f64_degrees, f32_degrees, f64_small, f32_large FROM t ORDER BY f64_degrees DESC LIMIT 9",
        "SELECT COUNT(DISTINCT f64_odd), COUNT(DISTINCT f32_odd), COUNT(DISTINCT f64_gauss_odd) FROM t",
    ] {
        for threads in [1, 4] {
            assert_same("floats", sql, &untyped(threads));
        }
    }
}

/// Dates, times, timestamps of each unit and decimals, as their values print too.
#[test]
fn dates_times_and_decimals_answer_as_over_parquet() {
    let names = table_answer(
        &fixture("dates.vortex"),
        "SELECT * FROM t LIMIT 1",
        &untyped(1),
    );
    let answer: serde_json::Value = serde_json::from_str(&names.unwrap()).unwrap();
    let columns = answer["columns"].as_array().unwrap();
    assert!(columns.len() > 60, "{}", columns.len());
    for column in columns {
        let of = column.as_str().or(column["name"].as_str()).unwrap();
        for sql in [
            format!("SELECT {of}, COUNT(*) FROM t GROUP BY {of} ORDER BY 2 DESC, 1 LIMIT 300"),
            format!("SELECT COUNT({of}), COUNT(DISTINCT {of}), MIN({of}), MAX({of}) FROM t"),
        ] {
            assert_same("dates", &sql, &untyped(2));
        }
    }
    for sql in [
        "SELECT EXTRACT(year FROM at_us), COUNT(*) FROM t GROUP BY 1 ORDER BY 1",
        "SELECT date_trunc('month', at_ns_whole), COUNT(*) FROM t GROUP BY 1 ORDER BY 1 LIMIT 50",
        "SELECT SUM(decimal_9_2), AVG(decimal_18_4), SUM(decimal_4_2 * decimal_9_2) FROM t",
        "SELECT SUM(decimal_12_0_nulls) FROM t WHERE decimal_4_2_nulls > 12.5",
        "SELECT COUNT(*) FROM t WHERE date < DATE '1970-01-01' \
         AND at_ms_whole >= TIMESTAMP '1999-12-31 23:00:00'",
        "SELECT COUNT(*) FROM t WHERE at_s > TIMESTAMP '1970-01-01' OR at_us_nulls IS NULL",
        "SELECT date, decimal_4_2, zoned FROM t WHERE time_us > '12:00:00' \
         ORDER BY zoned LIMIT 20",
    ] {
        assert_same("dates", sql, &untyped(4));
    }
}

/// Filters of `spans`, whose zones hold values apart from each other's, by literals about their
/// ends.
#[test]
fn filters_over_zones_of_dates_and_decimals_answer_as_over_parquet() {
    for (column, literals) in [
        (
            "day",
            [
                "DATE '1965-11-23'",
                "DATE '1971-05-16'",
                "DATE '1971-05-20'",
                "DATE '2000-01-01'",
            ],
        ),
        (
            "time",
            [
                "'00:00:00'",
                "'02:46:40.000003'",
                "'05:33:20'",
                "'23:00:00'",
            ],
        ),
        (
            "at",
            [
                "TIMESTAMP '1966-10-31 14:13:20'",
                "TIMESTAMP '1970-01-01 00:00:03.000004'",
                "TIMESTAMP '1973-03-03 09:46:40'",
                "TIMESTAMP '1973-03-03 09:46:47.000007'",
            ],
        ),
        (
            "whole",
            [
                "TIMESTAMP '1966-10-31 14:13:22'",
                "TIMESTAMP '1970-01-01'",
                "TIMESTAMP '1973-03-03 09:46:45'",
                "TIMESTAMP '1976-05-03 19:33:21'",
            ],
        ),
        ("price", ["-15", "-5.0", "5.03", "15.07"]),
        (
            "amount",
            [
                "-1000000000000",
                "0.04",
                "1000000000000.02",
                "2000000000000.07",
            ],
        ),
    ] {
        for literal in literals {
            for op in ["=", "<>", "<", "<=", ">", ">="] {
                let sql = format!(
                    "SELECT COUNT(*), SUM(id), MAX({column}) FROM t WHERE {column} {op} {literal}"
                );
                assert_same("spans", &sql, &untyped(1));
            }
        }
        let [first, second, ..] = literals;
        let sql =
            format!("SELECT COUNT(*) FROM t WHERE {column} IN ({first}, {second}) OR id = 9000");
        let little = FileRun {
            budget: Some(32 << 20),
            ..untyped(2)
        };
        assert_same("spans", &sql, &little);
    }
}

#[test]
fn a_vortex_table_joins_a_parquet_one() {
    let tables = |left: &str, right: &str| {
        let [left, right] = [left, right].map(|name| vec![fixture(name)]);
        [("l", left), ("t", right)]
    };
    for sql in [
        "SELECT t.word, COUNT(*), SUM(l.i32) FROM t JOIN l ON t.code = l.narrow GROUP BY t.word \
         ORDER BY t.word",
        "SELECT t.minute, l.text_few FROM l LEFT JOIN t ON l.few = t.amount ORDER BY 2, 1 LIMIT 9",
    ] {
        let run = run(4, FILE_BUDGET);
        let answer = |left, right| staged_tables_answer(&tables(left, right), sql, &run).unwrap();
        let expected = answer("small.parquet", "long.parquet");
        for (left, right) in [
            ("small.vortex", "long.parquet"),
            ("small.parquet", "long.vortex"),
            ("small.vortex", "long.vortex"),
        ] {
            let joined = answer(left, right);
            assert!(
                same_answer(&joined, &expected, true),
                "{left}, {right}: {joined}"
            );
        }
    }
}

#[test]
fn a_file_of_no_row_answers() {
    for (sql, rows) in [
        ("SELECT COUNT(*), SUM(i32) FROM t", "[[0,null]]"),
        ("SELECT i32 FROM t", "[]"),
    ] {
        let answer = table_answer(&fixture("empty.vortex"), sql, &untyped(2)).unwrap();
        assert!(answer.ends_with(&format!("\"rows\":{rows}}}")), "{answer}");
    }
}

#[test]
fn a_file_is_known_by_its_first_bytes_whatever_its_name() {
    for (fixture, name) in [
        ("small.vortex", "vortex.parquet"),
        ("small.parquet", "parquet.vortex"),
    ] {
        let path = TempPath::new(name);
        std::fs::copy(self::fixture(fixture), &path).unwrap();
        let answer = table_answer(&path, "SELECT COUNT(*) FROM t", &untyped(1)).unwrap();
        assert!(answer.ends_with("\"rows\":[[1100]]}"), "{answer}");
    }
}

#[test]
fn what_is_not_read_is_refused_by_name() {
    let (file, run) = (fixture("long.vortex"), run(1, FILE_BUDGET));
    let two = [("t", vec![file.clone(), file.clone()])];
    let (failed, why) = staged_tables_answer(&two, "SELECT COUNT(*) FROM t", &run).unwrap_err();
    assert_eq!(
        (failed, why.class()),
        (Failed::Planning, ErrorClass::Refused)
    );
    let message = "table t has several files: a table of Vortex has one";
    assert!(why.to_string().contains(message), "{why}");
}

/// A file opens whatever its columns are: one of a type that is not read is refused where a query
/// uses it, by its name.
#[test]
fn a_column_of_a_type_not_read_is_refused_where_it_is_used() {
    for sql in [
        "SELECT COUNT(*) FROM t",
        "SELECT word, COUNT(*), SUM(id) FROM t GROUP BY word ORDER BY word",
        "SELECT id FROM t WHERE word = 'two' ORDER BY id DESC LIMIT 5",
    ] {
        assert_same("mixed", sql, &untyped(2));
    }
    for (sql, column, ty) in [
        ("SELECT * FROM t", "tags", "the list type"),
        ("SELECT id, place FROM t", "place", "the struct type"),
        (
            "SELECT COUNT(big) FROM t",
            "big",
            "unsigned 64-bit integers",
        ),
        ("SELECT id FROM t WHERE half > 1", "half", "16-bit floats"),
        (
            "SELECT SUM(wide) FROM t",
            "wide",
            "decimals of 38 digits, 2 of them after the point,",
        ),
    ] {
        let why = table_answer(&fixture("mixed.vortex"), sql, &untyped(1)).unwrap_err();
        assert_eq!(why.class(), ErrorClass::Refused, "{sql}: {why}");
        let message = format!("column {column}: Vortex: a column of {ty} is not read");
        assert!(why.to_string().ends_with(&message), "{sql}: {why}");
    }
}

/// A budget that a column's segment does not fit says so, and which column's.
#[test]
fn a_budget_too_small_names_the_column_that_needs_more() {
    let strings = fixture("strings.vortex");
    let run = FileRun {
        budget: Some(1 << 20),
        ..untyped(1)
    };
    let why = table_answer(&strings, "SELECT MAX(names), MAX(noise) FROM t", &run).unwrap_err();
    assert_eq!(why.class(), ErrorClass::Refused, "{why}");
    for part in ["Column ", "its largest segment, which is held whole, is "] {
        assert!(why.to_string().contains(part), "{why}");
    }
}

/// Whatever byte is wrong, a query ends in an answer or an error that names no fault of WCOL's.
#[test]
fn a_damaged_file_is_an_error_or_an_answer() {
    let whole = std::fs::read(fixture("small.vortex")).unwrap();
    let damaged = TempPath::new("damaged.vortex");
    let sql = "SELECT i32_nulls, runs, sparse, text_few, text_urls_nulls, COUNT(*) FROM t \
               GROUP BY ALL ORDER BY ALL LIMIT 3";
    let mut errors = 0;
    let mut answer = |bytes: &[u8], what: &str| {
        std::fs::write(&*damaged, bytes).unwrap();
        if let Err(why) = table_answer(&damaged, sql, &untyped(2)) {
            let class = why.class();
            assert!(
                matches!(class, ErrorClass::BadInput | ErrorClass::Refused),
                "{what}: {class:?}: {why}"
            );
            errors += 1;
        }
    };
    for len in (0..whole.len()).step_by(whole.len() / 60) {
        answer(&whole[..len], &format!("cut to {len} bytes"));
    }
    let footer = whole.len() - (6 << 10);
    let places = (0..footer)
        .step_by(1201)
        .chain((footer..whole.len()).step_by(37));
    for at in places {
        let mut bytes = whole.clone();
        bytes[at] ^= 0xff;
        answer(&bytes, &format!("byte {at} flipped"));
    }
    assert!(errors > 100, "damage found only {errors} times");
}
