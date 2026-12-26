//! Hand-parser frontend → WCOL logical → physical plan for ClickBench SQL.

use std::fs;
use std::path::PathBuf;

use wcol_exec::program::types::NodeId;
use wcol_plan::plan::{lower_to_physical, plan_sql, ParquetMetadataCatalog, PhysicalPlannerConfig};

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn hand_parser_lowers_clickbench_queries_to_physical_plans() {
    let schema = root().join("data/hits_subset_500k.parquet");
    if !schema.is_file() {
        eprintln!("skip: missing {}", schema.display());
        return;
    }
    let tsv = root().join("scripts/clickbench-queries.tsv");
    let (_file, footer) = wcol_parquet::open_plan(&schema).unwrap();
    let metadata =
        ParquetMetadataCatalog::from_footers("hits", &[("hits_subset_500k.parquet", &footer)]);
    let nodes = [NodeId(0), NodeId(1)];
    let config = PhysicalPlannerConfig::default();

    let mut lowered = 0usize;
    let mut skipped = 0usize;
    for line in fs::read_to_string(&tsv).unwrap().lines() {
        if line.is_empty() {
            continue;
        }
        let Some((_id, sql)) = line.split_once('\t') else {
            continue;
        };
        let sql = sql.trim().trim_end_matches(';');
        let logical = match plan_sql(sql, &footer) {
            Ok((logical, _)) => logical,
            Err(_) => {
                skipped += 1;
                continue;
            }
        };
        lower_to_physical(&logical, &metadata, &nodes, &config)
            .unwrap_or_else(|err| panic!("physical plan failed for {sql}: {err}"));
        lowered += 1;
    }
    eprintln!("hand parser: {lowered} physical plans, {skipped} skipped by parser");
    assert!(
        lowered >= 40,
        "expected most ClickBench queries to lower via hand parser, got {lowered}"
    );
}

#[test]
fn a_column_the_table_lacks_is_the_requests_and_only_what_wcol_cannot_run_is_unsupported() {
    use wcol_data::error::ErrorClass;
    let schema = root().join("data/hits_subset_500k.parquet");
    let (_file, footer) = wcol_parquet::open_plan(&schema).unwrap();
    for sql in [
        "SELECT NoSuchColumn FROM hits",
        "SELECT URL FROM hits ORDER BY NoSuchColumn LIMIT 10",
        "SELECT COUNT(*) FROM hits WHERE NoSuchColumn <> 0",
    ] {
        let unknown = plan_sql(sql, &footer).unwrap_err();
        assert_eq!(unknown.class(), ErrorClass::BadInput, "{sql}");
        assert_eq!(unknown.as_str(), "unknown column \"NoSuchColumn\"", "{sql}");
    }
    for sql in ["SELEKT 1", "SELECT sqrt(UserID) FROM hits"] {
        let unsupported = plan_sql(sql, &footer).unwrap_err();
        assert_eq!(unsupported.class(), ErrorClass::Refused, "{sql}");
        assert!(
            unsupported
                .as_str()
                .starts_with("sql is not supported by the planner: "),
            "{unsupported}"
        );
    }
    // Text no SQL is, as DuckDB's parser says too, is the request's as well.
    for (sql, why) in [
        (
            "SELECT COUNT(*) FROM hits WHERE URL = 'x",
            "invalid sql: unterminated string literal at 38",
        ),
        (
            "SELECT URL \\ 2 FROM hits",
            "invalid sql: unexpected character at 11",
        ),
    ] {
        let invalid = plan_sql(sql, &footer).unwrap_err();
        assert_eq!(invalid.class(), ErrorClass::BadInput, "{sql}");
        assert_eq!(invalid.as_str(), why, "{sql}");
    }
}

/// A pattern or rewrite the scan cannot run as RE2 does is refused with why: its size, a class
/// the scan lacks, its groups, or a group its rewrite names that it does not have. Where the
/// reason is `regex-automata`'s, its wording is its own to change: ours comes before it, names
/// the pattern, and a reason follows.
#[test]
fn a_refused_pattern_says_why_it_is_refused() {
    use wcol_data::error::ErrorClass;
    /// Whose words end the refusal: ours, all of them, or the regex crate's after ours.
    enum Why {
        Ours(String),
        Theirs(String),
    }
    let schema = root().join("data/hits_subset_500k.parquet");
    let (_file, footer) = wcol_parquet::open_plan(&schema).unwrap();
    let matches = |pattern: &str, why: Option<&str>| {
        let sql = format!("SELECT COUNT(*) FROM hits WHERE regexp_matches(URL, '{pattern}')");
        let refused = "a regular expression the scan cannot run as RE2 does";
        let ours = format!("{refused}: regular expression {pattern:?}: ");
        match why {
            Some(why) => (sql, Why::Ours(ours + why)),
            None => (sql, Why::Theirs(ours)),
        }
    };
    let replace = |pattern: &str, rewrite: &str, why: Option<&str>| {
        let replaced = format!("REGEXP_REPLACE(URL, '{pattern}', '{rewrite}')");
        let sql = format!("SELECT {replaced} AS k FROM hits GROUP BY k");
        let refused = "a REGEXP_REPLACE pattern or rewrite the scan cannot run as RE2 does";
        match why {
            Some(why) => (sql, Why::Ours(format!("{refused}: {why}"))),
            None => {
                let ours = format!("{refused}: regular expression {pattern:?}: ");
                (sql, Why::Theirs(ours))
            }
        }
    };
    let cases = [
        // A word boundary, and a pattern past the size the scan compiles.
        matches(r"a\bc", None),
        matches("a{1000}b{1000}", None),
        matches(r"\pL+x", Some("Unicode classes are not built in")),
        replace(r"\bx", "b", None),
        replace(
            &"(a)".repeat(10),
            "b",
            Some("REGEXP_REPLACE pattern with more than 9 groups"),
        ),
        replace(
            "a",
            r"\1",
            Some("REGEXP_REPLACE rewrite names group 1 of a pattern with 0"),
        ),
        replace(
            "a",
            r"b\",
            Some("a backslash in a REGEXP_REPLACE rewrite comes before a digit or a backslash"),
        ),
    ];
    let planner = "sql is not supported by the planner: unsupported sql: ";
    for (sql, why) in cases {
        let refused = plan_sql(&sql, &footer).unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused, "{sql}");
        match why {
            Why::Ours(ours) => assert_eq!(refused.as_str(), format!("{planner}{ours}"), "{sql}"),
            Why::Theirs(ours) => {
                let theirs = refused.as_str().strip_prefix(&format!("{planner}{ours}"));
                assert!(
                    theirs.is_some_and(|why| !why.trim().is_empty()),
                    "{sql}: {refused}"
                );
            }
        }
    }
}
