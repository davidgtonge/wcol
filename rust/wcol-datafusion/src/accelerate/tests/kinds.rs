//! Every kind of query that WCOL can do a part of, against DataFusion alone: those too that it is not
//! faster at, and so not given.

use datafusion_physical_plan::displayable;

use super::common::{answer, rows};
use super::*;
use std::path::PathBuf;

use datafusion::parquet::arrow::ArrowWriter;

/// A file, which goes when its test ends.
struct File(PathBuf);

impl Drop for File {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// [`rows`] as the table `t` of DataFusion alone, and beside a WCOL that is given all it can do.
async fn both(test: &str) -> (File, [SessionContext; 2]) {
    let name = format!("wcol-kinds-{test}-{}.parquet", std::process::id());
    let file = File(std::env::temp_dir().join(name));
    let (rows, to) = (rows(), std::fs::File::create(&file.0).unwrap());
    let mut writer = ArrowWriter::try_new(to, rows.schema(), None).unwrap();
    writer.write(&rows).unwrap();
    writer.close().unwrap();
    let alone = SessionContext::new();
    let path = file.0.to_str().unwrap();
    let options = Default::default();
    alone.register_parquet("t", path, options).await.unwrap();
    let beside = beside(alone.clone(), |_| Some(0));
    (file, [alone, beside])
}

/// The plan of `sql` as it runs.
async fn planned(context: &SessionContext, sql: &str) -> String {
    let plan = context.sql(sql).await.unwrap();
    let plan = plan.create_physical_plan().await.unwrap();
    let shown = displayable(plan.as_ref()).indent(false).to_string();
    shown
}

/// Whether the plan of `sql` has WCOL do all but its last sort, limit and projections.
async fn is_asked_whole(context: &SessionContext, sql: &str) -> bool {
    let plan = planned(context, sql).await;
    plan.contains("WcolExec") && !plan.contains("AggregateExec") && !plan.contains("FilterExec")
}

/// What WCOL is asked in the plan of `sql`.
async fn asked(context: &SessionContext, sql: &str) -> String {
    let plan = planned(context, sql).await;
    let (_, asked) = plan.split_once("WcolExec: ").expect(&plan);
    asked.lines().next().unwrap().into()
}

/// A grouping, or the first rows, that WCOL is asked for whole are DataFusion's own.
#[tokio::test(flavor = "multi_thread")]
async fn what_wcol_is_asked_whole_is_what_datafusion_finds() {
    let (_file, [alone, beside]) = both("what_wcol_is_asked_whole_is_what_datafusion_finds").await;
    for sql in [
        "SELECT COUNT(*), COUNT(n), SUM(n), AVG(n), MIN(n), MAX(n) FROM t",
        "SELECT AVG(\"Long\"), MIN(day), MAX(day) FROM t",
        "SELECT SUM(n), COUNT(*), AVG(n), MIN(day) FROM t WHERE n > 1000",
        "SELECT COUNT(DISTINCT s), COUNT(DISTINCT n), COUNT(DISTINCT day) FROM t",
        "SELECT s, COUNT(*) FROM t GROUP BY s",
        "SELECT s, COUNT(DISTINCT n) AS u, AVG(n) FROM t WHERE s <> '' GROUP BY s",
        "SELECT s, COUNT(DISTINCT n) AS u FROM t WHERE s <> '' GROUP BY s ORDER BY u, s LIMIT 5",
        "SELECT 7, day, COUNT(DISTINCT s) FROM t GROUP BY 1, day",
        "SELECT COUNT(DISTINCT s) FROM t",
        "SELECT s, COUNT(DISTINCT CAST(n AS BIGINT)) FROM t GROUP BY s HAVING COUNT(DISTINCT CAST(n AS BIGINT)) > 9",
        "SELECT day, s, COUNT(*) AS c FROM t GROUP BY day, s",
        "SELECT DISTINCT s, n FROM t",
        "SELECT s, COUNT(*) AS c FROM t WHERE n > 0 GROUP BY s HAVING COUNT(*) > 40 AND s <> 'a'",
        "SELECT n AS c0, COUNT(*) AS \"C1\" FROM t GROUP BY n",
        "SELECT a.s, COUNT(*) FROM (SELECT s, n AS m FROM t WHERE n > 3) a WHERE m < 9 GROUP BY s",
        "SELECT 7, s, COUNT(*) FROM t GROUP BY 1, s",
        "SELECT s, AVG(length(s)), MAX(length(s)) FROM t GROUP BY s",
        "SELECT n + 1, 3 - n, COUNT(*) FROM t GROUP BY n + 1, 3 - n",
        "SELECT SUM(n + 2), SUM(n - 7) FROM t",
        "SELECT SUM(n), SUM(n + 1), SUM(n + 2) FROM t",
        "SELECT s, SUM(b), COUNT(b), COUNT(DISTINCT b), AVG(b), MAX(b) \
         FROM (SELECT s, CAST(n AS BIGINT) AS b FROM t) GROUP BY s",
        "SELECT n, n - 1, n - 2, COUNT(*) AS c FROM t GROUP BY n, n - 1, n - 2",
        "SELECT wide - 1, wide + 1, COUNT(*) FROM t GROUP BY wide - 1, wide + 1",
        "SELECT date_part('minute', at), date_part('HOUR', at), COUNT(*) FROM t GROUP BY 1, 2",
        "SELECT extract(year FROM at), extract(quarter FROM at), MIN(at) FROM t GROUP BY 1, 2",
        "SELECT date_trunc('month', at) AS m, MAX(at) FROM t GROUP BY m",
        "SELECT date_trunc('hour', at) AS h, COUNT(*) FROM t GROUP BY h ORDER BY h DESC LIMIT 6",
        "SELECT CASE WHEN n > 3 AND s = 'a' THEN s ELSE '' END AS k, COUNT(*) FROM t GROUP BY k",
        "SELECT CASE WHEN n > 3 THEN 'x' WHEN n < 0 THEN s END AS k, COUNT(*) FROM t GROUP BY k",
        r"SELECT regexp_replace(s, '^([^a])(.*)', '\2-\1') AS k, COUNT(*) FROM t GROUP BY k",
        // The first by an order that leaves none tied, NULLs first and last.
        "SELECT n, COUNT(*) FROM t GROUP BY n ORDER BY n DESC LIMIT 5",
        "SELECT n, COUNT(*) FROM t GROUP BY n ORDER BY n LIMIT 5 OFFSET 3",
        "SELECT s, AVG(n) AS a FROM t GROUP BY s ORDER BY a DESC NULLS LAST, s LIMIT 4",
        "SELECT s, COUNT(*) AS c FROM t GROUP BY s ORDER BY c DESC, s NULLS LAST LIMIT 3",
        "SELECT \"Long\", s, x FROM t ORDER BY \"Long\" DESC LIMIT 7",
        "SELECT s FROM t WHERE \"Long\" > 0 ORDER BY \"Long\" LIMIT 9",
        "SELECT * FROM t WHERE s LIKE '%a%' ORDER BY \"Long\" DESC NULLS LAST LIMIT 5",
        // A constant is no key, and to WCOL a whole number there is the position of a column.
        "SELECT \"Long\", n, 2 AS p FROM t WHERE n > 0 ORDER BY p, \"Long\" DESC NULLS LAST LIMIT 3",
        "SELECT 2 AS p, n, COUNT(*) AS c FROM t GROUP BY n ORDER BY p, n DESC LIMIT 3",
        "SELECT p, s, n, COUNT(*) FROM (SELECT 3 AS p, s, n FROM t) GROUP BY p, s, n",
        "SELECT p, s, COUNT(*) FROM (SELECT 'x' AS p, s FROM t) GROUP BY p, s ORDER BY p, s LIMIT 2",
        // Of some of its columns.
        "SELECT s FROM (SELECT s, SUM(n), COUNT(*) AS c FROM t GROUP BY s) ORDER BY c DESC, s LIMIT 2",
        "SELECT c, s FROM (SELECT s, COUNT(DISTINCT n), COUNT(*) AS c FROM t GROUP BY s) WHERE c > 9",
        "SELECT a FROM (SELECT SUM(n) AS a, MIN(day) AS b FROM t WHERE n > 1000)",
        "SELECT a FROM (SELECT \"Long\" AS a, s FROM t ORDER BY s, a LIMIT 9)",
    ] {
        assert!(is_asked_whole(&beside, sql).await, "{sql}");
        assert_eq!(
            answer(&beside, sql).await,
            answer(&alone, sql).await,
            "{sql}"
        );
    }
    // Any of its groups.
    let some = "SELECT s, COUNT(*) FROM t GROUP BY s LIMIT 3";
    assert!(is_asked_whole(&beside, some).await);
    let (some, all) = (
        answer(&beside, some).await,
        "SELECT s, COUNT(*) FROM t GROUP BY s",
    );
    let all = answer(&alone, all).await;
    assert!(some.len() == 3 && some.iter().all(|row| all.contains(row)));
}

/// What may not be the same is DataFusion's to do.
#[tokio::test(flavor = "multi_thread")]
async fn what_wcol_may_answer_otherwise_is_not_asked_whole() {
    let (_file, [alone, beside]) = both("what_wcol_may_answer_otherwise_is_not_asked_whole").await;
    for sql in [
        "SELECT x, COUNT(*) FROM t GROUP BY x",
        "SELECT MIN(x), MAX(x), SUM(x) FROM t",
        "SELECT s, COUNT(*) FROM t WHERE x > 20 GROUP BY s",
        "SELECT s, SUM(n) FILTER (WHERE n > 3) FROM t GROUP BY s",
        "SELECT SUM(DISTINCT n) FROM t",
        "SELECT s, SUM(\"Long\") FROM t GROUP BY s",
        "SELECT SUM(\"Long\") FROM t",
        "SELECT s, STDDEV(n) IS NULL FROM t GROUP BY s",
        "SELECT s, n, COUNT(*) FROM t GROUP BY ROLLUP (s, n)",
        "SELECT \"Long\" + 1, COUNT(*) FROM t GROUP BY \"Long\" + 1",
        "SELECT CASE WHEN x > 3 THEN 'x' ELSE s END AS k, COUNT(*) FROM t GROUP BY k",
        r"SELECT regexp_replace(s, '\w', 'x') AS k, COUNT(*) FROM t GROUP BY k",
        "SELECT regexp_replace(s, 'a', 'x', 'g') AS k, COUNT(*) FROM t GROUP BY k",
        "SELECT upper(s) AS k, COUNT(*) FROM t GROUP BY k",
        "SELECT SUM(CAST(n AS DOUBLE)) FROM t",
        r#"SELECT SUM(CAST("Long" AS DOUBLE)) FROM t"#,
        "SELECT MIN(CAST(n AS DOUBLE)), COUNT(DISTINCT CAST(n AS DOUBLE)) FROM t",
        "SELECT x, s FROM t ORDER BY x DESC, s, n, \"Long\" LIMIT 5",
        "SELECT s, RANK() OVER (ORDER BY s) FROM t",
        // DataFusion has these in the file's metadata.
        "SELECT MIN(s), MAX(s) FROM t",
    ] {
        assert!(!is_asked_whole(&beside, sql).await, "{sql}");
        assert_eq!(
            answer(&beside, sql).await,
            answer(&alone, sql).await,
            "{sql}"
        );
    }
    // Part of a plan may be, under what is not.
    for sql in [
        "SELECT s, COUNT(DISTINCT n) AS u, SUM(n) FROM t WHERE s <> '' GROUP BY s",
        // Two groupings that are no COUNT(DISTINCT), though DataFusion makes one so.
        "SELECT s, COUNT(*) FROM (SELECT s, n FROM t GROUP BY s, n) GROUP BY s",
        "SELECT COUNT(n) FROM (SELECT s, n FROM t GROUP BY s, n)",
        "SELECT s, COUNT(n), COUNT(s) FROM (SELECT s, n FROM t GROUP BY s, n) GROUP BY s",
        "SELECT s, COUNT(n) FROM (SELECT s, n FROM t GROUP BY s, n HAVING COUNT(*) > 2) GROUP BY s",
        "SELECT s, COUNT(n) FROM (SELECT s, n FROM t GROUP BY s, n ORDER BY s, n LIMIT 50) GROUP BY s",
        "SELECT COUNT(*), SUM(c) FROM (SELECT s, n, COUNT(*) AS c FROM t GROUP BY s, n)",
        "SELECT c / 2 FROM (SELECT s, COUNT(*) AS c FROM t GROUP BY s)",
        "SELECT a.s, b.c FROM t a JOIN (SELECT n, COUNT(*) AS c FROM t GROUP BY n) b ON a.n = b.n",
        "SELECT s, COUNT(*) FROM t GROUP BY s UNION ALL SELECT 'all', COUNT(*) FROM t",
        "SELECT COUNT(*) FROM (SELECT s FROM t ORDER BY s LIMIT 11)",
        "SELECT COUNT(*) FROM (SELECT s, COUNT(*) FROM t GROUP BY s LIMIT 3)",
        "SELECT COUNT(*) FROM (SELECT s, MAX(n) FROM t GROUP BY s HAVING COUNT(*) > 125)",
        "SELECT COUNT(*) FROM (SELECT DISTINCT n FROM t)",
        "SELECT COUNT(*) FROM (SELECT s, n FROM t GROUP BY s, n LIMIT 5)",
        "SELECT 7 FROM (SELECT n, SUM(wide) FROM t GROUP BY n)",
        "SELECT COUNT(*) FROM t WHERE EXISTS (SELECT n FROM t GROUP BY n)",
        // One group is a row, though none of it is read.
        "SELECT COUNT(*) FROM (SELECT MAX(n) FROM t)",
        "SELECT COUNT(*) FROM (SELECT MAX(n) FROM t HAVING COUNT(*) > 5000)",
        "SELECT 7 FROM (SELECT COUNT(*) FROM t) LIMIT 3",
        "SELECT 7 FROM (SELECT SUM(n) FROM t WHERE n > 1000) LIMIT 3",
        "SELECT 7, a.m FROM (SELECT MAX(n) AS m FROM t) a CROSS JOIN (SELECT MIN(n) FROM t) b",
        "SELECT p, COUNT(*) FROM (SELECT 2 AS p FROM t) GROUP BY p",
        "(SELECT n, \"Long\", 1 AS p FROM t ORDER BY p, \"Long\" DESC NULLS LAST LIMIT 2) UNION ALL \
         (SELECT n, \"Long\", 2 AS p FROM t WHERE n > 0 ORDER BY p, \"Long\" LIMIT 2)",
        "SELECT s FROM (SELECT s, COUNT(*) AS c, SUM(n) AS a FROM t GROUP BY s ORDER BY s LIMIT 4) \
         WHERE c > 1 AND a <> 3",
    ] {
        assert_eq!(
            answer(&beside, sql).await,
            answer(&alone, sql).await,
            "{sql}"
        );
    }
}

/// The side of a join that is held in memory is the one that it would be without WCOL.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_over_a_part_is_planned_as_without_wcol() {
    let (_file, both) = both("a_join_over_a_part_is_planned_as_without_wcol").await;
    let few = "SELECT s, MAX(n) AS m FROM t GROUP BY s ORDER BY m DESC LIMIT 3";
    for sql in [
        "SELECT COUNT(*) FROM t a JOIN (SELECT MAX(n) AS m FROM t WHERE n > 3) b ON a.n = b.m",
        "SELECT COUNT(*) FROM (SELECT MAX(n) AS m FROM t WHERE n > 3) b JOIN t a ON a.n = b.m",
        &format!("SELECT COUNT(*) FROM t a JOIN ({few}) b ON a.n = b.m"),
    ] {
        let mut joins = Vec::new();
        for context in &both {
            let plan = planned(context, sql).await;
            let join = plan.lines().find(|line| line.contains("JoinExec"));
            joins.push(join.expect(&plan).trim().to_string());
        }
        assert_eq!(joins[0], joins[1], "{sql}");
        assert!(planned(&both[1], sql).await.contains("WcolExec"), "{sql}");
    }
}

/// A column of a grouping that nothing reads is not worked out, so cannot fail either.
#[tokio::test(flavor = "multi_thread")]
async fn wcol_is_asked_for_the_columns_that_are_read() {
    let (_file, [_, beside]) = both("wcol_is_asked_for_the_columns_that_are_read").await;
    let of = "(SELECT s, COUNT(DISTINCT n) AS u, COUNT(*) AS c, MAX(day) AS d FROM t GROUP BY s)";
    for sql in [
        format!("SELECT s, c FROM {of}"),
        format!("SELECT c FROM {of} ORDER BY c LIMIT 2"),
        format!("SELECT COUNT(*) FROM {of}"),
    ] {
        let asked = asked(&beside, &sql).await;
        assert!(asked.contains("GROUP BY \"s\""), "{asked}");
        assert!(!asked.contains("DISTINCT"), "{asked}");
        assert!(!asked.contains("MAX"), "{asked}");
    }
}

/// DataFusion makes `SUM(n + 1)` of the sum of `n` and its count, both of `n` as 64 bits.
#[tokio::test(flavor = "multi_thread")]
async fn wcol_is_asked_to_add_up_a_column_as_it_is() {
    let (_file, [_, beside]) = both("wcol_is_asked_to_add_up_a_column_as_it_is").await;
    let asked = asked(&beside, "SELECT SUM(n), SUM(n + 1), SUM(n + 2) FROM t").await;
    assert!(asked.contains("SUM(\"n\")"), "{asked}");
    assert!(!asked.contains("CAST"), "{asked}");
}

/// A `CASE` over another has the SQL of that in it once for each time it names it.
#[tokio::test(flavor = "multi_thread")]
async fn a_case_that_grows_too_large_is_left_to_datafusion() {
    let (_file, [alone, beside]) = both("a_case_that_grows_too_large_is_left_to_datafusion").await;
    let mut from = String::from("t");
    for _ in 0..6 {
        from = format!(
            "(SELECT CASE WHEN n > 3 THEN n WHEN n < 1 THEN n ELSE n END AS n FROM {from})"
        );
    }
    let sql = format!("SELECT n, COUNT(*) FROM {from} GROUP BY n");
    assert!(!is_asked_whole(&beside, &sql).await);
    assert_eq!(answer(&beside, &sql).await, answer(&alone, &sql).await);
}

/// Each kind of query has a smallest table of its own.
#[tokio::test(flavor = "multi_thread")]
async fn wcol_is_given_a_table_large_enough_for_the_kind() {
    let (_file, [alone, _]) = both("wcol_is_given_a_table_large_enough_for_the_kind").await;
    let beside = beside(alone, |kind| match kind {
        Kind::Whole { .. } => Some(1_001),
        Kind::FirstGroups(_) => Some(1_000),
        _ => None,
    });
    let groups = "SELECT s, COUNT(*) FROM t GROUP BY s LIMIT 3";
    let whole = "SELECT COUNT(DISTINCT s) FROM t";
    assert!(is_asked_whole(&beside, groups).await);
    assert!(!is_asked_whole(&beside, whole).await);
    let shown = answer(&beside, &format!("EXPLAIN VERBOSE {whole}")).await;
    let why = "faster at Whole { works_out: Distinct, filtered: false } over a table of 1000 rows";
    assert!(shown.join("\n").contains(why), "{shown:?}");
}

/// Each thread of WCOL's that groups hands over the first of its own, or else every group.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_groups_are_cut_by_a_count_or_by_their_keys() {
    let (_file, [alone, _]) = both("the_first_groups_are_cut_by_a_count_or_by_their_keys").await;
    let beside = beside(alone, |kind| {
        matches!(kind, Kind::FirstGroups(_)).then_some(0)
    });
    for (rest, is_cut) in [
        ("COUNT(*) FROM t GROUP BY s, n LIMIT 3", true),
        (
            "COUNT(*) AS c FROM t GROUP BY s, n ORDER BY c DESC LIMIT 3",
            true,
        ),
        (
            "COUNT(*) AS c FROM t GROUP BY s, n ORDER BY c DESC, s, n LIMIT 3",
            true,
        ),
        (
            "COUNT(DISTINCT day) AS c FROM t GROUP BY s, n ORDER BY c DESC LIMIT 3",
            true,
        ),
        (
            "MAX(at) FROM t GROUP BY s, n ORDER BY s, n LIMIT 3 OFFSET 2",
            true,
        ),
        (
            "MAX(at) AS m FROM t GROUP BY s, n HAVING COUNT(*) >= 100 ORDER BY m DESC LIMIT 3",
            true,
        ),
        (
            "MAX(at) AS m FROM t GROUP BY s, n HAVING COUNT(*) > 5 ORDER BY m DESC LIMIT 3",
            false,
        ),
        (
            "COUNT(*) FROM t GROUP BY s, n HAVING COUNT(*) > 5 LIMIT 3",
            true,
        ),
        (
            "COUNT(*) FROM t GROUP BY s, n HAVING MAX(n) > 5 LIMIT 3",
            false,
        ),
        ("COUNT(DISTINCT day) FROM t GROUP BY s, n LIMIT 3", false),
        ("COUNT(*) FROM t GROUP BY s, n LIMIT 10000", false),
        (
            "COUNT(*) AS c FROM t GROUP BY s, n ORDER BY c LIMIT 3",
            false,
        ),
        (
            "COUNT(*) AS c FROM t GROUP BY s, n ORDER BY c DESC, s DESC LIMIT 3",
            false,
        ),
        (
            "COUNT(*) AS c, MAX(at) AS m FROM t GROUP BY s, n ORDER BY c DESC, m LIMIT 3",
            false,
        ),
        (
            "MAX(at) FROM t GROUP BY s, n ORDER BY s NULLS FIRST LIMIT 3",
            false,
        ),
        (
            "MAX(at) AS m FROM t GROUP BY s, n ORDER BY m DESC LIMIT 3",
            false,
        ),
    ] {
        let sql = format!("SELECT s, n, {rest}");
        assert_eq!(is_asked_whole(&beside, &sql).await, is_cut, "{sql}");
    }
}
