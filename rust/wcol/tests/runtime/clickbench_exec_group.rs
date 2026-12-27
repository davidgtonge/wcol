//! ClickBench Q8 / Q3 / Q1, and a forwarding combine, as jobs on the committed 500k hits
//! sample, checked against DuckDB's answers on the same file.

#[path = "../common/jobs.rs"]
mod jobs;

use jobs::{hits_subset_path, query};
use serde_json::{json, Value};
use wcol_parquet::open_plan;
use wcol_plan::plan::job_plan::plan_with;
use wcol_plan::plan::result::i64_column_values;
use wcol_plan::plan::{ExecutionPlan, PhysicalPlannerConfig};

const Q8: &str = "SELECT AdvEngineID, COUNT(*) FROM t WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC";
const Q3: &str = "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM t";
const Q1: &str = "SELECT COUNT(*) FROM hits";

/// The rows of `sql` over the sample, on one node.
fn rows(sql: &str) -> Vec<Value> {
    let file = std::fs::read(hits_subset_path()).unwrap();
    let answer: Value = serde_json::from_str(&query(&file, sql, 1)).unwrap();
    answer["rows"].as_array().unwrap().clone()
}

#[test]
fn clickbench_q8_matches_oracle() {
    assert_eq!(
        rows(Q8),
        [
            json!([2, 9409]),
            json!([13, 4256]),
            json!([52, 32]),
            json!([50, 4])
        ]
    );
}

#[test]
fn clickbench_q3_matches_oracle() {
    let [row] = &rows(Q3)[..] else {
        panic!("one row");
    };
    assert_eq!(
        (row[0].as_i64(), row[1].as_i64()),
        (Some(76_010), Some(500_000))
    );
    let mean = row[2].as_f64().unwrap();
    assert!((mean - 1601.941292).abs() < 1e-6, "{mean}");
}

/// Every WatchID is new, so the scan's combine soon forwards its rows (`CombineMode::Adaptive`):
/// their frames read each aggregate's input from the lent batch, with the columns computed
/// for it, `length(URL)` here.
#[test]
fn forwarded_rows_read_the_columns_computed_for_their_batch() {
    let sql = "SELECT WatchID, SUM(length(URL)) AS l FROM t GROUP BY WatchID ORDER BY l DESC, WatchID LIMIT 3";
    assert_eq!(
        rows(sql),
        [
            json!(["5362580332072142112", 794]),
            json!(["6147630844380687795", 794]),
            json!(["8388183928702600482", 794])
        ]
    );
}

#[test]
fn clickbench_q1_metadata_count() {
    let (_file, plan) = open_plan(&hits_subset_path()).unwrap();
    let config = PhysicalPlannerConfig::default();
    let (exec, _, _) = plan_with(Q1, ("hits", &plan), 32_768, &config).unwrap();
    let ExecutionPlan::Footer(rows) = exec else {
        panic!("COUNT(*) is answered from the footer");
    };
    assert_eq!(i64_column_values(&rows, 0).unwrap(), [500_000]);
}
