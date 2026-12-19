//! DuckDB's answers, the oracle of these tests. Each test keeps its queries' answers in one
//! golden file under `tests/fixtures/golden`, which `WCOL_UPDATE_GOLDEN=1` rewrites with the
//! `duckdb` CLI, so each query's SQL stays in its test.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{Map, Value};

/// JavaScript's largest exact integer: a job's JSON prints integers past it as strings.
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

/// DuckDB's answer to each of `queries` over the Parquet file `path` as table `t`, in order:
/// a JSON answer (`{"rows":[...]}`) whose rows are arrays of their values in select order,
/// as a job prints them. `golden` names the file that keeps them. Table `t_numbered` is `t`
/// with each row's `file_row_number`.
pub fn duckdb_answers(path: &Path, golden: &str, queries: &[&str]) -> Vec<String> {
    let file = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/golden")
        .join(format!("{golden}.json"));
    if std::env::var_os("WCOL_UPDATE_GOLDEN").is_some() {
        let answers: Map<String, Value> = queries
            .iter()
            .map(|sql| (sql.to_string(), duckdb_rows(path, sql)))
            .collect();
        let text = serde_json::to_string_pretty(&Value::Object(answers)).unwrap();
        std::fs::write(&file, text + "\n").unwrap();
    }
    let text = std::fs::read_to_string(&file).unwrap_or_else(|err| {
        panic!(
            "{}: {err}; regenerate with WCOL_UPDATE_GOLDEN=1",
            file.display()
        )
    });
    let answers: Map<String, Value> = serde_json::from_str(&text).unwrap();
    queries
        .iter()
        .map(|sql| {
            let rows = answers.get(*sql).unwrap_or_else(|| {
                panic!(
                    "{}: no answer to {sql}; regenerate with WCOL_UPDATE_GOLDEN=1",
                    file.display()
                )
            });
            serde_json::json!({ "rows": rows }).to_string()
        })
        .collect()
}

/// DuckDB's rows for `sql`, each a JSON array.
fn duckdb_rows(path: &Path, sql: &str) -> Value {
    let path = path.display().to_string().replace('\'', "''");
    // An instant prints in UTC, as a job prints it.
    let script = format!(
        "SET TimeZone = 'UTC'; CREATE VIEW t AS SELECT * FROM read_parquet('{path}'); \
         CREATE VIEW t_numbered AS SELECT * FROM read_parquet('{path}', file_row_number = true); \
         SELECT json_array(*COLUMNS(*)) FROM ({sql})"
    );
    let out = Command::new("duckdb")
        .args(["-noheader", "-list", "-c", &script])
        .output()
        .expect("the duckdb CLI");
    assert!(
        out.status.success(),
        "duckdb: {sql}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let rows = std::str::from_utf8(&out.stdout)
        .unwrap()
        .lines()
        .map(|line| as_printed(serde_json::from_str(line).unwrap()))
        .collect();
    Value::Array(rows)
}

/// `value` as a job's JSON prints it: integers past JavaScript's exact range as strings, and
/// booleans as 0 and 1.
fn as_printed(value: Value) -> Value {
    match value {
        Value::Bool(value) => Value::from(u8::from(value)),
        Value::Number(n)
            if n.as_i64()
                .is_some_and(|v| !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&v)) =>
        {
            Value::String(n.to_string())
        }
        Value::Array(values) => Value::Array(values.into_iter().map(as_printed).collect()),
        other => other,
    }
}
