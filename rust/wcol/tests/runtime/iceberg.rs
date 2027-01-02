//! Iceberg tables among a job's other tables, run natively.
#![cfg(feature = "iceberg")]

#[path = "../common/jobs.rs"]
mod jobs;

use std::sync::Arc;

use compact_parquet_thrift::encode::{
    scratch_len, write_file, ChunkPlace, Codec, Column, ColumnValues,
};
use jobs::{footer, hits_subset_path};
use serde_json::{json, Value};
use wcol::native_job::{run_job, Runner};
use wcol_host::run_native::{Order, Source};
use wcol_plan::plan::iceberg_table::IcebergTable;
use wcol_plan::plan::job::parse_job;
use wcol_plan::plan::job_plan::{plan_next, PlanRequest};
use wcol_plan::plan::TableFile;

/// A table of a job.
enum JobTable {
    /// Of one Parquet file.
    File(Vec<u8>),
    /// An Iceberg one of a column `id`, without data files.
    NoFiles,
}

const NO_FILES: &str = r#"{"schema": {"fields": [
    {"id": 1, "name": "id", "type": "long", "required": true}
]}, "files": 0}"#;

/// The answer to `sql` over `tables`, each by its name, in the order of their names, on at most
/// `nodes` scans.
fn answer(tables: &[(&str, &JobTable)], sql: &str, nodes: u32) -> Value {
    assert!(tables.is_sorted_by_key(|(name, _)| name));
    let source = |&(name, table): &(&str, &JobTable)| {
        let source = match table {
            JobTable::File(_) => json!({"key": format!("http://x/{name}.parquet")}),
            JobTable::NoFiles => {
                json!({"iceberg": {"catalog": "c", "namespace": "db", "table": name}})
            }
        };
        (name.to_string(), source)
    };
    let sources: serde_json::Map<_, _> = tables.iter().map(source).collect();
    let body = json!({
        "host": "native", "sources": sources, "sql": sql, "output": {"format": "json"},
    });
    let files: Vec<&[u8]> = (tables.iter())
        .filter_map(|(_, table)| match table {
            JobTable::File(file) => Some(file.as_slice()),
            JobTable::NoFiles => None,
        })
        .collect();
    let no_files = || Arc::new(IcebergTable::parse(NO_FILES.as_bytes()).unwrap());
    let request = PlanRequest {
        max_nodes: nodes,
        batch_rows: 1024,
        job: parse_job(&body.to_string()).unwrap(),
        files: (files.iter())
            .map(|file| TableFile::Parquet(footer(file)))
            .collect(),
        iceberg: (files.len()..tables.len()).map(|_| no_files()).collect(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let job = plan_next(&request, &[]).unwrap_or_else(|err| panic!("{sql}: {err}"));
    let sources: Vec<_> = files.into_iter().map(Source::Memory).collect();
    let ran = run_job(&Runner::new(&sources, Order::Tiers.into()), &request, &job);
    let json = ran.unwrap_or_else(|err| panic!("{sql}: {err}")).json;
    serde_json::from_str::<Value>(&json).unwrap()["rows"].clone()
}

/// A file of 1000 rows whose `id` counts from `first`: every such file has the same layout.
fn ids_from(first: i64) -> JobTable {
    let ids: Vec<i64> = (first..first + 1000).collect();
    let column = Column {
        name: "id",
        rows: ids.len(),
        codec: Codec::Uncompressed,
        present: None,
        values: ColumnValues::I64(&ids),
    };
    let mut scratch = vec![0; scratch_len(ids.len(), ids.len() * 8).unwrap()];
    let mut file = vec![0; 1 << 16];
    let len = write_file(
        &mut file,
        ids.len() as i64,
        &[column],
        &mut [ChunkPlace::default()],
        &mut scratch,
    )
    .unwrap();
    file.truncate(len);
    JobTable::File(file)
}

/// A host lists no file of a table that has none. A join that took one for listed read `c` and
/// `d` for `b` and `c`, and answered without an error, as their files share a layout.
#[test]
fn joins_read_the_tables_after_one_without_files() {
    let (b, c, d) = (ids_from(0), ids_from(500), ids_from(1400));
    let tables = [("a", &JobTable::NoFiles), ("b", &b), ("c", &c), ("d", &d)];
    let cases = [
        (
            "SELECT COUNT(*), MIN(b.id), MAX(b.id) FROM b JOIN c ON b.id = c.id",
            json!([[500, 500, 999]]),
        ),
        (
            "SELECT COUNT(*), MIN(b.id), MAX(b.id) FROM b, c WHERE b.id = c.id",
            json!([[500, 500, 999]]),
        ),
        (
            "SELECT COUNT(*), COUNT(a.id), MIN(d.id) FROM d LEFT JOIN a ON d.id = a.id",
            json!([[1000, 0, 1400]]),
        ),
        // `g` is a table that a step writes, after the job's own.
        (
            "WITH g AS (SELECT id % 10 AS k, COUNT(*) AS n FROM c GROUP BY id % 10) \
             SELECT COUNT(*), MIN(b.id), SUM(g.n) FROM b JOIN g ON b.id = g.k",
            json!([[10, 0, 1000]]),
        ),
    ];
    for nodes in [1, 4] {
        for (sql, rows) in &cases {
            assert_eq!(answer(&tables, sql, nodes), *rows, "{sql} on {nodes}");
        }
    }
}

/// So does a late read, whose row ids name the sources its first graph read.
#[test]
fn late_reads_read_the_table_after_one_without_files() {
    let hits = JobTable::File(std::fs::read(hits_subset_path()).unwrap());
    for sql in [
        "SELECT * FROM t LIMIT 3",
        "SELECT * FROM t WHERE Title <> '' ORDER BY EventTime, WatchID LIMIT 5",
    ] {
        let alone = answer(&[("t", &hits)], sql, 4);
        let after = answer(&[("a", &JobTable::NoFiles), ("t", &hits)], sql, 4);
        assert_eq!(after, alone, "{sql}");
    }
}
