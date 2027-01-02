//! Iceberg tables: read without the files, partitions and rows they rule out.

use super::*;
use wcol_plan::plan::iceberg_table::{read_table, IcebergTable, MetadataFile, TableRead};

/// The answer to `sql` over an Iceberg table `t` of the text `table`, as [`read_table`] gives it, whose
/// data files are `data`, on at most `nodes` scans.
fn iceberg_answer(table: &str, data: &[Vec<u8>], sql: &str, nodes: u32) -> serde_json::Value {
    let footers = data.iter().map(|file| footer(file)).collect();
    iceberg_answer_by(footers, table, data, sql, nodes)
}

/// [`iceberg_answer`] by these footers of its data files.
fn iceberg_answer_by(
    footers: Vec<Arc<Plan>>,
    table: &str,
    data: &[Vec<u8>],
    sql: &str,
    nodes: u32,
) -> serde_json::Value {
    let body = serde_json::json!({
        "host": "native",
        "sources": {"t": {"iceberg": {"catalog": "c", "namespace": "db", "table": "events"}}},
        "sql": sql,
        "output": {"format": "json"},
    });
    let body = body.to_string();
    let request = PlanRequest {
        max_nodes: nodes,
        batch_rows: 1024,
        job: wcol_plan::plan::job::parse_job(&body).unwrap(),
        files: footers.into_iter().map(TableFile::Parquet).collect(),
        iceberg: vec![Arc::new(IcebergTable::parse(table.as_bytes()).unwrap())],
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let sources: Vec<Source<'_>> = data.iter().map(|file| Source::Memory(file)).collect();
    let job = plan_next(&request, &[]).unwrap_or_else(|err| panic!("{sql}: {err}"));
    let ran = run_job(&Runner::new(&sources, Order::Tiers.into()), &request, &job);
    let json = ran.unwrap_or_else(|err| panic!("{sql}: {err}")).json;
    serde_json::from_str::<serde_json::Value>(&json).unwrap()["rows"].clone()
}

/// The table whose metadata file is `metadata`, and its data files, of those PyIceberg wrote
/// (`tests/fixtures/iceberg/make.py`), as a job of `sql` reads them, and the ids it deletes in
/// `deletes/`.
fn iceberg_fixture(metadata: &str, sql: Option<&str>) -> (String, Vec<Vec<u8>>, Vec<i64>) {
    let fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg");
    let read = |name: &str| std::fs::read(fixtures.join(name)).unwrap();
    let expected: serde_json::Value = serde_json::from_slice(&read("expected.json")).unwrap();
    let at = |path: &str| read(expected["names"][path].as_str().unwrap());
    let part = |file: &MetadataFile| match file.range {
        None => at(&file.path),
        Some((offset, length)) => at(&file.path)[offset as usize..][..length as usize].to_vec(),
    };

    let mut metadata = vec![read(metadata)];
    let (table, files) = loop {
        let so_far: Vec<&[u8]> = metadata.iter().map(Vec::as_slice).collect();
        match read_table("t", sql.map(Into::into), &so_far).unwrap() {
            TableRead::Next(files) => metadata.extend(files.iter().map(part)),
            TableRead::Whole { table, files } => break (table, files),
        }
    };
    let deleted = expected["deleted_ids"].as_array().unwrap().iter();
    (
        table,
        files.iter().map(|path| at(path)).collect(),
        deleted.map(|id| id.as_i64().unwrap()).collect(),
    )
}

/// Ids 100 to 399 but 150, a column renamed and one added after the file of 200 to 299.
#[test]
fn an_iceberg_table_of_renamed_and_added_columns_answers() {
    let (schema, data, _) = iceberg_fixture("metadata.json", None);
    let ids = || (100..400).filter(|id| *id != 150);
    for nodes in [1, 2, 3] {
        let rows = |sql: &str| iceberg_answer(&schema, &data, sql, nodes);
        assert_eq!(
            rows("SELECT COUNT(*), SUM(id), COUNT(country) FROM t"),
            serde_json::json!([[299, ids().sum::<i64>(), 100]])
        );
        let named = |name: i64| ids().filter(|id| id % 5 == name).count();
        let names: Vec<_> = (0..5)
            .map(|name| serde_json::json!([format!("user{name}"), named(name)]))
            .collect();
        assert_eq!(
            rows("SELECT user_name, COUNT(*) FROM t GROUP BY user_name ORDER BY user_name"),
            serde_json::Value::from(names)
        );
        assert_eq!(
            rows("SELECT * FROM t WHERE id IN (149, 150, 299, 300) ORDER BY id"),
            serde_json::json!([
                [149, "user4", null],
                [299, "user4", null],
                [300, "user0", "GB"]
            ])
        );
    }
}

/// The same table with rows deleted by a deletion vector and by a file of positions, and by one
/// from before the rows were added, which deletes none.
#[test]
fn an_iceberg_table_answers_without_its_deleted_rows() {
    let (table, data, deleted) = iceberg_fixture("deletes/metadata.json", None);
    assert_eq!(deleted.len(), 18);
    let ids: Vec<i64> = (100..400)
        .filter(|id| *id != 150 && !deleted.contains(id))
        .collect();
    for nodes in [1, 3] {
        let rows = |sql: &str| iceberg_answer(&table, &data, sql, nodes);
        let bounds = [ids.len() as i64, ids[0], ids[ids.len() - 1]];
        assert_eq!(
            rows("SELECT COUNT(*), MIN(id), MAX(id) FROM t"),
            serde_json::json!([bounds])
        );
        let all: Vec<_> = ids.iter().map(|id| [id]).collect();
        assert_eq!(rows("SELECT id FROM t ORDER BY id"), serde_json::json!(all));
        let some = "SELECT COUNT(*) FROM (SELECT id FROM t LIMIT 250)";
        assert_eq!(rows(some), serde_json::json!([[250]]));
    }
}

/// A query reads the data files whose ranges its filter may pass, and answers as over them all.
#[test]
fn an_iceberg_table_is_read_without_the_files_a_filter_rules_out() {
    let (whole, all, _) = iceberg_fixture("deletes/metadata.json", None);
    let cases = [
        ("SELECT COUNT(*), SUM(id) FROM t WHERE id >= 300", 1),
        ("SELECT COUNT(*) FROM t WHERE id = 250 OR id < 110", 2),
        (
            "SELECT id FROM t WHERE id IN (101, 104, 399) ORDER BY id",
            2,
        ),
        (
            "SELECT id FROM t WHERE id > 290 ORDER BY id DESC LIMIT 3",
            2,
        ),
        (
            "SELECT COUNT(*), MAX(id) FROM (SELECT id FROM t WHERE id < 200)",
            1,
        ),
        (
            "SELECT COUNT(*), MAX(id), MIN(user_name) FROM t WHERE id > 1000",
            0,
        ),
        ("SELECT id FROM t WHERE id > 1000", 0),
        (
            "SELECT COUNT(*) FROM t WHERE id > 1000 OR country = 'GB'",
            3,
        ),
        ("SELECT COUNT(*) FROM t WHERE NOT id < 300", 1),
        ("SELECT COUNT(*) FROM t WHERE country IS NULL", 3),
        ("SELECT COUNT(*) FROM t WHERE user_name > 'user4'", 0),
        ("SELECT COUNT(*) FROM t WHERE user_name LIKE 'v%'", 0),
        ("SELECT COUNT(*) FROM t WHERE NOT user_name <= 'user4'", 0),
        (
            "SELECT COUNT(*) FROM t WHERE CASE WHEN user_name > 'user4' THEN 1 ELSE 0 END = 0",
            3,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE user_name < 'user' OR id >= 300",
            1,
        ),
        ("SELECT COUNT(*) FROM t WHERE user_name LIKE 'user3%'", 3),
        // A test of a computed column says nothing, and those beside it still do.
        (
            "SELECT COUNT(*) FROM t WHERE LENGTH(user_name) = 5 AND id + 1 > 5 AND id >= 300",
            1,
        ),
        // Each reads the table more than once: a file is read if any of them may need it.
        (
            "SELECT COUNT(*) FROM t WHERE id < 200 AND id > (SELECT MIN(id) FROM t WHERE id < 120)",
            1,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 300 AND user_name IN \
         (SELECT user_name FROM t WHERE id = 101)",
            2,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 300 AND user_name NOT IN \
         (SELECT user_name FROM t WHERE id = 101)",
            2,
        ),
        (
            "WITH n AS (SELECT user_name, COUNT(*) AS c FROM t WHERE id < 200 GROUP BY user_name) \
         SELECT COUNT(*), SUM(c) FROM t JOIN n ON t.user_name = n.user_name WHERE id >= 300",
            2,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 300 UNION ALL \
         SELECT COUNT(*) FROM t WHERE id >= 350",
            1,
        ),
        (
            "WITH n AS (SELECT user_name, COUNT(*) AS c FROM t GROUP BY user_name) \
         SELECT COUNT(*), SUM(c) FROM t JOIN n ON t.user_name = n.user_name WHERE id >= 300",
            3,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 300 AND id > (SELECT AVG(id) FROM t)",
            3,
        ),
        (
            "SELECT COUNT(*) FROM t AS a JOIN t AS b ON a.id = b.id WHERE a.id >= 300",
            3,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 300 UNION ALL SELECT COUNT(*) FROM t",
            3,
        ),
    ];
    for (sql, files) in cases {
        let (table, data, _) = iceberg_fixture("deletes/metadata.json", Some(sql));
        assert_eq!(data.len(), files, "{sql}");
        for nodes in [1, 3] {
            let answer = iceberg_answer(&table, &data, sql, nodes);
            assert_eq!(answer, iceberg_answer(&whole, &all, sql, nodes), "{sql}");
        }
    }
}

/// The files that a query may need of a table are those that any of its reads may, by its own
/// conditions: a JOIN's sides are read by theirs, and one it pads by its ON alone.
#[test]
fn each_read_of_an_iceberg_table_in_a_join_says_which_files_it_needs() {
    let u = "JOIN u ON t.id = u.id";
    let cases = [
    (format!("SELECT COUNT(*) FROM t {u} WHERE t.id >= 300"), 1),
    // Which table has the column is not known here.
    (format!("SELECT COUNT(*) FROM t {u} WHERE id >= 300"), 3),
    (format!("SELECT COUNT(*) FROM t {u} WHERE u.id >= 300"), 3),
    (format!("SELECT COUNT(*) FROM t {u} AND t.id < 200"), 1),
    (format!("SELECT COUNT(*) FROM t LEFT {u} AND t.id < 200"), 3),
    (format!("SELECT COUNT(*) FROM t LEFT {u} WHERE t.id < 200"), 1),
    ("SELECT COUNT(*) FROM u LEFT JOIN t ON t.id = u.id AND t.id < 200".into(), 1),
    ("SELECT COUNT(*) FROM u LEFT JOIN t ON t.id = u.id WHERE t.id IS NULL OR t.id < 200".into(), 3),
    ("SELECT COUNT(*) FROM u LEFT JOIN t ON t.id = u.id WHERE t.id < 200".into(), 3),
    (format!("SELECT COUNT(*) FROM t FULL {u} WHERE t.id < 200"), 3),
    ("SELECT COUNT(*) FROM t AS a JOIN t AS b ON a.id = b.id WHERE a.id >= 300 AND b.id < 200".into(), 2),
    ("SELECT COUNT(*) FROM u WHERE EXISTS (SELECT 1 FROM t WHERE t.id = u.id AND t.id >= 300)".into(), 1),
    ("SELECT COUNT(*) FROM u WHERE NOT EXISTS (SELECT 1 FROM t WHERE t.id = u.id AND t.id >= 300)".into(), 1),
    ("SELECT COUNT(*) FROM u WHERE x IN (SELECT id FROM t WHERE id >= 300)".into(), 1),
    ("SELECT COUNT(*) FROM u JOIN (SELECT id FROM t WHERE id >= 300) AS n ON n.id = u.id".into(), 1),
    // Not planned: every file, and planning the job says why.
    ("SELECT nonsense(".into(), 3),
];
    for (sql, files) in cases {
        let (_, data, _) = iceberg_fixture("metadata.json", Some(&sql));
        assert_eq!(data.len(), files, "{sql}");
    }
}

/// Of a table partitioned by day and country, a manifest a day, whose files have no bounds.
#[test]
fn an_iceberg_table_is_read_without_the_partitions_a_filter_rules_out() {
    let (whole, all, _) = iceberg_fixture("partitioned/metadata.json", None);
    let read = IcebergTable::parse(whole.as_bytes()).unwrap();
    assert_eq!(read.partitioned.len(), all.len());
    assert_eq!(all.len(), 6);
    let cases = [
        ("country = 'DE'", 3),
        ("country > 'GB'", 0),
        ("country LIKE 'G%'", 3),
        ("at >= TIMESTAMP '2026-03-02 00:00:00'", 4),
        ("at < TIMESTAMP '2026-03-02 00:00:00' AND country <> 'x'", 2),
        ("at < TIMESTAMP '2026-03-02 00:00:01' AND country = 'GB'", 2),
        ("at > TIMESTAMP '2026-04-01 00:00:00'", 0),
        ("id < 100", 6),
        (
            "(at < TIMESTAMP '2026-03-02 00:00:00' AND country = 'GB') OR country = 'FR'",
            1,
        ),
    ];
    for (filter, files) in cases {
        let sql = format!("SELECT COUNT(*), SUM(id), MIN(country) FROM t WHERE {filter}");
        let (table, data, _) = iceberg_fixture("partitioned/metadata.json", Some(&sql));
        assert_eq!(data.len(), files, "{sql}");
        for nodes in [1, 3] {
            let answer = iceberg_answer(&table, &data, &sql, nodes);
            assert_eq!(answer, iceberg_answer(&whole, &all, &sql, nodes), "{sql}");
        }
    }
}

/// Files that leave out a column that the table is partitioned by, as some writers do.
#[test]
fn an_iceberg_partitions_value_is_read_where_its_files_lack_the_column() {
    let (table, data, _) = iceberg_fixture("partitioned/metadata.json", None);
    let lacking = || {
        let footers = data.iter().map(|file| {
            let mut plan = Plan::clone(&footer(file));
            // Of a column that the table does not have.
            plan.field_ids[2] = Some(9);
            Arc::new(plan)
        });
        footers.collect::<Vec<_>>()
    };
    for sql in [
        "SELECT COUNT(*), MIN(country), MAX(country) FROM t",
        "SELECT country, COUNT(*), SUM(id) FROM t GROUP BY country ORDER BY country",
        "SELECT id, country FROM t WHERE country = 'DE' ORDER BY id DESC LIMIT 5",
    ] {
        for nodes in [1, 3] {
            let answer = iceberg_answer_by(lacking(), &table, &data, sql, nodes);
            assert_eq!(answer, iceberg_answer(&table, &data, sql, nodes), "{sql}");
        }
    }
}

/// A table without data files has its columns and no rows, and the tables its steps write are
/// the host's first sources.
#[test]
fn an_iceberg_table_without_files_answers() {
    let schema = r#"{"schema": {"fields": [
    {"id": 1, "name": "id", "type": "long", "required": true},
    {"id": 2, "name": "name", "type": "string", "required": false}
]}, "files": 0}"#;
    let rows = |sql: &str| iceberg_answer(schema, &[], sql, 3);
    let none = serde_json::json!([]);
    assert_eq!(
        rows("SELECT COUNT(*), SUM(id), MAX(name) FROM t"),
        serde_json::json!([[0, null, null]])
    );
    assert_eq!(rows("SELECT * FROM t ORDER BY id LIMIT 5"), none);
    assert_eq!(rows("SELECT name, COUNT(*) FROM t GROUP BY name"), none);
    assert_eq!(
        rows(
            "SELECT COUNT(*), MAX(c) FROM \
         (SELECT name, COUNT(*) AS c FROM t GROUP BY name) WHERE c > 1"
        ),
        serde_json::json!([[0, null]])
    );
    assert_eq!(
        rows(
            "WITH n AS (SELECT name, COUNT(*) AS c FROM t GROUP BY name) \
         SELECT t.id, n.c FROM t JOIN n ON t.name = n.name"
        ),
        none
    );
}
