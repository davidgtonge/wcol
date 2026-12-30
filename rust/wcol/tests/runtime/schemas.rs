//! Tables in schemas, which a query names `staging.people`: it answers as one that names them
//! alone does.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use serde::Deserialize;
use wcol::query::{Limits, Query, Table, Tables};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_host::run_native::{Executor, Order, Threads};

const PEOPLE: &str = "tests/fixtures/features/people.parquet";
const CITIES: &str = "tests/fixtures/features/cities.parquet";
const ORDERS: &str = "tests/fixtures/features/orders.parquet";

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The answer to `sql` over `tables`, each by its name and files. Its tasks run in one order, so
/// that rows in any order, and those that tie, are the same each time.
fn answer(tables: &[(&str, &[&str])], sql: &str) -> WcolResult<String> {
    let files = |files: &[&str]| files.iter().map(|file| root().join(file)).collect();
    let tables = tables.iter().map(|(name, of)| Table::new(*name, files(of)));
    let tables = Arc::new(Tables::open(tables.collect())?);
    let query = Query::new(tables, sql, Limits::new(2, 1 << 30));
    let ran = query.json(0, Executor::Single(Order::Tiers))?;
    Ok(ran.json)
}

/// `sql` over two tables called `t`, one of people in `staging` and one of cities in `marts`.
fn in_schemas(sql: &str) -> WcolResult<String> {
    let tables: [(&str, &[&str]); 2] = [
        (r#""staging"."t""#, &[PEOPLE]),
        (r#""marts"."t""#, &[CITIES]),
    ];
    answer(&tables, sql)
}

/// `sql` over the same two called `people` and `cities`.
fn alone(sql: &str) -> WcolResult<String> {
    answer(&[("people", &[PEOPLE]), ("cities", &[CITIES])], sql)
}

fn why(answer: WcolResult<String>, sql: &str) -> (ErrorClass, String) {
    let why: WcolError = answer.expect_err(sql);
    (why.class(), why.to_string())
}

#[derive(Deserialize)]
struct Case {
    id: String,
    sql: String,
    #[serde(default)]
    tables: BTreeMap<String, Vec<String>>,
}

/// `sql` with each of `tables` that a FROM or JOIN names named as in the schema `main`.
fn within_main(sql: &str, tables: &BTreeMap<String, Vec<String>>) -> String {
    let is_of_word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let (mut written, mut rest, mut before) = (String::new(), sql, String::new());
    while let Some(first) = rest.chars().next() {
        let end = match is_of_word(first) {
            true => rest.find(|c| !is_of_word(c)).unwrap_or(rest.len()),
            false => first.len_utf8(),
        };
        let (token, after) = rest.split_at(end);
        let reads = ["from", "join"]
            .iter()
            .any(|word| before.eq_ignore_ascii_case(word));
        if reads && tables.contains_key(token) {
            written.push_str("main.");
        }
        written.push_str(token);
        if !token.trim().is_empty() {
            before = token.into();
        }
        rest = after;
    }
    written
}

/// Every query of the feature matrix that reads several small tables, with them in a schema.
#[test]
fn a_query_answers_as_it_does_of_tables_named_alone() {
    let cases = std::fs::read_to_string(root().join("tests/fixtures/features/cases.jsonl"));
    let cases = cases.unwrap();
    let mut ran = 0;
    for line in cases.lines() {
        let case: Case = serde_json::from_str(line).unwrap();
        let mut files = case.tables.values().flatten();
        if case.tables.is_empty() || files.any(|file| file.starts_with("data/")) {
            continue;
        }
        let sql = within_main(&case.sql, &case.tables);
        // Named with its schema, a table is no longer the WITH query of its name.
        let hidden = |name: &String| case.sql.contains(&format!("{name} AS ("));
        if sql == case.sql || case.tables.keys().any(hidden) {
            continue;
        }
        let files: Vec<Vec<&str>> = (case.tables.values())
            .map(|files| files.iter().map(String::as_str).collect())
            .collect();
        let named: Vec<_> = (case.tables.keys())
            .map(|name| format!("\"main\".\"{name}\""))
            .collect();
        // Those a comma lists are named alone still.
        let both: Vec<(&str, &[&str])> = (case.tables.keys().map(String::as_str))
            .chain(named.iter().map(String::as_str))
            .zip(files.iter().chain(&files).map(Vec::as_slice))
            .collect();
        let expected = answer(&both, &case.sql).map_err(|why| why.class());
        let found = answer(&both, &sql).map_err(|why| why.class());
        assert_eq!(found, expected, "{}: {sql}", case.id);
        ran += 1;
    }
    assert!(ran > 100, "{ran}");
}

#[test]
fn a_table_of_a_schema_is_one_however_it_is_written() {
    let expected = alone("SELECT COUNT(*) AS c, MAX(id) AS m FROM people").unwrap();
    for name in [
        "staging.t",
        "Staging.T",
        r#""staging"."t""#,
        "staging . t",
        "staging /* its */ .\n  -- schema\n  t",
    ] {
        let sql = format!("SELECT COUNT(*) AS c, MAX(id) AS m FROM {name}");
        assert_eq!(in_schemas(&sql).unwrap(), expected, "{sql}");
    }
    // With itself, written two ways.
    let joined =
        "SELECT COUNT(*) AS c, SUM(b.score) AS s FROM people a JOIN people b ON a.id = b.id + 1";
    let expected = alone(joined).unwrap();
    for other in ["Staging.T", r#""staging" . "t""#] {
        let sql = joined.replacen("people a", "staging.t a", 1);
        let sql = sql.replacen("people b", &format!("{other} b"), 1);
        assert_eq!(in_schemas(&sql).unwrap(), expected, "{sql}");
    }
    let counted = "SELECT (SELECT COUNT(*) FROM people WHERE score > 1) AS a, (SELECT SUM(id) FROM people) AS b";
    let sql = counted.replacen("people", "staging.t", 1);
    let sql = sql.replacen("people", r#""STAGING"."t""#, 1);
    assert_eq!(in_schemas(&sql).unwrap(), alone(counted).unwrap());
}

#[test]
fn a_column_is_named_with_its_tables_schema_in_every_clause() {
    for sql in [
        "SELECT people.name FROM people WHERE people.id < 5 ORDER BY people.id DESC",
        "SELECT people.city, COUNT(*) AS c FROM people GROUP BY people.city HAVING MAX(people.id) > 3 ORDER BY people.city",
        "SELECT people.name, cities.country FROM people JOIN cities ON people.city = cities.city WHERE people.score > 1 ORDER BY people.id",
        "SELECT cities.country, SUM(people.score) AS s FROM people LEFT JOIN cities ON people.city = cities.city GROUP BY cities.country ORDER BY cities.country",
        "SELECT people.name, ROW_NUMBER() OVER (PARTITION BY people.city ORDER BY people.id) AS r FROM people ORDER BY people.id",
        // A subquery that names its reader's table.
        "SELECT cities.country FROM cities WHERE EXISTS (SELECT 1 FROM people WHERE people.city = cities.city AND people.id > 3) ORDER BY 1",
        "SELECT people.id FROM people WHERE people.city IN (SELECT cities.city FROM cities) ORDER BY people.id",
        "SELECT cities.city, (SELECT MAX(people.score) FROM people WHERE people.city = cities.city) AS m FROM cities ORDER BY cities.city",
        "SELECT people.* FROM people WHERE people.id = 3",
        "SELECT people.*, cities.country FROM people JOIN cities ON people.city = cities.city ORDER BY people.id",
        "SELECT people.* EXCLUDE (day) FROM people ORDER BY people.id LIMIT 3",
        "SELECT cities.country FROM cities UNION ALL SELECT people.name FROM people ORDER BY 1",
    ] {
        let expected = alone(sql).unwrap();
        let named = sql.replace("people", "staging.t").replace("cities", "marts.t");
        // Their aliases tell the two apart too.
        let aliased = sql
            .replace("FROM people", "FROM staging.t AS people")
            .replace("JOIN people", "JOIN staging.t AS people")
            .replace("FROM cities", "FROM marts.t AS cities")
            .replace("JOIN cities", "JOIN marts.t AS cities");
        for sql in [named, aliased] {
            assert_eq!(in_schemas(&sql).expect(&sql), expected, "{sql}");
        }
    }
    // By its own name alone, where that is of one table.
    let sql = "SELECT t.country, t.city FROM marts.t WHERE t.country > 'G' ORDER BY t.city";
    let expected = alone(&sql.replace("marts.t", "cities").replace("t.c", "cities.c")).unwrap();
    assert_eq!(in_schemas(sql).unwrap(), expected);
}

#[test]
fn a_name_with_a_schema_finds_nothing_else_of_that_name() {
    // A table and a WITH query of one quoted name with a point in it.
    let tables: [(&str, &[&str]); 2] = [(r#""staging"."t""#, &[PEOPLE]), ("staging.t", &[CITIES])];
    let count = |sql| answer(&tables, sql).unwrap();
    let (people, cities) = (
        alone("SELECT COUNT(*) AS c FROM people").unwrap(),
        alone("SELECT COUNT(*) AS c FROM cities").unwrap(),
    );
    assert_ne!(people, cities);
    assert_eq!(count("SELECT COUNT(*) AS c FROM staging.t"), people);
    assert_eq!(count(r#"SELECT COUNT(*) AS c FROM "staging.t""#), cities);
    let with = |name, read| {
        let sql =
            format!("WITH {name} AS (SELECT * FROM marts.t) SELECT COUNT(*) AS c FROM {read}");
        in_schemas(&sql).unwrap()
    };
    assert_eq!(with(r#""staging.t""#, "staging.t"), people);
    assert_eq!(with(r#""staging.t""#, r#""staging.t""#), cities);
    assert_eq!(with("t", "staging.t"), people);
    assert_eq!(with("t", "t"), cities);

    // A schema called as an alias is, or a column.
    let tables: [(&str, &[&str]); 2] = [
        (r#""city"."people""#, &[PEOPLE]),
        (r#""city"."cities""#, &[CITIES]),
    ];
    let sql = "SELECT city.people.city, people.name, city.country FROM city.people \
               JOIN city.cities AS city ON city.people.city = city.city ORDER BY people.id";
    let expected =
        "SELECT p.city, p.name, c.country FROM people p JOIN cities c ON p.city = c.city \
                    ORDER BY p.id";
    assert_eq!(answer(&tables, sql).unwrap(), alone(expected).unwrap());
}

#[test]
fn a_name_that_is_of_no_one_table_is_refused_by_it() {
    for (sql, words) in [
        (
            "SELECT t.city FROM staging.t JOIN marts.t ON staging.t.city = marts.t.city",
            r#"column "t.city" is ambiguous: it could be of "staging"."t" or "marts"."t""#,
        ),
        (
            "SELECT t.* FROM staging.t JOIN marts.t ON staging.t.city = marts.t.city",
            "a * of two tables of one name",
        ),
        (
            "SELECT marts.t.city FROM staging.t",
            r#"the query reads no table named "marts"."t""#,
        ),
        (
            "SELECT marts.t.* FROM staging.t",
            r#"the query reads no table named "marts"."t""#,
        ),
        // One that has an alias has no other name.
        (
            "SELECT staging.t.city FROM staging.t AS p",
            r#"the query reads no table named "staging"."t""#,
        ),
        (
            "SELECT city FROM staging.other",
            r#"FROM "staging"."other" is not a table in sources"#,
        ),
        ("SELECT city FROM t", "FROM t is not a table in sources"),
        (
            "SELECT COUNT(*) FROM db.staging.t",
            r#"FROM "db"."staging"."t" is not a table in sources"#,
        ),
        (
            "SELECT a.id FROM staging.t a JOIN staging.t ON staging.t.id = t.id JOIN staging.t ON a.id = 1",
            "two tables of one name",
        ),
    ] {
        let (class, said) = why(in_schemas(sql), sql);
        assert_eq!(class, ErrorClass::BadInput, "{sql}: {said}");
        assert!(said.contains(words), "{sql}: {said}");
    }
}

/// A host without schemas says what it always did.
#[test]
fn where_no_table_is_in_a_schema_none_is_named_with_one() {
    let at = "a table's name with its database's is not supported at";
    for (sql, place) in [
        ("SELECT id FROM main.people", 15),
        ("SELECT main.people.id FROM people", 7),
        (r#"SELECT id FROM "main"."people""#, 15),
        ("SELECT people.id FROM people JOIN main.cities ON 1 = 1", 34),
        (
            "SELECT id FROM people WHERE id = 1 AND main.people.id = 1",
            39,
        ),
    ] {
        let (class, said) = why(alone(sql), sql);
        assert_eq!(class, ErrorClass::Refused, "{sql}: {said}");
        assert_eq!(
            said,
            format!("sql is not supported by the planner: {at} {place}"),
            "{sql}"
        );
    }
    let (_, said) = why(alone("SELECT main.people.* FROM people"), "a star");
    assert_eq!(
        said,
        "sql is not supported by the planner: expected identifier at 19"
    );
}

/// An answer's rows are read too by a run that has its first graph planned already.
#[test]
fn a_planned_query_reads_the_clock_or_not_whatever_its_tables_are_named() {
    let file = root().join(ORDERS);
    let tables = Tables::open(vec![Table::new(r#""staging"."orders""#, vec![file])]);
    let sql = "SELECT * FROM staging.orders LIMIT 1";
    let query = Query::new(Arc::new(tables.unwrap()), sql, Limits::new(2, 1 << 30));
    let planned = query.planned(Threads::new(1)).unwrap();
    assert!(planned.columns().is_some_and(|columns| !columns.is_empty()));
}
