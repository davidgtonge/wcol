use super::super::CastKind;
use super::*;
use crate::plan::sql_parser::{parse, parse_of, parse_query, settle, NumberKind, Written};
use wcol_data::error::ErrorClass;

/// What begins as a literal, a name or a comment in SQL, and would end one.
const HOSTILE: [&str; 12] = [
    "'",
    "' OR 1 = 1 --",
    "''; DROP TABLE t; --",
    "\\' OR 1 = 1 --",
    "\"a\" /* */ --",
    "*/ 1 /*",
    "a\0b",
    "?",
    "$1",
    "$name",
    "é\u{2028}🦆",
    "",
];

fn text(value: &str) -> Value {
    Value::Text(value.into())
}

/// `values`, those of each `?` or of `$1` and on.
fn numbered(values: &[Value]) -> Params {
    let named = |(at, value): (usize, &Value)| ((at + 1).to_string(), value.clone());
    Params::new(values.iter().enumerate().map(named).collect(), NativeHost)
}

fn read<'a>(text: &'a str, params: &'a Params, names: &'a Names) -> WcolResult<Written<'a>> {
    let sql = Sql {
        params: Some(params),
        ..text.into()
    };
    let bound = bind(sql, names)?;
    let mut query = parse_of(text, &[], &[], bound, names)?;
    set_params(&mut query, Some(names));
    settle(&mut query);
    Ok(query)
}

/// `sql` of `params` is the query `literals`, as it would be written out without parameters.
fn same(sql: &str, params: &Params, literals: &str) {
    let names = Names::default();
    let query = read(sql, params, &names).unwrap_or_else(|why| panic!("{sql}: {why}"));
    assert_eq!(query, parse_query(literals).expect(literals), "{sql}");
}

fn refused(sql: &str, params: &Params) -> (ErrorClass, String) {
    let why = read(sql, params, &Names::default()).map(drop);
    let why = why.expect_err(sql);
    (why.class(), why.as_str().into())
}

#[test]
fn a_parameter_is_the_literal_of_its_value_wherever_a_value_is() {
    let given = numbered(&[Value::Int(7), text("x"), Value::Null(CastKind::Other)]);
    for (sql, literals) in [
        (
            "SELECT a FROM t WHERE a = ? AND b LIKE ? AND c = ?",
            "SELECT a FROM t WHERE a = 7 AND b LIKE 'x' AND c = NULL",
        ),
        (
            "SELECT a FROM t WHERE c = $3 OR a IN ($1, -$1) OR b = $2",
            "SELECT a FROM t WHERE c = NULL OR a IN (7, -7) OR b = 'x'",
        ),
        (
            "SELECT CASE a WHEN ? THEN ? ELSE ? END AS k FROM t",
            "SELECT CASE a WHEN 7 THEN 'x' ELSE NULL END AS k FROM t",
        ),
        // At any depth, each in the order of the text, a window's read before its SELECT list.
        (
            "WITH w AS (SELECT a + ? AS n FROM t) SELECT SUM(n) OVER v AS s FROM w \
             JOIN (VALUES (?, ?)) AS o(p, q) ON n = p WINDOW v AS (ORDER BY n)",
            "WITH w AS (SELECT a + 7 AS n FROM t) SELECT SUM(n) OVER v AS s FROM w \
             JOIN (VALUES ('x', NULL)) AS o(p, q) ON n = p WINDOW v AS (ORDER BY n)",
        ),
        (
            "SELECT MAX(?) OVER v AS a, (SELECT ? AS b) AS b FROM t WINDOW v AS (PARTITION BY ?)",
            "SELECT MAX(7) OVER v AS a, (SELECT 'x' AS b) AS b FROM t \
             WINDOW v AS (PARTITION BY NULL)",
        ),
        // A letter after the digits is an alias, as after a number's.
        (
            "SELECT $1a, ?2 b, $3::DATE c",
            "SELECT 7 a, 'x' b, NULL::DATE c",
        ),
    ] {
        same(sql, &given, literals);
    }
}

/// Each integer and text that the feature matrix writes, in turn: where SQL takes a parameter at all,
/// it is the literal, whatever a clause or a function makes of one.
#[test]
fn a_parameter_may_stand_for_each_literal_of_the_feature_matrix() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let cases = std::fs::read_to_string(root.join("tests/fixtures/features/cases.jsonl")).unwrap();
    let (mut stood, mut literals) = (0, 0);
    for case in cases.lines() {
        let case: serde_json::Value = serde_json::from_str(case).unwrap();
        let sql = case["sql"].as_str().unwrap();
        let Ok(expected) = parse(sql) else {
            continue;
        };
        let mut lexer = Lexer::new(sql);
        while let Ok(Tok { kind, start, lex }) = lexer.next() {
            let value = match kind {
                TokKind::Eof => break,
                TokKind::Int => lex.parse().ok().map(Value::Int),
                TokKind::Str => Some(text(&lex[1..lex.len() - 1].replace("''", "'"))),
                _ => None,
            };
            let Some(value) = value else { continue };
            literals += 1;
            let marked = format!("{} ? {}", &sql[..start], &sql[start + lex.len()..]);
            let given = numbered(&[value]);
            let names = Names::default();
            let params = Some(&given);
            let sql = Sql {
                params,
                ..marked.as_str().into()
            };
            let bound = bind(sql, &names).unwrap();
            // As `DATE ?` and `DECIMAL(?, 2)`, which DuckDB does not read, and a key.
            let Ok(mut query) = parse_of(sql.text, &[], &[], bound, &names) else {
                continue;
            };
            set_params(&mut query, None);
            // But in a column's name, which says `$1`.
            let query = format!("{query:?}").replace("$1", lex);
            assert_eq!(query, format!("{expected:?}"), "{marked}");
            stood += 1;
        }
    }
    assert!(
        stood > 3000 && stood > literals * 4 / 5,
        "{stood} of {literals}"
    );
}

#[test]
fn a_parameter_may_be_a_count_of_rows_or_a_fraction() {
    let counts = numbered(&[Value::Int(2), Value::Int(0), Value::Int(5)]);
    same(
        "SELECT SUM(a) OVER (ORDER BY a ROWS BETWEEN ? PRECEDING AND ? FOLLOWING) AS s FROM t LIMIT ?",
        &counts,
        "SELECT SUM(a) OVER (ORDER BY a ROWS BETWEEN 2 PRECEDING AND 0 FOLLOWING) AS s FROM t LIMIT 5",
    );
    same(
        "SELECT a FROM t OFFSET $1 ROWS FETCH FIRST $2 ROWS ONLY",
        &numbered(&[Value::Int(2), Value::Int(5)]),
        "SELECT a FROM t OFFSET 2 ROWS FETCH FIRST 5 ROWS ONLY",
    );
    let fraction = numbered(&[Value::Float(0.95, NumberKind::Double)]);
    same(
        "SELECT QUANTILE_CONT(a, ?) AS q FROM t",
        &fraction,
        "SELECT QUANTILE_CONT(a, 0.95) AS q FROM t",
    );
    let count = "invalid sql: a count of rows is a whole number from 0 at 22";
    for value in [
        Value::Int(-1),
        text("1"),
        Value::Float(1.5, NumberKind::Double),
        Value::Null(CastKind::Other),
    ] {
        let why = refused("SELECT a FROM t LIMIT ?", &numbered(&[value]));
        assert_eq!(why, (ErrorClass::BadInput, count.into()));
    }
}

/// A name in the text is whatever it was with any other value.
#[test]
fn no_text_of_a_value_is_sql() {
    for hostile in HOSTILE {
        let given = numbered(&[text(hostile), text("end")]);
        let names = Names::default();
        let query = read("SELECT a FROM t WHERE b = ? AND c = ?", &given, &names).unwrap();
        let literals = format!(
            "SELECT a FROM t WHERE b = '{}' AND c = 'end'",
            hostile.replace('\'', "''")
        );
        assert_eq!(query, parse_query(&literals).unwrap(), "{hostile:?}");
    }
}

#[test]
fn a_mark_in_a_text_a_name_or_a_comment_is_no_parameter() {
    same(
        "SELECT '? $1 $x ''?' AS \"? $1\" /* ? $2 */ FROM t -- ? $3\nWHERE a = ?",
        &numbered(&[Value::Int(1)]),
        "SELECT '? $1 $x ''?' AS \"? $1\" FROM t WHERE a = 1",
    );
}

#[test]
fn parameters_may_be_named() {
    let values = [("from".into(), Value::Int(1)), ("x_1".into(), text("y"))];
    let given = Params::new(values.into(), NativeHost);
    same(
        "SELECT a FROM t WHERE a > $from AND a < $from + 5 AND b = $x_1",
        &given,
        "SELECT a FROM t WHERE a > 1 AND a < 1 + 5 AND b = 'y'",
    );
}

/// Its value would name it otherwise, and so name the column by what was asked for.
#[test]
fn a_column_is_named_by_its_parameters() {
    let given = numbered(&[text("secret"), Value::Int(1)]);
    for (sql, literals) in [
        (
            "SELECT ?, a + ? FROM t",
            "SELECT 'secret' AS \"$1\", a + 1 AS \"(a + $2)\" FROM t",
        ),
        (
            "SELECT * FROM (SELECT MAX($1), $2 AS n, a FROM t)",
            "SELECT * FROM (SELECT MAX('secret') AS \"max($1)\", 1 AS n, a FROM t)",
        ),
    ] {
        same(sql, &given, literals);
    }
}

#[test]
fn each_parameter_has_a_value_and_each_value_a_parameter() {
    let [one, two] = [1, 2].map(|count| numbered(&vec![Value::Int(1); count]));
    let bad = |why: &str| (ErrorClass::BadInput, why.to_owned());
    for (sql, given, why) in [
        ("SELECT ?, ?", &one, "the query's parameter $2 has no value"),
        ("SELECT $3", &two, "the query's parameter $3 has no value"),
        ("SELECT $x", &two, "the query's parameter $x has no value"),
        (
            "SELECT ?",
            &numbered(&[]),
            "the query's parameter $1 has no value",
        ),
        (
            "SELECT ?",
            &two,
            "a value for $2, which is no parameter of the query",
        ),
        (
            "SELECT 1",
            &one,
            "a value for $1, which is no parameter of the query",
        ),
    ] {
        assert_eq!(refused(sql, given), bad(why), "{sql}");
    }
    let mixed = "a query's parameters are all ?, all numbered, as $1, or all named, as $name";
    for sql in [
        "SELECT ?, $1",
        "SELECT $1, ?",
        "SELECT ?1, ?",
        "SELECT $x, ?",
    ] {
        assert_eq!(refused(sql, &two), bad(mixed), "{sql}");
    }
}

#[test]
fn a_parameter_is_no_name_and_no_key() {
    let given = numbered(&[Value::Int(1)]);
    let name = "a parameter stands for a value, and not for a name";
    let key = "a parameter as a key of GROUP BY, ORDER BY or DISTINCT ON";
    for (sql, why) in [
        ("SELECT a FROM ?", format!("{name} at 14")),
        ("SELECT a FROM s.?", format!("{name} at 16")),
        ("SELECT t.? FROM t", format!("{name} at 9")),
        ("SELECT a AS ? FROM t", format!("{name} at 12")),
        ("SELECT a::? FROM t", format!("{name} at 10")),
        ("SELECT a FROM t ORDER BY ?", format!("{key} at 25")),
        ("SELECT a FROM t ORDER BY a, (?)", format!("{key} at 25")),
        ("SELECT a FROM t GROUP BY a, ?", format!("{key} at 25")),
        ("SELECT DISTINCT ON (?) a FROM t", format!("{key} at 20")),
    ] {
        let why = (ErrorClass::BadInput, format!("invalid sql: {why}"));
        assert_eq!(refused(sql, &given), why);
    }
    // DuckDB reads none of these either.
    for sql in [
        "SELECT 1 ? 2",
        "SELECT ?(a) FROM t",
        "SELECT DATE ?",
        "SELECT CAST(a AS DECIMAL(?, 2)) FROM t",
        "SELECT a FROM t WHERE a = ??",
        "SELECT $ 1",
        "SELECT $$1$$",
    ] {
        read(sql, &given, &Names::default()).expect_err(sql);
    }
}

/// The text is then as it is in a host that takes no parameters.
#[test]
fn a_host_that_takes_none_reads_no_parameter() {
    for sql in ["SELECT ? FROM t", "SELECT $1 FROM t"] {
        let names = Names::default();
        let bound = bind(sql.into(), &names).unwrap();
        let why = parse_of(sql, &[], &[], bound, &names).unwrap_err();
        assert_eq!((why.msg, why.at), ("unexpected character", 7));
    }
}
