//! CSV files as tables, as `wcol` reads them (`docs/csv.md`). Each answer is DuckDB
//! 2.0.1's for the same file, unless said otherwise.

#[path = "../common/jobs.rs"]
mod jobs;
#[path = "../common/temp.rs"]
mod temp;

use jobs::{table_answer, FileRun, FILE_BUDGET};
use temp::TempPath;
use wcol::run_native::Threads;

/// The answer to `sql` over a file `t.csv` of `text`, or why there is none: by three scans that
/// share its splits.
fn answer(name: &str, text: &[u8], sql: &str) -> Result<String, String> {
    typed_answer(name, text, sql, &[])
}

/// [`answer`], where `types` says some columns' types.
fn typed_answer(
    name: &str,
    text: &[u8],
    sql: &str,
    types: &[(&str, &str)],
) -> Result<String, String> {
    let file = TempPath::new(&format!("{name}.csv"));
    std::fs::write(&*file, text).unwrap();
    let run = FileRun {
        table: "t",
        types,
        batch_rows: 4096,
        nodes: 3,
        executor: Threads::new(3).into(),
        budget: Some(FILE_BUDGET),
        hash_reducers: None,
    };
    table_answer(&file, sql, &run).map_err(|err| err.as_str().to_owned())
}

#[test]
fn odd_files_read_as_duckdb_reads_them() {
    for (text, expected) in [
        // Quotes, delimiters and line breaks inside quotes, and doubled quotes.
        (
            "a,b\n1,\"x,y\"\n2,\"p\nq\"\n3,\"say \"\"hi\"\"\"\n",
            r#"[1,"x,y"],[2,"p\nq"],[3,"say \"hi\""]"#,
        ),
        ("a,b\r\n1,\"x\"\r\n2,y\r\n", r#"[1,"x"],[2,"y"]"#),
        // An empty field is NULL, quoted or not. Only a column of its own keeps a blank line.
        ("a,b\n1,\n2,\"\"\n,z\n", r#"[1,null],[2,null],[null,"z"]"#),
        ("a,b\n1,2\n\n3,4\n\n", "[1,2],[3,4]"),
        ("a\n1\n\n3\n", "[1],[null],[3]"),
        // Spaces around numbers and dates are no part of them. Those of text are.
        (
            "a,b,c,d\n 1 ,2020-01-02 , x ,\" 7\"\n",
            r#"[1,"2020-01-02"," x ",7]"#,
        ),
        // WCOL prints an integer past 2^53 of any file as a string.
        (
            "a,b\n9223372036854775807,-9223372036854775808\n",
            r#"["9223372036854775807","-9223372036854775808"]"#,
        ),
        ("a,b\n1.5,1e3\n.5,-2\n", "[1.5,1000],[0.5,-2]"),
        ("a,b\n007,+7\n010,8\n", r#"["007","+7"],["010","8"]"#),
        (
            "a\n2020-01-02 03:04\n2020-01-02\n",
            r#"["2020-01-02 03:04:00"],["2020-01-02 00:00:00"]"#,
        ),
        ("a,b\nNULL,1\nx,2\n", r#"["NULL",1],["x",2]"#),
        // WCOL prints a BOOLEAN of any file as 0 or 1.
        ("a\ntrue\nFALSE\n", "[1],[0]"),
        ("caf\u{e9},b\n\u{fc},1\n", "[\"\u{fc}\",1]"),
        ("a|b\n1|x,y\n", r#"[1,"x,y"]"#),
        ("1,x", r#"[1,"x"]"#),
        ("a,b\n", ""),
        ("", ""),
        // DuckDB skips a row that starts with `#`, and takes single quotes off.
        ("a,b\n1,2\n#3,4\n", r##"["1",2],["#3",4]"##),
        ("a,b\n1,'x'\n2,'y'\n", r#"[1,"'x'"],[2,"'y'"]"#),
        // DuckDB makes a date, a number and a time of these: read as text, not guessed at.
        (
            "a,b,c\n2020/01/02,0x10,03:04:05\n",
            r#"["2020/01/02","0x10","03:04:05"]"#,
        ),
        ("a\n2020-01-02T03:04:05Z\n", r#"["2020-01-02T03:04:05Z"]"#),
    ] {
        let read = answer("odd", text.as_bytes(), "SELECT * FROM t").unwrap();
        let rows = read.split_once(r#""rows":"#).unwrap().1;
        assert_eq!(rows, format!("[{expected}]}}"), "{text:?}");
    }
}

#[test]
fn a_query_that_would_answer_wrong_fails() {
    // The sample says each column's type. A row past it says otherwise.
    let rows = "1,a\n".repeat(400_000);
    for (last, why) in [
        ("x,a\n", "column n is BIGINT, but holds \"x\""),
        (
            "9223372036854775808,a\n",
            "column n is BIGINT, but holds \"9223372036854775808\"",
        ),
        ("1,a,b\n", "a row of 3 fields, where rows have 2"),
        ("1,\"a\n", "a row runs past the end of its split"),
    ] {
        let text = format!("n,s\n{rows}{last}");
        let failed = answer("late", text.as_bytes(), "SELECT SUM(n) FROM t").unwrap_err();
        assert!(failed.contains(why), "{failed}");
    }
    let huge = b"a,b\n1,12345678901234567890\n";
    assert!(answer("huge", huge, "SELECT SUM(a) FROM t").is_ok());
    let failed = answer("huge", huge, "SELECT SUM(b) FROM t").unwrap_err();
    assert!(failed.contains("column b is INT(128, signed)"), "{failed}");
    let failed = answer("latin1", b"a,b\n1,caf\xE9\n", "SELECT b FROM t").unwrap_err();
    assert!(
        failed.contains("column b is VARCHAR, but holds"),
        "{failed}"
    );
}

#[test]
fn a_column_typed_text_reads_what_its_samples_missed() {
    let text = format!("n,s\n{}x,a\n", "1,a\n".repeat(400_000));
    let read = |sql, types| typed_answer("typed", text.as_bytes(), sql, &[types]);
    let sql = "SELECT n, COUNT(*) FROM t GROUP BY n ORDER BY n";
    let failed = answer("typed", text.as_bytes(), sql).unwrap_err();
    assert!(failed.contains("it can be typed VARCHAR"), "{failed}");
    let answered = read(sql, ("n", "VARCHAR")).unwrap();
    assert!(answered.contains(r#"[["1",400000],["x",1]]"#), "{answered}");
    let failed = read(sql, ("m", "VARCHAR")).unwrap_err();
    assert!(failed.contains("no column m to type"), "{failed}");
    let failed = read(sql, ("n", "DATE")).unwrap_err();
    assert!(failed.contains("can be typed VARCHAR alone"), "{failed}");
}

/// Quoted fields whose lines look like rows lie across every place the file may be cut, so every
/// split but the first starts inside one. A query that reads them all fails. One that ends once it
/// has its rows, before the split ahead of them has ended, has none of those lines among them.
#[test]
fn a_limit_takes_no_rows_from_inside_a_quoted_field() {
    const CUT: usize = 4 << 20;
    let mut text = String::from("n,s\n");
    for cut in 1..4 {
        while text.len() < cut * CUT - (100 << 10) {
            text += "1,row\n";
        }
        text += &format!("2,\"{}\"\n", "9,line of a field\n".repeat(12_000));
    }
    let failed = answer("inside", text.as_bytes(), "SELECT COUNT(*) FROM t").unwrap_err();
    // By the split it finds first: one that ends inside a field, or that opens a quote at one's end.
    assert!(failed.contains("does not close"), "{failed}");
    for _ in 0..10 {
        let read = answer("inside", text.as_bytes(), "SELECT * FROM t LIMIT 3").unwrap();
        let rows = read.split_once(r#""rows":"#).unwrap().1;
        assert_eq!(rows, r#"[[1,"row"],[1,"row"],[1,"row"]]}"#);
    }
}

/// Queries that read every column, one, or none, over rows in several splits.
#[test]
fn queries_of_every_shape_read_a_csv_file() {
    let mut text = String::from("id,name,day\n");
    for id in 0..400_000 {
        let day = 1 + id % 28;
        text += &format!("{id},\"name {}\",2024-02-{day:02}\n", id % 5);
    }
    assert!(text.len() > 8 << 20);
    for (sql, expected) in [
        ("SELECT COUNT(*) FROM t", "[400000]"),
        ("SELECT 1 FROM t LIMIT 3", "[1],[1],[1]"),
        ("SELECT COUNT(*) FROM t WHERE name = 'name 3'", "[80000]"),
        ("SELECT SUM(id), MIN(day), MAX(name) FROM t", r#"[79999800000,"2024-02-01","name 4"]"#),
        (
            "SELECT name, COUNT(*), COUNT(DISTINCT day) FROM t WHERE day < '2024-02-02' GROUP BY name ORDER BY name LIMIT 2",
            r#"["name 0",2858,1],["name 1",2857,1]"#,
        ),
        ("SELECT * FROM t ORDER BY id DESC LIMIT 1", r#"[399999,"name 4","2024-02-20"]"#),
        ("SELECT COUNT(*) FROM t WHERE id > (SELECT AVG(id) FROM t)", "[200000]"),
        (
            "SELECT COUNT(*) FROM t a JOIN t b ON a.id = b.id WHERE b.name = 'name 1'",
            "[80000]",
        ),
    ] {
        let read = answer("shapes", text.as_bytes(), sql).unwrap();
        let rows = read.split_once(r#""rows":"#).unwrap().1;
        assert_eq!(rows, format!("[{expected}]}}"), "{sql}");
    }
}
