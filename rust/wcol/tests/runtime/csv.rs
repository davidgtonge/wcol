//! CSV files as tables, as `wcol` reads them (`docs/csv.md`). Each answer is DuckDB
//! 2.0.1's for the same file, unless said otherwise.

#[path = "../common/jobs.rs"]
mod jobs;
#[path = "../common/temp.rs"]
mod temp;

use std::process::Command;

use jobs::{fixture_path, staged_tables_answer, table_answer, FileRun, FILE_BUDGET};
use temp::TempPath;
use wcol_host::run_native::Threads;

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
    let file = csv_file(name, text);
    table_answer(&file, sql, &run(types)).map_err(|err| err.as_str().to_owned())
}

/// A file `<name>.csv` of `text`.
fn csv_file(name: &str, text: &[u8]) -> TempPath {
    let file = TempPath::new(&format!("{name}.csv"));
    std::fs::write(&*file, text).unwrap();
    file
}

/// By three scans, table `t`'s columns typed by `types`.
fn run<'a>(types: &'a [(&'a str, &'a str)]) -> FileRun<'a> {
    FileRun {
        table: "t",
        types,
        batch_rows: 4096,
        nodes: 3,
        executor: Threads::new(3).into(),
        budget: Some(FILE_BUDGET),
        hash_reducers: None,
    }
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
        // An identifier, and no number.
        ("007,a\n", "column n is BIGINT, but holds \"007\""),
        ("+7,a\n", "column n is BIGINT, but holds \"+7\""),
    ] {
        let text = format!("n,s\n{rows}{last}");
        let failed = answer("late", text.as_bytes(), "SELECT SUM(n) FROM t").unwrap_err();
        assert!(failed.contains(why), "{failed}");
    }
    for last in ["007.5", "+7.5", "7.5 "] {
        let text = format!("n,s\n{}{last},a\n", "1.5,a\n".repeat(400_000));
        let failed = answer("late", text.as_bytes(), "SELECT MAX(n) FROM t").unwrap_err();
        let why = format!("column n is DOUBLE, but holds {last:?}");
        assert!(failed.contains(&why), "{failed}");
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

/// A text column orders as bytes whatever it spells, as DuckDB orders a VARCHAR: one of digits
/// with a value past BIGINT did not.
#[test]
fn text_that_spells_integers_orders_as_bytes() {
    let text = "id\n9\n10\n99999999999999999999\n123\n";
    let sql = "SELECT id FROM t ORDER BY id";
    let answered = typed_answer("digits", text.as_bytes(), sql, &[("id", "VARCHAR")]).unwrap();
    let rows = r#"[["10"],["123"],["9"],["99999999999999999999"]]"#;
    assert!(answered.contains(rows), "{answered}");
}

/// Window tasks send an integer SUM as BIGINT, or as exact text where one of a task's own is
/// past it, and the root orders every task's rows by it as the integers they are: by four
/// window tasks, sums of one to twenty-one digits. As text, the longest would come second.
#[test]
fn a_window_sum_past_bigint_orders_as_integers_across_window_tasks() {
    let mut text = String::from("g,v\n");
    for (g, v, rows) in [
        (1, 5_000_000_000_000_000_000i64, 1),
        (2, 5_000_000_000_000_000_000, 3),
        (3, 9_000_000_000_000_000_000, 12),
        (4, 1, 1),
        (5, 9_000_000_000_000_000_000, 2),
        (6, 20, 2),
    ] {
        text += &format!("{g},{v}\n").repeat(rows);
    }
    let sql = "SELECT g, SUM(v) OVER (PARTITION BY g) AS s FROM t ORDER BY s, g";
    let run = FileRun {
        hash_reducers: Some(4),
        ..run(&[])
    };
    let file = csv_file("window-sums", text.as_bytes());
    let answered = table_answer(&file, sql, &run).unwrap();
    let rows = answered.split_once(r#""rows":"#).unwrap().1;
    let groups: Vec<&str> = (rows.split("],["))
        .map(|row| row.trim_start_matches('[').split_once(',').unwrap().0)
        .collect();
    let by_sum = [(4, 1), (6, 2), (1, 1), (2, 3), (5, 2), (3, 12)];
    let expected: Vec<String> = (by_sum.iter())
        .flat_map(|&(g, rows)| std::iter::repeat_n(g.to_string(), rows))
        .collect();
    assert_eq!(groups, expected, "{answered}");
}

/// Rows `1,row`, and quoted fields whose lines look like rows of a 9. They lie across every place
/// the file may be cut, so every split but the first starts inside one, and go on long enough
/// after it for a scan to send some of those lines before any scan finds the fault.
fn rows_inside_fields() -> String {
    const CUT: usize = 4 << 20;
    let mut text = String::from("n,s\n");
    let rows_to = |text: &mut String, end: usize| {
        while text.len() < end {
            *text += "1,row\n";
        }
    };
    for cut in 1..4 {
        rows_to(&mut text, cut * CUT - (450 << 10));
        text += &format!("2,\"{}\"\n", "9,line of a field\n".repeat(50_000));
    }
    rows_to(&mut text, 4 * CUT - (450 << 10));
    text
}

/// A query that reads every split fails. One that ends once it has its rows, before the split
/// ahead of them has ended, has none of a field's lines among them.
#[test]
fn a_limit_takes_no_rows_from_inside_a_quoted_field() {
    let text = rows_inside_fields();
    let failed = answer("inside", text.as_bytes(), "SELECT COUNT(*) FROM t").unwrap_err();
    // By the split it finds first: one that ends inside a field, or that opens a quote at one's end.
    assert!(failed.contains("does not close"), "{failed}");
    for _ in 0..10 {
        let read = answer("inside", text.as_bytes(), "SELECT * FROM t LIMIT 3").unwrap();
        let rows = read.split_once(r#""rows":"#).unwrap().1;
        assert_eq!(rows, r#"[[1,"row"],[1,"row"],[1,"row"]]}"#);
    }
}

/// The command reads the file as one split if it is asked to, and says so where it fails. A field's
/// lines then say nothing of the types, as `x` would of `n`'s.
#[test]
fn one_node_reads_quoted_text_that_looks_like_rows() {
    let text = rows_inside_fields().replace("9,line", "x,line");
    let file = csv_file("one", text.as_bytes());
    let wcol = |more: &[&str]| {
        let sql = "SELECT MAX(n), COUNT(*) FROM hits";
        let mut command = Command::new(env!("CARGO_BIN_EXE_wcol"));
        let ran = command.arg(&*file).arg(sql).args(more).output().unwrap();
        let text = |bytes| String::from_utf8(bytes).unwrap();
        (text(ran.stdout), text(ran.stderr))
    };
    let (_, failed) = wcol(&["--threads", "2"]);
    assert!(
        failed.contains("--nodes 1 reads the file as one split"),
        "{failed}"
    );
    let rows = text.matches("1,row\n").count() + 3;
    let (answer, failed) = wcol(&["--nodes", "1"]);
    assert!(
        answer.contains(&format!("[[2,{rows}]]")),
        "{answer}{failed}"
    );
}

/// Its size is not known, and 0 rows would be no answer.
#[test]
#[cfg(unix)]
fn a_pipe_is_refused() {
    let device = TempPath::new("null.csv");
    std::os::unix::fs::symlink("/dev/null", &*device).unwrap();
    let tables = [("t", vec![device.to_path_buf()])];
    let (_, failed) = staged_tables_answer(&tables, "SELECT * FROM t", &run(&[])).unwrap_err();
    assert!(failed.as_str().contains("only a file"), "{failed:?}");
}

/// A join under a LIMIT may have several scans of a CSV side, and reads every split of it. One that
/// ended once it had its rows could answer with a field's lines, which `nine` matches.
#[test]
fn a_join_under_a_limit_fails_for_a_split_that_starts_inside_a_quoted_field() {
    let nine = csv_file("nine", b"id,name\n9,Nine\n");
    let inside = csv_file("joined", rows_inside_fields().as_bytes());
    let tables = [
        ("nine", vec![nine.to_path_buf()]),
        ("t", vec![inside.to_path_buf()]),
    ];
    let sql = "SELECT name, s FROM t JOIN nine ON n = id LIMIT 3";
    for _ in 0..10 {
        let (_, failed) = staged_tables_answer(&tables, sql, &run(&[])).unwrap_err();
        let failed = failed.as_str();
        assert!(failed.contains("CSV: byte "), "{failed}");
        assert!(failed.contains("does not close"), "{failed}");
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

#[test]
fn a_query_joins_csv_files_with_each_other_and_with_parquet() {
    let people = csv_file("people", b"id,name\n1,Ada\n2,Lin\n3,Sam\n");
    let trips = csv_file(
        "trips",
        b"person,city\n2,Taipei\n1,London\n2,Kyoto\n9,Oslo\n",
    );
    let numbers = fixture_path("duckdb_nulls.parquet");
    let tables = [
        ("numbers", vec![numbers]),
        ("people", vec![people.to_path_buf()]),
        ("trips", vec![trips.to_path_buf()]),
    ];
    let rows = |sql: &str| {
        let read = staged_tables_answer(&tables, sql, &run(&[])).unwrap();
        read.split_once(r#""rows":"#).unwrap().1.to_owned()
    };
    let joined = "SELECT name, city FROM people JOIN trips ON id = person ORDER BY name, city";
    assert_eq!(
        rows(joined),
        r#"[["Ada","London"],["Lin","Kyoto"],["Lin","Taipei"]]}"#
    );
    let joined = "SELECT name, COUNT(*), MIN(p) FROM people JOIN numbers ON id = d \
                  GROUP BY name ORDER BY name";
    let counted = r#"[["Ada",188,6727803],["Lin",188,39260642],["Sam",188,14533415]]}"#;
    assert_eq!(rows(joined), counted);
    // A table's files share one list of columns, which each CSV file's samples guess apart.
    let several = [("t", vec![people.to_path_buf(), trips.to_path_buf()])];
    let (_, err) = staged_tables_answer(&several, "SELECT * FROM t", &run(&[])).unwrap_err();
    assert!(err.as_str().contains("a table of CSV has one"), "{err:?}");
}
