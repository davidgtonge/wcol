use super::*;

fn cut(text: &[u8], split_bytes: u64) -> WcolResult<CsvFile> {
    let read = |at: u64, len: usize| Ok(text[at as usize..][..len].to_vec());
    CsvFile::cut(text.len() as u64, split_bytes, read)
}

/// `text`'s columns, each its name and kind.
fn columns(text: &str) -> String {
    let csv = cut(text.as_bytes(), 1 << 20).unwrap();
    let kinds = [
        Kind::Boolean,
        Kind::Integer,
        Kind::Float,
        Kind::Date,
        Kind::Timestamp,
        Kind::Text,
        Kind::Huge,
    ];
    let column = |leaf: &Leaf| {
        let kind = (kinds.iter()).find(|kind| kind.types() == (leaf.physical, leaf.logical));
        format!("{} {}", leaf.name, kind.unwrap().name())
    };
    let columns: Vec<String> = csv.leaves.iter().map(column).collect();
    columns.join(", ")
}

/// Each as DuckDB 2.0.1 names and types it.
#[test]
fn names_and_types_come_from_the_rows() {
    for (text, expected) in [
        (
            "a;b;b\n1;1,5;2020-01-02\n;x;\n",
            "a BIGINT, b VARCHAR, b_1 DATE",
        ),
        (
            "1,2,007\n2,3.5,008\n",
            "column0 BIGINT, column1 DOUBLE, column2 VARCHAR",
        ),
        (
            "a,A,,\" b \"\n1,2,3,4\n",
            "a BIGINT, A_1 BIGINT, column2 BIGINT, b BIGINT",
        ),
        ("x|y\np|q\n", "x VARCHAR, y VARCHAR"),
        // A row alone is titles only if it is all text.
        ("a,b\n", "a VARCHAR, b VARCHAR"),
        ("1,x\n", "column0 BIGINT, column1 VARCHAR"),
        // An empty field of the first row is no title.
        (",2\n1,2", "column0 BIGINT, column1 BIGINT"),
        ("2019,2020\n1,2\n", "column0 BIGINT, column1 BIGINT"),
        ("\u{FEFF}a\r\n1\r\n", "a BIGINT"),
        (
            "a_1,a,a,column3,\n1,2,3,4,5\n",
            "a_1 BIGINT, a BIGINT, a_1_1 BIGINT, column3 BIGINT, column4 BIGINT",
        ),
        ("a, b\n1, 1.5\n", "a BIGINT, b DOUBLE"),
        ("a,b\n1,\n2,\n", "a BIGINT, b VARCHAR"),
        // Unlike DuckDB, which types the first as text, skips a row of the second and unquotes the
        // third.
        ("a\n2020-01-02\n2020-01-02 03:04\n", "a TIMESTAMP"),
        ("a,b\n1,2\n#3,4\n", "a VARCHAR, b BIGINT"),
        ("a,b\n1,'2'\n3,'4'\n", "a BIGINT, b VARCHAR"),
        ("1", "column0 BIGINT"),
        ("", "column0 VARCHAR"),
    ] {
        assert_eq!(columns(text), expected, "{text:?}");
    }
}

/// Each as DuckDB 2.0.1 takes it: the columns, and the first row.
#[test]
fn a_first_row_that_does_not_read_as_the_rest_is_titles() {
    let row = |text: &str| {
        let csv = cut(text.as_bytes(), 1 << 20).unwrap();
        let split = csv.splits.first().expect("a row");
        text[split.start as usize..].lines().next().unwrap().into()
    };
    for (text, expected) in [
        // Values of a type that WCOL reads as text.
        ("Bob,12:30\nAnn,13:45\nCy,09:15\n", "Bob,12:30"),
        ("Bob,01/02/2020\nAnn,02/02/2020\n", "Bob,01/02/2020"),
        ("Bob,2020/01/02\nAnn,2020/01/03\n", "Bob,2020/01/02"),
        (
            "Bob,2020-01-02 3:04:05\nAnn,2020-01-02 3:04:06\n",
            "Bob,2020-01-02 3:04:05",
        ),
        (
            "Bob,2020-01-02T03:04:05Z\nAnn,2020-01-02T03:04:06Z\n",
            "Bob,2020-01-02T03:04:05Z",
        ),
        ("Bob, 1.5\nAnn, 2.5\n", "Bob, 1.5"),
        ("Bob,0x10\nAnn,0x11\n", "Bob,0x10"),
        ("time,b\n12:30,c\n", "12:30,c"),
        ("country,1/22/20,1/23/20\nItaly,0,1\n", "Italy,0,1"),
        ("team,2019\nA,3-1\n", "A,3-1"),
        // Columns without a value.
        (",notes\n0,\n1,\n", "0,"),
        ("2019,2020,note\n1,2,\n3,4,\n", "1,2,"),
        ("1,2,\n3,4,\n", "1,2,"),
        ("a,\nb,\n", "a,"),
        ("x,\n", "x,"),
        // Blank lines and rows before the titles.
        ("\nid\n5\n10\n", "5"),
        ("\n\n5\n6\n", "5"),
        ("\n\na,b\n1,2\n", "1,2"),
        (",\n1,2\n", "1,2"),
        // Unlike DuckDB, which names a column 1.5.
        ("1.5\n1\n2\n", "1.5"),
    ] {
        let first: String = row(text);
        assert_eq!(first, expected, "{text:?}");
    }
}

/// DuckDB samples as many rows.
#[test]
fn a_column_is_typed_by_the_first_value_of_twenty_thousand_rows() {
    let text = format!("id,x\n{}2,9\n3,10\n", "1,\n".repeat(20_000));
    assert_eq!(columns(&text), "id BIGINT, x BIGINT");
}

/// Of as many columns as rows, and of blank lines: neither takes the square of its bytes.
#[test]
fn planning_takes_no_longer_than_its_file_is() {
    let wide = format!("{}a\n", "a,".repeat(50_000)).repeat(2);
    let last = columns(&wide).rsplit_once(", ").unwrap().1.to_owned();
    assert_eq!(last, "a_50000 VARCHAR");
    let blank = format!("a,b\n{}1,2\n", "\n".repeat(1 << 20));
    assert_eq!(cut(blank.as_bytes(), 100 << 10).unwrap().splits.len(), 2);
}

#[test]
fn what_is_not_read_is_refused_by_name() {
    for (text, why) in [
        (&b"\x1F\x8B\x08\0"[..], "gzip-compressed CSV is not read"),
        (b"\x28\xB5\x2F\xFD", "ZSTD-compressed CSV is not read"),
        (
            b"a,b\r1,2\r",
            "rows that end in a carriage return alone are not read",
        ),
        (
            b"name,note\rAnn,\"line 1\nline 2\"\rCyd,z\r",
            "rows that end in a carriage return alone are not read",
        ),
        (
            b"id\r1\r2\r3\n",
            "rows that end in a carriage return alone are not read",
        ),
        (
            b"\"id\" ,b\n1,2\n",
            "byte 0 of the file: a quote inside a field, neither doubled nor around it",
        ),
        (
            b"a,b\n# a comment\n1,2\n",
            "byte 4 of the file: a row of 1 fields, where rows have 2",
        ),
        (
            b"a,b,c\n1,2,3\n4,5\n",
            "byte 12 of the file: a row of 2 fields, where rows have 3",
        ),
        (
            b"a,b\n1,\"x\\\"y\"\n",
            "byte 11 of the file: a quote after a backslash: a quote in a field must be doubled",
        ),
        (
            b"a,b\n1,x\"y\n",
            "byte 7 of the file: a quote inside a field, neither doubled nor around it",
        ),
        (
            b"\"a,b\n1,2\n",
            "byte 0 of the file: a row of more than 9 bytes, or a quote that does not close",
        ),
        (b"caf\xE9\n1\n", "text that is not UTF-8 is not read"),
    ] {
        let error = cut(text, 1 << 20).unwrap_err();
        assert_eq!(error.as_str(), format!("CSV: {why}"));
    }
}

/// Splits cover the file after its titles, each from a row's start: none from a line break
/// inside quotes.
#[test]
fn splits_start_at_rows() {
    let row = |i: usize| match i % 3 {
        0 => format!("{i},\"two\nlines, and a comma\"\n"),
        _ => format!("{i},plain\n"),
    };
    let rows: Vec<String> = (0..500).map(row).collect();
    let text = format!("n,text\n{}", rows.concat());
    let csv = cut(text.as_bytes(), 100).unwrap();
    assert!(csv.splits.len() > 50);
    let mut at = "n,text\n".len() as u64;
    let mut starts = vec![at];
    for row in &rows {
        starts.push(starts[starts.len() - 1] + row.len() as u64);
    }
    for split in csv.splits {
        assert_eq!(split.start, at);
        assert!(starts.contains(&split.start));
        at = split.end;
    }
    assert_eq!(at, text.len() as u64);
}

/// Planning a large file reads no more of it than of a small one, but for its cuts.
#[test]
fn a_file_has_at_most_so_many_splits() {
    let row = b"1,2\n";
    let read = |at: u64, len: usize| {
        let bytes = (at as usize..at as usize + len).map(|at| row[at % row.len()]);
        Ok(bytes.collect())
    };
    let csv = CsvFile::open(1 << 40, read).unwrap();
    assert_eq!(csv.splits.len() as u64, MAX_SPLITS);
    assert_eq!(csv.bytes(), 1 << 40);
    assert_eq!(csv.rows(), 1 << 38);
}

/// The estimate of a file's rows is by its first ones, so one whose long rows come first may have a
/// thousand times as many. The bound holds however it is laid out, and is the rows of a small file.
#[test]
fn a_file_has_no_more_rows_than_its_bytes_have_room_for() {
    let long = format!("{},1\n", "x".repeat(4_093));
    let (longs, shorts) = (HEAD_BYTES as usize / long.len(), 1_000_000);
    let text = long.repeat(longs) + &"x,1\n".repeat(shorts);
    let csv = cut(text.as_bytes(), SPLIT_BYTES).unwrap();
    let rows = (longs + shorts) as u64;
    assert!(csv.rows() * 400 < rows, "{}", csv.rows());
    assert!(
        (rows..=2 * rows).contains(&csv.most_rows()),
        "{}",
        csv.most_rows()
    );

    for (text, rows) in [("a,b\n1,x\n2,y\n", 3), ("1,2\n3,4", 2), ("1\n\n3\n", 3)] {
        assert_eq!(
            cut(text.as_bytes(), SPLIT_BYTES).unwrap().most_rows(),
            rows,
            "{text}"
        );
    }
}
