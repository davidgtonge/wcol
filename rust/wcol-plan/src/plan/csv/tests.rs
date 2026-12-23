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
        ("a\n2020-01-02\n2020-01-02 03:04\n", "a TIMESTAMP"),
        ("a,b\n1,\n2,\n", "a BIGINT, b VARCHAR"),
        // Unlike DuckDB, which skips the first and unquotes the second.
        ("a,b\n1,2\n#3,4\n", "a VARCHAR, b BIGINT"),
        ("a,b\n1,'2'\n3,'4'\n", "a BIGINT, b VARCHAR"),
        ("1", "column0 BIGINT"),
        ("", "column0 VARCHAR"),
    ] {
        assert_eq!(columns(text), expected, "{text:?}");
    }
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
