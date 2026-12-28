use super::*;
use crate::program::error::tests::assert_refuses_damage;
use crate::program::stream_program::plan_operator;
use crate::tasks::scan::program::csv::batch_rows;
use crate::tasks::scan::program::{
    decode_scan_program, encode_scan_program, Keep, RowSend, Rows, ScanInput, ScanOutput,
    ScanSource,
};
use wcol_data::catalog::ColumnKind;

/// A scan of a CSV file's `columns` of (`n` BIGINT, `text` VARCHAR), its splits cut at `cuts`.
fn program(file: &str, columns: &[u32], cuts: &[usize]) -> ScanProgram {
    let column = |name: &str, kind: ColumnKind, read: Kind| {
        let (physical, logical) = read.types();
        CatalogColumn {
            name: name.into(),
            kind,
            physical,
            type_length: 0,
            logical,
            max_def: 1,
            max_rep: 0,
            null_free: false,
        }
    };
    let ends = [&[0], cuts, &[file.len()]].concat();
    let split = |ends: &[usize]| Split {
        start: ends[0] as u64,
        end: ends[1] as u64,
    };
    ScanProgram {
        batch_rows: batch_rows(columns.len(), 4096),
        catalog: vec![
            column("n", ColumnKind::Number, Kind::Integer),
            column("text", ColumnKind::Text, Kind::Text),
        ],
        source: ScanSource {
            input: ScanInput::Csv(CsvInput {
                source: 0,
                dialect: Dialect {
                    delimiter: b',',
                    columns: 2,
                },
                columns: columns.to_vec(),
                // No split is empty, as the planner cuts them.
                splits: (ends.windows(2).filter(|ends| ends[0] < ends[1]))
                    .map(split)
                    .collect(),
            }),
            claim_units: vec![],
        },
        computed: vec![],
        filter: vec![],
        output: ScanOutput::Rows(Rows {
            columns: columns.to_vec(),
            keep: Keep::All,
            send: RowSend::Coordinator,
        }),
    }
}

/// The rows `program` scans of `file`, each its values joined, its reads answered at once and
/// in pieces.
fn scan(file: &str, program: &ScanProgram) -> WcolResult<Vec<String>> {
    let ScanInput::Csv(input) = &program.source.input else {
        panic!("a scan of a CSV file");
    };
    let mut scan = CsvScan::open(program, input)?;
    let mut rows = Vec::new();
    loop {
        let mut views = Vec::new();
        let (ticket, bytes) = match scan.next(&mut views)? {
            Next::Rows(batch, _) => {
                let value = |column: &WcolColumn<'_>, row| match column.present()[row] {
                    0 => "NULL".into(),
                    _ => match *column {
                        WcolColumn::I64 { values, .. } => values.get(row).to_string(),
                        WcolColumn::Utf8 {
                            offsets,
                            lengths: Some(lengths),
                            bytes,
                            ..
                        } => {
                            let text = &bytes[offsets[row] as usize..][..lengths[row] as usize];
                            String::from_utf8(text.to_vec()).unwrap()
                        }
                        _ => panic!("a column of no kind this file has"),
                    },
                };
                let row = |row| (batch.columns.iter()).map(move |column| value(column, row));
                rows.extend((0..batch.row_count).map(|at| row(at).collect::<Vec<_>>().join("|")));
                continue;
            }
            Next::Read {
                ticket,
                offset,
                length,
                ..
            } => (
                ticket,
                &file.as_bytes()[offset as usize..][..length as usize],
            ),
            Next::Stepped => continue,
            Next::Done => return Ok(rows),
            waits => panic!("{waits:?} with every read answered"),
        };
        for piece in bytes.chunks(300 << 10) {
            scan.room(ticket)?[..piece.len()].copy_from_slice(piece);
            scan.landed(ticket, piece.len())?;
        }
    }
}

/// Rows of every length around the windows' ends, some of them longer than what is first
/// copied to finish one, in one split and in several.
#[test]
fn a_row_goes_on_in_the_next_window() {
    let row = |n: usize| match n % 40 {
        0 => format!(
            "{n},\"{}, \"\"quoted\"\"\n\"\r\n",
            "x".repeat(n * 97 % 90_000)
        ),
        1 => format!("{n},\r\n"),
        _ => format!("{n},{}\r\n", "y".repeat(1 + n % 57)),
    };
    let expected = |n: usize| match n % 40 {
        0 => format!("{n}|{}, \"quoted\"\n", "x".repeat(n * 97 % 90_000)),
        1 => format!("{n}|NULL"),
        _ => format!("{n}|{}", "y".repeat(1 + n % 57)),
    };
    let rows: Vec<String> = (0..4000).map(row).collect();
    let file = rows.concat();
    assert!(file.len() > 3 * WINDOW_BYTES);
    let cut = rows[..2500].concat().len();
    for cuts in [&[][..], &[rows[0].len(), cut]] {
        let read = scan(&file, &program(&file, &[0, 1], cuts)).unwrap();
        assert_eq!(read.len(), 4000);
        for (n, row) in read.iter().enumerate() {
            assert!(*row == expected(n), "row {n}: {row:.80}");
        }
    }
}

#[test]
fn the_last_row_may_lack_its_newline() {
    for (file, expected) in [
        ("1,a\n2,b", &["a", "b"][..]),
        ("1,a\n2,", &["a", "NULL"]),
        ("", &[]),
    ] {
        assert_eq!(scan(file, &program(file, &[1], &[])).unwrap(), expected);
    }
}

/// A cut inside a quoted field whose text looks like rows, which its split would read as rows.
/// The split before it does not end where a row does, so it fails, whatever it reads.
#[test]
fn a_split_cut_inside_quotes_fails_the_scan() {
    let file = "1,\"a\n2,b\n3,c\n\"\n4,d\n";
    let cut = file.find("2,b").unwrap();
    for columns in [&[][..], &[0], &[0, 1]] {
        let failed = scan(file, &program(file, columns, &[cut])).unwrap_err();
        assert_eq!(
            failed.as_str(),
            "CSV: byte 0 of the file: a row runs past the end of its split, or a quote does not \
             close. A split may start inside quoted text whose lines look like rows: --nodes 1 \
             reads the file as one split"
        );
    }
}

#[test]
fn a_row_too_long_to_hold_fails() {
    let file = format!("1,a\n2,{}\n", "x".repeat(3 << 20));
    let failed = scan(&file, &program(&file, &[1], &[])).unwrap_err();
    assert!(
        (failed.as_str()).starts_with("CSV: byte 4 of the file: a row of more than 1048576 bytes"),
        "{failed}"
    );
}

#[test]
fn a_field_of_another_type_fails_by_name() {
    let file = "1,a\nx7,b\n";
    let failed = scan(file, &program(file, &[0], &[])).unwrap_err();
    assert_eq!(
        failed.as_str(),
        "CSV: byte 4 of the file: column n is BIGINT, but holds \"x7\": it can be typed VARCHAR"
    );
}

/// What a host gives of a read is checked where it lands: too much would leave the read never
/// done, and a buffer partly filled, or not the one lent, its rows wrong.
#[test]
fn a_host_that_misplaces_a_read_is_a_bug() {
    let file = "1,a\n2,b\n";
    let program = program(file, &[1], &[]);
    let ScanInput::Csv(input) = &program.source.input else {
        panic!("a scan of a CSV file");
    };
    let mut scan = CsvScan::open(&program, input).unwrap();
    let Next::Read { ticket, .. } = scan.next(&mut Vec::new()).unwrap() else {
        panic!("a scan reads first");
    };
    fn fails<T>(done: WcolResult<T>, why: &str) {
        let error = done.map(|_| "done").unwrap_err();
        assert_eq!(
            (error.class(), error.as_str()),
            (ErrorClass::Bug, format!("read ticket {why}").as_str())
        );
    }
    let ends = |why: &str| format!("{ticket} {why}");
    fails(
        scan.landed(ticket, 9),
        &ends("gave 9 bytes past 0 of a 8-byte read"),
    );
    let empty = || Box::<[u8]>::default();
    let no_buffer = ends("lent no buffer of that size");
    fails(scan.give_back(ticket, empty(), 8), &no_buffer);
    let mut buf = scan.lend(ticket).unwrap();
    fails(scan.give_back(ticket, empty(), 8), &no_buffer);
    buf[..8].copy_from_slice(file.as_bytes());
    scan.give_back(ticket, buf, 3).unwrap();
    fails(
        scan.lend(ticket),
        &ends("is 3 bytes filled: only a whole read is lent"),
    );
    fails(
        scan.landed(ticket, 6),
        &ends("gave 6 bytes past 3 of a 8-byte read"),
    );
    scan.landed(ticket, 5).unwrap();
    let mut views = Vec::new();
    let Next::Rows(batch, _) = scan.next(&mut views).unwrap() else {
        panic!("its rows, once the read has landed");
    };
    assert_eq!(batch.row_count, 2);
}

#[test]
fn a_scan_of_a_csv_file_round_trips() {
    let program = program("1,a\n2,b\n3,c\n", &[1], &[4, 8]);
    let bytes = encode_scan_program(&program);
    let (_, mut cursor) = plan_operator(&bytes).unwrap();
    assert_eq!(decode_scan_program(&mut cursor).unwrap(), program);
    assert_refuses_damage("scan program", &bytes, |bytes| {
        Ok(decode_scan_program(&mut plan_operator(bytes)?.1)?)
    });
}
