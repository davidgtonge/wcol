use super::*;
use wcol_parquet::footer_plan::Bounds;
use wcol_parquet::Physical;

fn column(id: i32, name: &str, column_type: ColumnType) -> Column {
    Column {
        id,
        name: name.into(),
        required: false,
        column_type,
        initial_default: None,
    }
}

/// A file of two row groups, of 10 rows and 20, whose leaves have these field ids. Leaf `n`'s
/// chunks are `n + 1` bytes.
fn file(leaves: Vec<(Option<i32>, Leaf)>) -> Plan {
    let (field_ids, leaves): (Vec<_>, Vec<_>) = leaves.into_iter().unzip();
    let chunk = |row_group: u32, leaf: usize| Chunk {
        null_count: Some(0),
        int_range: Some((1, 2)),
        pages: footer::Chunk {
            len: leaf as u64 + 1,
            ..footer::Chunk::ABSENT
        },
        ..absent(leaf as u32, row_group, 0)
    };
    let extremes = (0..leaves.len()).map(extremes_of).collect();
    Plan {
        rows: 30,
        field_ids,
        row_groups: vec![10, 20],
        chunks: (0..2)
            .flat_map(|group| (0..leaves.len()).map(move |leaf| chunk(group, leaf)))
            .collect(),
        extremes,
        leaves,
        deleted: Vec::new(),
    }
}

fn extremes_of(leaf: usize) -> Extremes {
    let value = Some(vec![leaf as u8]);
    Extremes::Bytes(Bounds {
        min: value.clone(),
        max: value,
    })
}

fn long(name: &str) -> Leaf {
    Leaf::flat(name, Physical::Int64, true)
}

fn error(columns: &[Column], files: &[&Plan]) -> String {
    as_table(columns, files, &[]).unwrap_err().to_string()
}

#[test]
fn columns_are_found_by_id_whatever_their_name_and_place() {
    // Column 1 was called "a", which column 3 is now; column 2 was dropped.
    let old = file(vec![(Some(2), long("gone")), (Some(1), long("a"))]);
    let new = file(vec![(Some(3), long("a")), (Some(1), long("b"))]);
    let columns = [
        column(1, "b", ColumnType::Long),
        column(3, "a", ColumnType::Long),
    ];
    let table = as_table(&columns, &[&old, &new], &[]).unwrap();
    for file in &table {
        assert_eq!(file.leaves, [long("b"), long("a")]);
        assert_eq!((file.rows, &file.row_groups[..]), (30, &[10, 20][..]));
    }
    let places = |file: &Plan| -> Vec<(u32, u32, u64)> {
        let place = |chunk: &Chunk| (chunk.row_group, chunk.leaf, chunk.pages.len);
        file.chunks.iter().map(place).collect()
    };
    assert_eq!(
        places(&table[0]),
        [(0, 0, 2), (0, 1, 0), (1, 0, 2), (1, 1, 0)]
    );
    assert_eq!(
        places(&table[1]),
        [(0, 0, 2), (0, 1, 1), (1, 0, 2), (1, 1, 1)]
    );
    assert_eq!(table[0].extremes, [extremes_of(1), Extremes::Unknown]);
    // The absent column's statistics say it is all NULL.
    assert_eq!(table[0].chunks[1], absent(1, 0, 10));
    assert_eq!(table[0].chunks[3].null_count, Some(20));
}

#[test]
fn a_column_no_file_has_yet_and_a_nested_one_are_the_tables() {
    let columns = [
        column(1, "a", ColumnType::Long),
        column(5, "day", ColumnType::Date),
        column(6, "tags", ColumnType::Other),
    ];
    let table = as_table(&columns, &[&file(vec![(Some(1), long("a"))])], &[]).unwrap();
    assert_eq!(table[0].leaves[1].logical, Logical::Date);
    assert!(table[0].leaves[1].is_flat() && !table[0].leaves[2].is_flat());
}

#[test]
fn what_would_read_wrong_is_refused() {
    let long_column = [column(1, "a", ColumnType::Long)];
    let without_ids = file(vec![(None, long("a"))]);
    assert!(error(&long_column, &[&without_ids]).contains("without field ids"));

    // Written before its type was widened.
    let int = file(vec![(Some(1), Leaf::flat("a", Physical::Int32, true))]);
    assert!(error(&long_column, &[&int]).contains("another type"));

    let millis = Leaf {
        logical: Logical::Timestamp {
            unit: TimeUnit::Millis,
            utc: false,
        },
        ..long("a")
    };
    let timestamp = [column(1, "a", ColumnType::Timestamp)];
    assert!(error(&timestamp, &[&file(vec![(Some(1), millis)])]).contains("another type"));

    let optional = file(vec![(Some(1), long("a"))]);
    let required = file(vec![(Some(1), Leaf::flat("a", Physical::Int64, false))]);
    let lacking = file(vec![(Some(9), long("z"))]);
    assert!(error(&long_column, &[&optional, &required]).contains("different ways"));
    assert!(error(&long_column, &[&required, &lacking]).contains("others lack"));

    let defaulted = Column {
        initial_default: Some(7.into()),
        ..column(1, "a", ColumnType::Long)
    };
    assert!(error(std::slice::from_ref(&defaulted), &[&lacking]).contains("default"));
    assert!(as_table(&[defaulted], &[&optional], &[]).is_ok());
    let must = Column {
        required: true,
        ..column(1, "a", ColumnType::Long)
    };
    assert!(error(&[must], &[&lacking]).contains("required column a"));
}

#[test]
fn a_column_left_to_its_partition_is_refused() {
    let whole = file(vec![(Some(1), long("a")), (Some(2), long("b"))]);
    let lacks = file(vec![(Some(1), long("a"))]);
    let columns = [
        column(1, "a", ColumnType::Long),
        column(2, "b", ColumnType::Long),
    ];
    let read = |partitioned: [Vec<i32>; 2]| as_table(&columns, &[&whole, &lacks], &partitioned);
    let refused = read([vec![2], vec![2]]).unwrap_err();
    assert_eq!(refused.class(), ErrorClass::Refused);
    assert!(refused
        .to_string()
        .contains("column b, whose value a data file leaves to its partition"));
    // The file that lacks it is of no such partition, or of the NULL one.
    assert!(read([vec![2], Vec::new()]).is_ok());
}
