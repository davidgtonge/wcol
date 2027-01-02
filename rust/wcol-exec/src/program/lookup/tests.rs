use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::OwnedColumn;

use super::*;

const ROOM: usize = 1 << 20;

fn ints(id: u32, values: &[Option<i64>]) -> OwnedColumn {
    let own = values.iter().map(|value| value.unwrap_or(0)).collect();
    let present = values.iter().map(|value| u8::from(value.is_some()));
    OwnedColumn::i64(id, own, present.collect())
}

fn batch(columns: Vec<OwnedColumn>) -> OwnedWcolBatch {
    OwnedWcolBatch::of_columns(columns).unwrap()
}

fn typed(physical: PhysicalType) -> CatalogColumn {
    CatalogColumn {
        name: "c".into(),
        physical,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    }
}

/// By column 0, holding `columns`.
fn by_key(columns: &[u32]) -> LookupOf {
    LookupOf {
        key: 0,
        columns: (columns.iter())
            .map(|&id| (id, typed(PhysicalType::Int64)))
            .collect(),
        room: ROOM,
        most_rows: 100,
    }
}

fn integer(column: &Found, place: u32) -> Option<i64> {
    let present = column
        .present
        .as_ref()
        .is_none_or(|p| p[place as usize] == 1);
    match &column.values {
        FoundValues::Ints(values) => present.then(|| values[place as usize]),
        _ => panic!("not integers"),
    }
}

/// Whatever the order of the rows, and over several batches: each key finds its own row's values,
/// and no other finds any.
#[test]
fn a_key_finds_its_row() {
    let batches = [
        batch(vec![
            ints(0, &[Some(70), Some(-3)]),
            ints(1, &[Some(7), None]),
        ]),
        batch(vec![ints(0, &[Some(64)]), ints(1, &[Some(6)])]),
    ];
    let lookup = Lookup::of(&batches, &by_key(&[1])).unwrap().unwrap();
    let column = lookup.column(0).unwrap();
    let found = |key| lookup.place(key).map(|place| integer(column, place));
    assert_eq!(lookup.rows(), 3);
    for (key, value) in [(70, Some(7)), (-3, None), (64, Some(6))] {
        assert_eq!(found(key), Some(value), "{key}");
    }
    for key in [0, -4, 65, 71, 1_000, i64::MIN, i64::MAX] {
        assert_eq!(found(key), None, "{key}");
    }
}

/// What it holds is what a join would give each row: none where two rows have one key, or where a
/// step's rows may be cut short.
#[test]
fn rows_that_no_key_tells_apart_are_not_looked_up() {
    let of = by_key(&[]);
    let made = |keys: &[Option<i64>], of: &LookupOf| {
        let batches = [batch(vec![ints(0, keys)])];
        Lookup::of(&batches, of)
            .unwrap()
            .map(|lookup| lookup.rows())
    };
    let keys = [Some(1), Some(2), Some(3)];
    assert_eq!(made(&keys, &of), Some(3));
    assert_eq!(made(&[Some(1), Some(2), Some(1)], &of), None);
    assert_eq!(made(&[Some(1), None], &of), None);
    assert_eq!(
        made(
            &keys,
            &LookupOf {
                most_rows: 2,
                ..of.clone()
            }
        ),
        None
    );
    // Nor where the keys, or the values beside them, have no room.
    assert_eq!(made(&[Some(0), Some(i64::MAX)], &of), None);
    assert_eq!(made(&keys, &LookupOf { room: 8, ..of }), None);
}

/// No rows is a lookup that finds none, as a join to none has none, and its columns hold what they
/// would of any.
#[test]
fn no_rows_are_found_in_none() {
    let types = [
        PhysicalType::Int32,
        PhysicalType::Float,
        PhysicalType::ByteArray,
    ];
    let of = LookupOf {
        columns: (1..).zip(types.map(typed)).collect(),
        ..by_key(&[])
    };
    let lookup = Lookup::of(&[], &of).unwrap().unwrap();
    assert_eq!((lookup.rows(), lookup.place(0)), (0, None));
    let values = |at| &lookup.column(at).unwrap().values;
    assert!(matches!(values(0), FoundValues::Ints(_)));
    assert!(matches!(values(1), FoundValues::Floats(_)));
    assert!(matches!(values(2), FoundValues::Words { .. }));
}
