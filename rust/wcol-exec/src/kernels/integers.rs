//! The integers of a batch's column, however its view holds them.

use wcol_data::error::WcolResult;
use wcol_data::mask::for_each_set;
use wcol_data::{IntValues, WcolColumn};

/// `f` of each of `rows` rows that `selected` keeps (mask words; all without).
pub(crate) fn each_row(rows: usize, selected: Option<&[u32]>, mut f: impl FnMut(usize)) {
    match selected {
        Some(kept) => for_each_set(kept, |row| {
            if row < rows {
                f(row)
            }
        }),
        None => (0..rows).for_each(f),
    }
}

/// `f` of each of `rows` rows of `column` that `selected` keeps (mask words; all without), and its
/// integer: `None` of a NULL.
pub(crate) fn each_integer(
    column: WcolColumn<'_>,
    rows: usize,
    selected: Option<&[u32]>,
    mut f: impl FnMut(usize, Option<i64>),
) -> WcolResult<()> {
    let present = column.present();
    let mut give = |row: usize, value: i64| f(row, (present[row] != 0).then_some(value));
    match column {
        WcolColumn::I64 { values, .. } => match values {
            IntValues::I64(values) => each_row(rows, selected, |row| give(row, values[row])),
            IntValues::I32(values) => each_row(rows, selected, |row| give(row, values[row].into())),
            IntValues::Bools(values) => {
                each_row(rows, selected, |row| give(row, values[row].into()))
            }
        },
        WcolColumn::DictId {
            ids, dictionary, ..
        } => {
            let entries = dictionary.as_entries();
            // A NULL row's id may be any.
            each_row(rows, selected, |row| {
                let value = (present[row] != 0).then(|| entries.int(ids[row] as usize));
                f(row, value.flatten())
            })
        }
        WcolColumn::F64 { .. } | WcolColumn::Utf8 { .. } => {
            let id = column.column();
            return Err(format!("column {id} is read as integers, and holds none").into());
        }
    }
    Ok(())
}
