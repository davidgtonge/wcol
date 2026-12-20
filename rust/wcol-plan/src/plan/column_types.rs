//! Which columns WCOL reads as their files mean them: flat columns, of a logical type it
//! honours. A query reading any other is refused as it is planned, before the footer can answer
//! it or a scan decode it.

use wcol_data::catalog::Logical;
use wcol_parquet::footer_plan::{Leaf, Plan};
use wcol_parquet::physical_type::{BYTE_ARRAY, INT32, INT64};

use crate::plan::physical_plan::int_range;
use crate::plan::refusal::{Refusal, Unread};

/// Refuse a query reading `columns` of `objects`, one table's, unless WCOL reads each as its
/// files mean it. Columns past the leaves (row ids, computed columns) are WCOL's own.
pub(crate) fn check_read(columns: &[u32], objects: &[(&str, &Plan)]) -> Result<(), Refusal> {
    let Some((_, footer)) = objects.first() else {
        return Ok(());
    };
    for &column in columns {
        let Some(leaf) = footer.leaves.get(column as usize) else {
            continue;
        };
        if let Some(why) = unread(leaf, || below_sign_bit(objects, column)) {
            let name = leaf.name.clone();
            return Err(Refusal::Column { name, why });
        }
    }
    Ok(())
}

/// Why WCOL does not read `leaf` as its file means it, if it does not. `fits` says whether its
/// values lie below its physical type's sign bit; it is asked only of an unsigned integer as
/// wide as its physical type.
fn unread(leaf: &Leaf, fits: impl FnOnce() -> bool) -> Option<Unread> {
    if !leaf.is_flat() {
        return Some(Unread::Nested);
    }
    let physical = leaf.physical;
    let width = match physical {
        INT32 => 32,
        INT64 => 64,
        _ => 0,
    };
    match leaf.logical {
        Logical::None => None,
        Logical::String | Logical::Enum | Logical::Json if physical == BYTE_ARRAY => None,
        // As wide as its physical type, or narrower in an INT32. A narrower unsigned integer
        // never reaches the sign bit; a full-width one does from 2^(bits - 1).
        Logical::Integer { bits, signed }
            if bits == width || (width == 32 && matches!(bits, 8 | 16)) =>
        {
            (!signed && bits == width && !fits()).then_some(Unread::Unsigned { bits })
        }
        logical => Some(Unread::Type { logical, physical }),
    }
}

/// Whether every value of `column` lies below its physical type's sign bit, by its chunks'
/// statistics: each chunk holds no value, or its least is not negative. Sound in either order a
/// writer keeps them: ordered unsigned, a chunk reaching the sign bit has a greatest value that
/// reads negative, so below its least, and [`int_range`] drops the pair; ordered signed, its
/// least reads negative.
fn below_sign_bit(objects: &[(&str, &Plan)], column: u32) -> bool {
    objects.iter().all(|(_, footer)| {
        let empty = |row_group: u32, nulls: Option<u64>| {
            nulls.is_some() && footer.row_groups.get(row_group as usize).copied() == nulls
        };
        footer
            .chunks
            .iter()
            .filter(|chunk| chunk.leaf == column)
            .all(|chunk| {
                empty(chunk.row_group, chunk.null_count)
                    || int_range(chunk.min_i64, chunk.max_i64).is_some_and(|(min, _)| min >= 0)
            })
    })
}

#[cfg(test)]
mod tests;
