//! A join task's build table: the build side's rows, held plain in one batch, and a chained
//! hash table over their key. Each row's key and its aggregate key hash (the exchange's, so a
//! row is in the table of the partition it was sent to) are kept beside a link to the row
//! before it in its bucket. A probe walks its bucket's chain and emits every row of an equal
//! key: a key of several build rows is no special case. After the build rows the table holds
//! one row NULL in every column, in no chain: the build columns of a probe row with no match.

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::{OwnedWcolBatch, WcolBatch, WcolColumn};

use super::program::Renamed;
use crate::tasks::scan::combine::RowHashes;

/// The end of a chain.
const NONE: u32 = u32::MAX;

/// Rows hashed at once.
const HASH_ROWS: usize = 4096;

/// What the table holds a build row by besides its columns: its key, hash and chain link, and
/// up to two bucket heads.
pub(crate) const TABLE_ROW_BYTES: usize =
    size_of::<i64>() + size_of::<u64>() + 2 * size_of::<u32>() + size_of::<u32>();

pub(crate) struct BuildTable {
    rows: OwnedWcolBatch,
    keys: Vec<i64>,
    hashes: Vec<u64>,
    /// Each row's link to the row before it in its bucket.
    next: Vec<u32>,
    /// Each bucket's last row, by its hash's low bits.
    heads: Vec<u32>,
}

impl BuildTable {
    /// The table of `rows`, plain, by their integer column `key`, and the NULL row after
    /// them; a row whose key is NULL matches nothing, so it has no place in a chain. `hashes`
    /// hashes that column.
    pub(crate) fn new(
        mut rows: OwnedWcolBatch,
        key: u32,
        hashes: &mut RowHashes,
    ) -> Result<Self, String> {
        rows.push_null_row()?;
        let n = rows.row_count();
        let row_limit = u32::try_from(n).ok().filter(|&n| n < NONE);
        row_limit.ok_or("a join task's build rows past a u32's count")?;
        // Each kept row's hash, a part at a time so that the hasher's buffer stays small, and
        // no more at once than the table's own vectors.
        let (keys, present, row_hashes) = {
            let mut views = Vec::new();
            let view = rows.view_with(&mut views);
            let (keys, present) = int_keys(&view, key)?;
            let mut row_hashes = vec![0; n];
            let mut kept = Vec::with_capacity(HASH_ROWS);
            for start in (0..n).step_by(HASH_ROWS) {
                kept.clear();
                let part = (start..n.min(start + HASH_ROWS)).filter(|&row| present[row]);
                kept.extend(part.map(|row| row as u32));
                for (&row, &hash) in kept.iter().zip(hashes.hash(&view, &kept)?) {
                    row_hashes[row as usize] = hash;
                }
            }
            (keys, present, row_hashes)
        };
        let mut heads = vec![NONE; n.next_power_of_two()];
        let mut next = vec![NONE; n];
        let mask = heads.len() - 1;
        for (row, &hash) in row_hashes.iter().enumerate() {
            if present[row] {
                let bucket = hash as usize & mask;
                next[row] = heads[bucket];
                heads[bucket] = row as u32;
            }
        }
        let hashes = row_hashes;
        Ok(Self {
            rows,
            keys,
            hashes,
            next,
            heads,
        })
    }

    /// Its rows: the build side's columns.
    pub(crate) fn rows(&self) -> &OwnedWcolBatch {
        &self.rows
    }

    /// The row NULL in every column, last.
    pub(crate) fn null_row(&self) -> usize {
        self.rows.row_count() - 1
    }

    /// The first build row at or before chain position `at` whose key is `key`, its hash
    /// `hash`, and the position after it; start a chain with [`Self::start`].
    pub(crate) fn next_match(&self, mut at: u32, hash: u64, key: i64) -> Option<(u32, u32)> {
        while at != NONE {
            let row = at as usize;
            at = self.next[row];
            if self.hashes[row] == hash && self.keys[row] == key {
                return Some((row as u32, at));
            }
        }
        None
    }

    /// Where the chain of the bucket of `hash` starts.
    pub(crate) fn start(&self, hash: u64) -> u32 {
        self.heads[hash as usize & (self.heads.len() - 1)]
    }
}

/// A batch of no rows of the build side's `columns`, typed by `catalog`, as its rows would be
/// held plain: for a table no build row reached, which still has its NULL row.
pub(crate) fn no_rows(columns: &[Renamed], catalog: &[CatalogColumn]) -> OwnedWcolBatch {
    let mut rows = OwnedWcolBatch::empty();
    for &Renamed { to, .. } in columns {
        match catalog.get(to as usize) {
            Some(column) if column.kind == ColumnKind::Text => {
                rows.push_utf8_column(to, vec![0], Vec::new(), Vec::new())
            }
            Some(column) if matches!(column.physical, 4 | 5) => {
                rows.push_f64_column(to, Vec::new(), Vec::new())
            }
            _ => rows.push_i64_column(to, Vec::new(), Vec::new()),
        }
    }
    rows
}

/// What a table of `rows` build rows holds besides their columns.
pub(crate) fn table_bytes(rows: usize) -> usize {
    rows.saturating_mul(TABLE_ROW_BYTES)
}

/// Each row's value of integer column `key` in `view`, and whether it is not NULL.
pub(crate) fn int_keys(view: &WcolBatch<'_>, key: u32) -> Result<(Vec<i64>, Vec<bool>), String> {
    let column = (view.columns.iter()).find(|column| column.column() == key);
    let Some(&WcolColumn::I64 { values, nulls, .. }) = column else {
        return Err(format!("a join key, column {key}, that is not integers"));
    };
    let keys = (0..view.row_count).map(|row| values.get(row)).collect();
    let present = (0..view.row_count)
        .map(|row| nulls.get(row).is_none_or(|&present| present != 0))
        .collect();
    Ok((keys, present))
}
