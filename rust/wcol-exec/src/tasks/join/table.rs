//! A join task's build table: the build side's rows, held in one batch, and a chained hash table
//! over their key. The rows are plain, but for texts of few values that only the output reads,
//! which are ids of them ([`with_text_ids`]). Each row's key ([`Keys`]) and its aggregate key hash
//! (the exchange's, so a row is in the table of the partition it was sent to) are kept beside a
//! link to the row before it in its bucket. A probe walks its bucket's chain and emits every row
//! of an equal key: a key of several build rows is no special case. After the build rows the table
//! holds one row NULL in every column, in no chain: the build columns of a probe row with no match.
//! It keeps which rows a pair has matched, for a join that keeps build rows of no
//! match to send those once every probe row is joined.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{DictEntries, OwnedColumn, OwnedData, OwnedWcolBatch, WcolBatch, WcolColumn};

use super::program::{KeyPair, Renamed};
use crate::tasks::output::combine::RowHashes;

/// The end of a chain.
const NONE: u32 = u32::MAX;

/// Rows hashed at once.
const HASH_ROWS: usize = 4096;

/// What the table holds a build row by besides its columns and its key's parts: its key's end,
/// hash and chain link, up to two bucket heads, and whether it may match and a pair matched it.
pub(crate) const TABLE_ROW_BYTES: usize = size_of::<usize>()
    + size_of::<u64>()
    + 2 * size_of::<u32>()
    + size_of::<u32>()
    + 2 * size_of::<bool>();

/// What a key holds of each part besides a text's bytes: its NULL flag, and an integer or a
/// text's length.
pub(crate) const KEY_PART_BYTES: usize = 1 + size_of::<i64>();

pub(crate) struct BuildTable {
    rows: OwnedWcolBatch,
    keys: Keys,
    hashes: Vec<u64>,
    /// Each row's link to the row before it in its bucket.
    next: Vec<u32>,
    /// Each bucket's last row, by its hash's low bits.
    heads: Vec<u32>,
    /// Whether a pair has matched each row: any probe batch's may.
    pub(crate) matched: Vec<bool>,
    /// The rows before it are matched, or taken as rows of no match ([`Self::take_unmatched`]).
    taken: usize,
}

/// A table numbers its rows in `u32`, with [`NONE`] for no row. More rows than that are valid
/// data past a limit of WCOL's, so refused, not a bug.
pub(super) fn check_rows(n: usize) -> WcolResult<()> {
    match u32::try_from(n) {
        Ok(n) if n < NONE => Ok(()),
        _ => Err(WcolError::new(
            ErrorClass::Refused,
            "a join task's build rows past a u32's count",
        )),
    }
}

impl BuildTable {
    /// The table of `rows` by their columns of `key`'s build side, plain, the last of them the
    /// NULL row; a row that matches nothing ([`Keys::present`]) has no place in a chain.
    /// `hashes` hashes those columns.
    pub(crate) fn new(
        rows: OwnedWcolBatch,
        key: &[KeyPair],
        hashes: &mut RowHashes,
    ) -> WcolResult<Self> {
        let n = rows.row_count();
        check_rows(n)?;
        // Each kept row's hash, a part at a time so that the hasher's buffer stays small, and
        // no more at once than the table's own vectors.
        let (keys, row_hashes) = {
            let mut views = Vec::new();
            let view = rows.view_with(&mut views);
            let mut keys = Keys::new(&view, key.iter().map(|pair| (pair.build, pair.null_safe)))?;
            // The NULL row pairs with probe rows of no match, never by its key.
            keys.present[n - 1] = false;
            let present = &keys.present;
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
            (keys, row_hashes)
        };
        let mut heads = vec![NONE; n.next_power_of_two()];
        let mut next = vec![NONE; n];
        let mask = heads.len() - 1;
        for (row, &hash) in row_hashes.iter().enumerate() {
            if keys.present[row] {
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
            matched: vec![false; n],
            taken: 0,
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

    /// The next rows no pair matched, at most `most` and as many as [`fitting`] says, each taken
    /// once; none once all are.
    pub(crate) fn take_unmatched(&mut self, most: usize) -> Vec<usize> {
        let rows = self.taken..self.null_row();
        let unmatched = rows.filter(|&row| !self.matched[row]);
        let mut found: Vec<usize> = unmatched.take(most).collect();
        let mut views = Vec::new();
        found.truncate(fitting(&[(&self.rows.view_with(&mut views), &found)]));
        self.taken = found.last().map_or(self.null_row(), |last| last + 1);
        found
    }

    /// The first build row at or before chain position `at` whose key is `key`, its hash
    /// `hash`, and the position after it; start a chain with [`Self::start`].
    pub(crate) fn next_match(&self, mut at: u32, hash: u64, key: &[u8]) -> Option<(u32, u32)> {
        while at != NONE {
            let row = at as usize;
            at = self.next[row];
            if self.hashes[row] == hash && self.keys.get(row) == key {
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

/// The most distinct texts a build column may have to be held as ids of them, and the most bytes
/// of them. Finding them takes less than [`JOINED_TEXT_BYTES`], the task's room for a joined
/// batch's text, which it has none of yet; the ids, 4 bytes a build row, take the room of the
/// batches the rows were copied from, so those must be dropped first. A column that has more is
/// soon given up.
const MOST_ENTRIES: usize = 1 << 13;
const MOST_ENTRY_BYTES: usize = 256 << 10;

/// `rows` with its text `columns` as ids of their distinct texts, those that have few. A joined
/// row then copies an id, and what writes it need not find the repeats again. All of the task's
/// rows must be joined with this one table: its dictionaries are then a column's in every scope.
pub(super) fn with_text_ids(rows: OwnedWcolBatch, columns: &[u32]) -> WcolResult<OwnedWcolBatch> {
    let count = rows.row_count();
    let coded = rows.into_columns().into_iter().map(|column| {
        let coded = (columns.contains(&column.column))
            .then(|| text_ids(&column))
            .flatten();
        match coded {
            Some((ids, dict)) => OwnedColumn::dict_id(column.column, ids, column.present, dict),
            None => column,
        }
    });
    OwnedWcolBatch::of_rows(count, coded.collect())
}

/// Each row's id among the distinct texts of `column`, in the order they come, and those; none
/// for a column of no text or of too many.
fn text_ids(column: &OwnedColumn) -> Option<(Vec<u32>, DictEntries)> {
    let OwnedData::Utf8 { offsets, bytes } = &column.data else {
        return None;
    };
    let mut ids = Vec::with_capacity(column.present.len());
    let (mut ends, mut entries) = (Vec::new(), Vec::new());
    let mut found: FxHashMap<&[u8], u32> = FxHashMap::default();
    for (span, &present) in offsets.windows(2).zip(&column.present) {
        if present == 0 {
            ids.push(0);
            continue;
        }
        let text = &bytes[span[0] as usize..span[1] as usize];
        let new = ends.len() as u32;
        let id = *found.entry(text).or_insert(new);
        if id == new {
            if ends.len() == MOST_ENTRIES || entries.len() + text.len() > MOST_ENTRY_BYTES {
                return None;
            }
            entries.extend_from_slice(text);
            ends.push(entries.len() as u32);
        }
        ids.push(id);
    }
    // A Parquet dictionary has an entry at least.
    (!ends.is_empty()).then(|| {
        entries.shrink_to_fit();
        let (ends, bytes) = (Arc::new(ends), Arc::new(entries));
        (ids, DictEntries::Bytes { ends, bytes })
    })
}

/// A batch of no rows of the build side's `columns`, typed by `catalog`, as its rows would be
/// held plain: for a table no build row reached, which still has its NULL row.
pub(crate) fn no_rows(
    columns: &[Renamed],
    catalog: &[CatalogColumn],
) -> WcolResult<OwnedWcolBatch> {
    let empty = |&Renamed { to, .. }: &Renamed| match catalog.get(to as usize) {
        Some(column) if column.kind() == ColumnKind::Text => {
            OwnedColumn::utf8(to, vec![0], Vec::new(), Vec::new())
        }
        Some(column) if column.physical.is_float() => OwnedColumn::f64(to, Vec::new(), Vec::new()),
        _ => OwnedColumn::i64(to, Vec::new(), Vec::new()),
    };
    OwnedWcolBatch::of_columns(columns.iter().map(empty).collect())
}

/// What a table of `rows` build rows holds besides them, by a key of `parts` parts whose text is
/// `text` bytes ([`key_text`]).
pub(crate) fn table_bytes(rows: usize, parts: usize, text: usize) -> usize {
    let row = TABLE_ROW_BYTES.saturating_add(parts.saturating_mul(KEY_PART_BYTES));
    rows.saturating_mul(row).saturating_add(text)
}

/// The text of `rows`' columns of `key`'s build side.
pub(crate) fn key_text(rows: &OwnedWcolBatch, key: &[KeyPair]) -> usize {
    let mut views = Vec::new();
    let view = rows.view_with(&mut views);
    (key.iter())
        .map(|pair| column_text(&view, pair.build))
        .sum()
}

/// The text of `view`'s column `id`, none if it is not a text column.
fn column_text(view: &WcolBatch<'_>, id: u32) -> usize {
    match view.columns.iter().find(|column| column.column() == id) {
        Some(column @ WcolColumn::Utf8 { .. }) => {
            (0..view.row_count).map(|row| column.text(row).len()).sum()
        }
        _ => 0,
    }
}

/// The text a batch of joined rows holds at most, but for one row longer than it. A row is copied
/// for each one it is joined to, so a long text in one would else be copied as many times as a
/// batch has rows.
pub(crate) const JOINED_TEXT_BYTES: usize = 1 << 20;

/// How many joined rows, from the first, go in one batch: as many as [`JOINED_TEXT_BYTES`] holds
/// the text of, and at least one, so that a join goes on. `sides` are each side's rows and which
/// of them are joined, in order. A dictionary's entries count as if copied, as a row stream may.
pub(crate) fn fitting(sides: &[(&WcolBatch<'_>, &[usize])]) -> usize {
    let columns = || {
        (sides.iter())
            .flat_map(|&(view, rows)| view.columns.iter().map(move |column| (column, rows)))
    };
    let joined = sides.first().map_or(0, |(_, rows)| rows.len());
    let all = columns().map(|(column, rows)| column.text_len(rows));
    if all.sum::<u64>() <= JOINED_TEXT_BYTES as u64 {
        return joined;
    }
    let mut held = 0;
    let fits = (0..joined).take_while(|&at| {
        let row = columns().map(|(column, rows)| column.text(rows[at]).len());
        held += row.sum::<usize>();
        held <= JOINED_TEXT_BYTES
    });
    fits.count().max(1)
}

/// Whether `column` is NULL in `row`.
fn is_null(column: &WcolColumn<'_>, row: usize) -> bool {
    (column.present().get(row)).is_some_and(|&present| present == 0)
}

/// `rows`' rows that may match by `key`'s build side, and those that match nothing.
pub(super) fn parted_by_match(rows: &WcolBatch<'_>, key: &[KeyPair]) -> (Vec<usize>, Vec<usize>) {
    // Of the columns that have a NULL, which most batches have none of. The least byte is found
    // many rows at a time, and tells it for far less than a look at each row.
    let with_nulls: Vec<&[u8]> = (key.iter())
        .filter(|pair| !pair.null_safe)
        .filter_map(|pair| rows.columns.iter().find(|c| c.column() == pair.build))
        .map(WcolColumn::present)
        .filter(|present| present.iter().copied().min() == Some(0))
        .collect();
    let all = 0..rows.row_count;
    if with_nulls.is_empty() {
        return (all.collect(), Vec::new());
    }
    all.partition(|&row| {
        with_nulls
            .iter()
            .all(|present| present.get(row) != Some(&0))
    })
}

/// Each row's key of some columns, written so that two rows' keys are equal exactly when their
/// bytes are: for each part, whether it is NULL, then an integer's 8 bytes, or a text's length
/// and bytes.
pub(crate) struct Keys {
    bytes: Vec<u8>,
    /// Each row's key's end in `bytes`.
    ends: Vec<usize>,
    /// Whether each row may match: NULL in no part compared by `=`.
    pub(crate) present: Vec<bool>,
}

impl Keys {
    /// The keys of `view`'s rows by `parts`, each a column and whether it is compared
    /// NULL-safe; each a plain integer or text column.
    pub(crate) fn new(
        view: &WcolBatch<'_>,
        parts: impl Iterator<Item = (u32, bool)>,
    ) -> WcolResult<Self> {
        let n = view.row_count;
        let columns = parts
            .map(|(key, null_safe)| {
                let column = view.columns.iter().find(|column| column.column() == key);
                match column {
                    Some(column @ (WcolColumn::I64 { .. } | WcolColumn::Utf8 { .. })) => {
                        Ok((column, null_safe))
                    }
                    _ => Err(format!(
                        "a join key, column {key}, of neither integers nor text"
                    )),
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        // Room for all of them at once, as the task's room counts them ([`table_bytes`]).
        let text: usize = (columns.iter())
            .map(|(column, _)| column_text(view, column.column()))
            .sum();
        let mut keys = Self {
            bytes: Vec::with_capacity(n * columns.len() * KEY_PART_BYTES + text),
            ends: Vec::with_capacity(n),
            present: vec![true; n],
        };
        for row in 0..n {
            for &(column, null_safe) in &columns {
                let null = is_null(column, row);
                keys.bytes.push(u8::from(null));
                keys.present[row] &= null_safe || !null;
                match column {
                    WcolColumn::I64 { values, .. } => {
                        let value = if null { 0 } else { values.get(row) };
                        keys.bytes.extend_from_slice(&value.to_le_bytes());
                    }
                    _ => {
                        let text = if null { &[] } else { column.text(row) };
                        keys.bytes
                            .extend_from_slice(&(text.len() as u64).to_le_bytes());
                        keys.bytes.extend_from_slice(text);
                    }
                }
            }
            keys.ends.push(keys.bytes.len());
        }
        Ok(keys)
    }

    /// Row `row`'s key.
    pub(crate) fn get(&self, row: usize) -> &[u8] {
        let start = row.checked_sub(1).map_or(0, |before| self.ends[before]);
        &self.bytes[start..self.ends[row]]
    }
}
