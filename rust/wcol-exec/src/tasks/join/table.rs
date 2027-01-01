//! A join task's build table: the build side's rows, held in one batch, and the chains that find
//! them by their key ([`Keys`], [`Chains`]). The rows are plain, but for texts of few values that
//! only the output reads, which are ids of them ([`with_text_ids`]). A probe walks its key's chain
//! and emits every row of an equal key: a key of several build rows is no special case. After the
//! build rows the table holds one row NULL in every column, in no chain: the build columns of a
//! probe row with no match. It keeps which rows a pair has matched, for a join that keeps build
//! rows of no match to send those once every probe row is joined.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{DictEntries, OwnedColumn, OwnedData, OwnedWcolBatch, WcolBatch, WcolColumn};

use super::chains::{self, Chains, Starts};
use super::keys::Keys;
use super::program::{KeyPair, Renamed};
use crate::tasks::output::combine::RowHashes;

/// What the table holds a build row by besides its columns and its key ([`Keys::bytes_for`]): its
/// chain, and whether a pair matched it.
const TABLE_ROW_BYTES: usize = chains::ROW_BYTES + size_of::<bool>();

pub(crate) struct BuildTable {
    rows: OwnedWcolBatch,
    keys: Keys,
    chains: Chains,
    /// Whether a pair has matched each row: any probe batch's may.
    pub(crate) matched: Vec<bool>,
    /// The rows before it are matched, or taken as rows of no match ([`Self::take_unmatched`]).
    taken: usize,
}

/// A build row of a probe row's key, and where the rest of its chain starts.
pub(crate) struct Match {
    pub(crate) row: usize,
    pub(crate) rest: Option<u32>,
}

/// A table numbers no more rows than its chains do. More than that are valid data past a limit of
/// WCOL's, so refused, not a bug.
pub(super) fn check_rows(n: usize) -> WcolResult<()> {
    match n <= chains::MOST_ROWS {
        true => Ok(()),
        false => Err(WcolError::new(
            ErrorClass::Refused,
            "a join task's build rows past an i32's count",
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
        let mut keys = {
            let mut views = Vec::new();
            let view = rows.view_with(&mut views);
            Keys::new(&view, build_parts(key), hashes)?
        };
        // The NULL row pairs with probe rows of no match, never by its key.
        keys.present[n - 1] = false;
        Ok(Self {
            chains: Chains::new(&keys.words, &keys.present),
            rows,
            keys,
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

    /// Where the chains of `probe`'s rows start, those that may match.
    pub(crate) fn starts(&self, probe: &Keys) -> Starts {
        self.chains.starts(&probe.words, &probe.present)
    }

    /// The first build row from `row` on along its chain whose key is that of `probe`'s row
    /// `probe_row`.
    #[inline]
    pub(crate) fn next_match(&self, row: u32, probe: &Keys, probe_row: usize) -> Option<Match> {
        let mut at = Some(row);
        while let Some(row) = at {
            at = self.chains.before(row);
            let row = row as usize;
            if self.keys.same(row, probe, probe_row) {
                return Some(Match { row, rest: at });
            }
        }
        None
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

/// What a table of `chunks`' rows holds besides them, by `key`.
pub(crate) fn table_bytes(chunks: &[OwnedWcolBatch], key: &[KeyPair]) -> WcolResult<usize> {
    let rows = 1 + chunks.iter().map(OwnedWcolBatch::row_count).sum::<usize>();
    let keys = chunks.iter().try_fold(0usize, |keys, chunk| {
        let mut views = Vec::new();
        let view = chunk.view_with(&mut views);
        WcolResult::Ok(keys.saturating_add(Keys::bytes_for(&view, build_parts(key))?))
    })?;
    Ok(rows.saturating_mul(TABLE_ROW_BYTES).saturating_add(keys))
}

/// `key`'s build side: each column, and whether it is compared NULL-safe.
fn build_parts(key: &[KeyPair]) -> impl Iterator<Item = (u32, bool)> + '_ {
    key.iter().map(|pair| (pair.build, pair.null_safe))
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
