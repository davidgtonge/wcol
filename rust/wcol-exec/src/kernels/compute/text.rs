//! Text computed columns: `CASE WHEN`, compiled once when its scan opens. A dictionary
//! column's rows keep a dictionary: a `CASE` adds its `ELSE` as one more entry and picks each
//! row's id. Plain rows are written, a batch at a time, into buffers that are sized once a
//! batch for the most it can write, so no row grows them.

use std::sync::Arc;

use wcol_data::catalog::CatalogColumn;
use wcol_data::mask::{clear_tail, is_set, words_for};
use wcol_data::{
    utf8_span, DictEntries, DictionaryId, DictionaryValues, Entries, WcolBatch, WcolColumn,
};
use wcol_predicate::Predicate;

use crate::kernels::filter::BatchFilter;

/// `CASE WHEN when THEN ... ELSE otherwise END`: its predicates, the rows on which they all
/// held in the last batch, and its `ELSE`.
struct Case {
    when: BatchFilter,
    mask: Vec<u32>,
    otherwise: Option<Box<[u8]>>,
}

impl Case {
    /// Mark the rows `selected` keeps (all without) on which every predicate holds.
    fn mark(&mut self, batch: &WcolBatch<'_>, selected: Option<&[u32]>) -> Result<(), String> {
        let mask = &mut self.mask[..words_for(batch.row_count)];
        match selected {
            Some(words) => mask.copy_from_slice(&words[..mask.len()]),
            None => mask.fill(u32::MAX),
        }
        clear_tail(mask, batch.row_count);
        self.when.retain(batch, mask)
    }

    fn otherwise(&self) -> &[u8] {
        self.otherwise.as_deref().unwrap_or_default()
    }

    /// Each row's presence where the predicates hold, else whether there is an `ELSE`.
    fn nulls(&self, present: &[u8], out: &mut [u8]) {
        let otherwise = u8::from(self.otherwise.is_some());
        for (row, null) in out.iter_mut().enumerate() {
            *null = if is_set(&self.mask, row) {
                present[row]
            } else {
                otherwise
            };
        }
    }
}

/// A text column: what it computes, and the buffers its rows go to, kept across batches.
pub struct Text {
    case: Case,
    /// Plain rows: a leading 0, then each row's end in `bytes`.
    offsets: Vec<u32>,
    bytes: Vec<u8>,
    /// A `CASE` over a dictionary: each row's id in the dictionary it derives.
    ids: Vec<u32>,
    held: Held,
}

/// How a text column holds the last batch's rows.
enum Held {
    /// In its offsets and bytes.
    Plain,
    /// By its own ids, over `dictionary`, derived from the input dictionary `from` and kept
    /// while the input's batches have it.
    Chosen {
        from: DictionaryId,
        dictionary: DictionaryValues,
    },
}

/// A text column's last batch, as a batch lends it.
pub enum TextView<'a> {
    Plain {
        offsets: &'a [u32],
        bytes: &'a [u8],
    },
    Chosen {
        ids: &'a [u32],
        dictionary: &'a DictionaryValues,
    },
}

impl Text {
    /// `CASE`, its predicates on `catalog`'s columns, over batches of up to `batch_rows` rows.
    pub fn case(
        when: &[Predicate],
        otherwise: Option<&str>,
        catalog: &[CatalogColumn],
        batch_rows: usize,
    ) -> Result<Self, String> {
        let when = BatchFilter::from_predicates(when, catalog)?
            .ok_or("a CASE predicate the batch kernel does not run")?;
        let case = Case {
            when,
            mask: vec![0; words_for(batch_rows)],
            otherwise: otherwise.map(|text| text.as_bytes().into()),
        };
        Ok(Self {
            case,
            offsets: vec![0; batch_rows + 1],
            bytes: Vec::new(),
            ids: vec![0; batch_rows],
            held: Held::Plain,
        })
    }

    /// The last batch's `rows` rows.
    pub fn view(&self, rows: usize) -> TextView<'_> {
        match &self.held {
            Held::Plain => TextView::Plain {
                offsets: &self.offsets[..rows + 1],
                bytes: &self.bytes,
            },
            Held::Chosen { dictionary, .. } => TextView::Chosen {
                ids: &self.ids[..rows],
                dictionary,
            },
        }
    }

    /// Compute `batch`'s rows that `selected` keeps (all without) from `input`, column
    /// `column`'s input, their nulls into `nulls`.
    pub fn compute(
        &mut self,
        column: u32,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> Result<(), String> {
        let rows = batch.row_count;
        let case = &mut self.case;
        case.mark(batch, selected)?;
        match input {
            WcolColumn::DictId {
                ids,
                nulls: present,
                dictionary,
                ..
            } => {
                let from = dictionary.id();
                let entries = dictionary.as_entries();
                if !matches!(self.held, Held::Chosen { from: had, .. } if had == from) {
                    self.held = Held::Plain;
                    let dictionary = DictionaryValues {
                        scope: from.0,
                        column,
                        entries: appended(entries, case.otherwise())?,
                    };
                    self.held = Held::Chosen { from, dictionary };
                }
                // The `ELSE` is the entry after the input's.
                let otherwise = entries.len() as u32;
                for (row, id) in self.ids[..rows].iter_mut().enumerate() {
                    *id = if is_set(&case.mask, row) {
                        ids[row]
                    } else {
                        otherwise
                    };
                }
                case.nulls(present, &mut nulls[..rows]);
                Ok(())
            }
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                nulls: present,
                ..
            } => {
                self.held = Held::Plain;
                let (mask, otherwise) = (&case.mask, case.otherwise());
                let value = |row: usize| match is_set(mask, row) {
                    true => utf8_span(offsets, lengths, bytes, row),
                    false => otherwise,
                };
                let most =
                    sum((0..rows).map(|row| value(row).len())).ok_or("a batch past memory")?;
                write_rows(
                    &mut self.offsets,
                    &mut self.bytes,
                    rows,
                    most,
                    |row, out| {
                        out.extend_from_slice(value(row));
                        Ok(())
                    },
                )?;
                case.nulls(present, &mut nulls[..rows]);
                Ok(())
            }
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => {
                Err(format!("computed column {column} needs text"))
            }
        }
    }
}

fn sum(lens: impl Iterator<Item = usize>) -> Option<usize> {
    lens.into_iter().try_fold(0usize, usize::checked_add)
}

/// Each of `rows` rows' bytes from `write` into `bytes`, its ends after a 0 into `offsets`.
/// Room for `most` is made first: a batch larger than any before takes a new buffer, so its
/// bytes are never copied.
fn write_rows(
    offsets: &mut [u32],
    bytes: &mut Vec<u8>,
    rows: usize,
    most: usize,
    mut write: impl FnMut(usize, &mut Vec<u8>) -> Result<(), String>,
) -> Result<(), String> {
    u32::try_from(most).map_err(|_| "a batch of text past 4 GiB")?;
    bytes.clear();
    if bytes.capacity() < most {
        *bytes = Vec::with_capacity(most);
    }
    offsets[0] = 0;
    for row in 0..rows {
        write(row, bytes)?;
        // At most `most`, which fits a u32.
        offsets[row + 1] = bytes.len() as u32;
    }
    Ok(())
}

/// `entries` and then `otherwise`, as dictionary entries.
fn appended(entries: Entries<'_>, otherwise: &[u8]) -> Result<DictEntries, String> {
    let Entries::Bytes(ends, bytes) = entries else {
        return Err("a CASE of a column that is not text".into());
    };
    let used = ends.last().map_or(0, |&end| end as usize);
    let end = u32::try_from(used + otherwise.len()).map_err(|_| "a dictionary past 4 GiB")?;
    let mut all_ends = Vec::with_capacity(ends.len() + 1);
    all_ends.extend_from_slice(ends);
    all_ends.push(end);
    let mut all = Vec::with_capacity(used + otherwise.len());
    all.extend_from_slice(&bytes[..used]);
    all.extend_from_slice(otherwise);
    Ok(DictEntries::Bytes {
        ends: Arc::new(all_ends),
        bytes: Arc::new(all),
    })
}

#[cfg(test)]
mod tests;
