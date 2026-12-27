//! A text column's 128-bit fingerprint, as two integer columns: a fixed-width stand-in for the
//! text as a group key.

use wcol_data::error::WcolResult;
use wcol_data::mask::for_each_set;
use wcol_data::{DictionaryId, WcolBatch, WcolColumn};

/// A text column's fingerprints, a batch's rows: each row's low half, its own column, and
/// its high half, which the column after it lends ([`super::Kind::FingerprintHigh`]). So a
/// row's text is hashed once for both.
pub(super) struct Fingerprints {
    pub(super) low: Vec<i64>,
    pub(super) high: Vec<i64>,
    /// Each entry's halves of the last dictionary, `from`: an entry is hashed once.
    entries: Vec<(i64, i64)>,
    from: Option<DictionaryId>,
}

/// The halves of `text`'s fingerprint, low then high.
#[inline]
fn halves(text: &[u8]) -> (i64, i64) {
    let print = wcol_aggregate::fingerprint(text);
    (print as u64 as i64, (print >> 64) as u64 as i64)
}

impl Fingerprints {
    pub(super) fn new(batch_rows: usize) -> Self {
        Self {
            low: vec![0; batch_rows],
            high: vec![0; batch_rows],
            entries: Vec::new(),
            from: None,
        }
    }

    /// The halves of each row that `selected` keeps (all without): a row it drops is not
    /// hashed, and holds whatever the last batch left. A row whose span lies outside its
    /// bytes, as one the scanner left unset may, takes those of no bytes.
    pub(super) fn compute(
        &mut self,
        id: u32,
        input: WcolColumn<'_>,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        match input {
            WcolColumn::Utf8 {
                offsets,
                lengths,
                bytes,
                nulls: present,
                ..
            } => {
                let span = |row: usize| match lengths {
                    Some(lengths) => {
                        let rest = bytes.get(*offsets.get(row)? as usize..)?;
                        rest.get(..*lengths.get(row)? as usize)
                    }
                    None => bytes.get(*offsets.get(row)? as usize..*offsets.get(row + 1)? as usize),
                };
                let (low, high) = (&mut self.low[..rows], &mut self.high[..rows]);
                let mut hash =
                    |row: usize| (low[row], high[row]) = halves(span(row).unwrap_or(&[]));
                match selected {
                    Some(kept) => for_each_set(kept, |row| {
                        if row < rows {
                            hash(row)
                        }
                    }),
                    None => (0..rows).for_each(hash),
                }
                nulls[..rows].copy_from_slice(&present[..rows]);
                Ok(())
            }
            WcolColumn::DictId {
                column,
                ids,
                nulls: present,
                dictionary,
            } => {
                let from = Some(batch.dictionary_id(column, dictionary));
                if self.from != from {
                    let entries = dictionary.as_entries();
                    self.entries.clear();
                    for at in 0..entries.len() {
                        let text = entries.bytes(at).ok_or("a text dictionary entry")?;
                        self.entries.push(halves(text));
                    }
                    self.from = from;
                }
                // A NULL row's id may be any. Each row is a lookup, so dropped rows take one too.
                let out = self.low[..rows].iter_mut().zip(&mut self.high[..rows]);
                out.zip(ids).for_each(|((low, high), &entry)| {
                    (*low, *high) = (self.entries.get(entry as usize).copied()).unwrap_or((0, 0));
                });
                nulls[..rows].copy_from_slice(&present[..rows]);
                Ok(())
            }
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => {
                Err(format!("computed column {id} needs text").into())
            }
        }
    }
}
