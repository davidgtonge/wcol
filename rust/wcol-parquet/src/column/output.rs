//! One column's rows in the batch being built: its values or dictionary ids, and which rows
//! are NULL.

use crate::alloc::zeroed;
use crate::encoding::Physical;
use crate::Error;
use wcol_data::{DictRef, Entries, FloatVec, IntVec, WcolColumn};

/// One column's rows in the batch being built, from the front: its values or its dictionary
/// ids, as its mode says.
pub struct Output {
    pub(super) present: Vec<u8>,
    pub(super) mode: Mode,
    pub(super) values: Values,
    /// Each row's dictionary id, in ids mode; a NULL row's is not read. Empty without
    /// [`IdRoom::Rows`].
    pub(super) ids: Vec<u32>,
    pub(super) rows: usize,
    /// How many of its first rows were passed over ([`Self::pass`]) rather than read: NULL in
    /// every mode, as only `present` says so, and the first read after them still chooses the
    /// batch's mode.
    passed: usize,
}

/// Whether a batch's rows are read as their values or as dictionary ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    Values,
    Ids,
}

/// An output's room for dictionary ids: as many as its rows when the footer says its column's
/// pages may hold them, else none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdRoom {
    None,
    Rows,
}

/// A batch column's values, in values mode: numbers at their physical width, and byte arrays
/// as offsets. A NULL row's value is not read: rows read hold zero or an empty byte array
/// there, rows passed over ([`Output::pass`]) whatever was left.
pub(super) enum Values {
    /// Booleans, INT32 and INT64.
    Ints(IntVec),
    /// FLOAT and DOUBLE.
    Floats(FloatVec),
    Bytes {
        /// Packed: row `r` is `strings[offsets[r]..offsets[r + 1]]`.
        /// Lent: `offsets[r]` is the start in the pinned page and `lengths[r]` is the size.
        offsets: Vec<u32>,
        /// Lent rows' sizes: not read of packed rows.
        lengths: Vec<u32>,
        layout: Layout,
    },
}

/// Where a batch's byte arrays are. One room of offsets and lengths serves both, allocated
/// when the scanner is built: a batch changes its layout without allocating.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Layout {
    /// In the column's string region, of which `used` bytes are taken.
    Packed { used: usize },
    /// In the current page, where the page holds them: nothing is copied.
    Lent,
}

impl Layout {
    /// Where the batch's next rows go, `fresh` when they are its first, from a page that `lends`
    /// its values or not. A page that lends gives a batch its first rows, or more rows lent; any
    /// other packs. Lent rows hold none of the string region, so packing after them begins at
    /// its start.
    pub fn next(self, lends: bool, fresh: bool) -> Self {
        match self {
            _ if lends && (self == Self::Lent || fresh) => Self::Lent,
            Self::Lent => Self::Packed { used: 0 },
            Self::Packed { .. } => self,
        }
    }
}

impl Output {
    /// Room for `rows` rows of a column of `physical` type, and for their dictionary ids as
    /// `ids` says. Byte arrays' values go in the column's string region, which is not the
    /// output's.
    pub fn new(physical: Physical, rows: usize, ids: IdRoom) -> Result<Self, Error> {
        let values = match physical {
            Physical::Boolean => Values::Ints(IntVec::Bools(zeroed(rows)?)),
            Physical::Int32 => Values::Ints(IntVec::I32(zeroed(rows)?)),
            Physical::Int64 => Values::Ints(IntVec::I64(zeroed(rows)?)),
            Physical::Float => Values::Floats(FloatVec::F32(zeroed(rows)?)),
            Physical::Double => Values::Floats(FloatVec::F64(zeroed(rows)?)),
            Physical::ByteArray | Physical::FixedLenByteArray(_) => Values::Bytes {
                offsets: zeroed(rows.saturating_add(1))?,
                lengths: zeroed(rows)?,
                layout: Layout::Packed { used: 0 },
            },
        };
        Ok(Self {
            present: zeroed(rows)?,
            mode: Mode::Values,
            values,
            ids: zeroed(id_rows(rows, ids))?,
            rows: 0,
            passed: 0,
        })
    }

    /// What [`Self::new`] allocates.
    pub fn bytes_for(physical: Physical, rows: usize, ids: IdRoom) -> usize {
        let values = match physical {
            // A value a row, at its physical width; a boolean a byte.
            Physical::Boolean => rows,
            Physical::Int32 | Physical::Float => rows.saturating_mul(4),
            Physical::Int64 | Physical::Double => rows.saturating_mul(8),
            // An offset a row, and the leading 0.
            Physical::ByteArray | Physical::FixedLenByteArray(_) => rows
                .saturating_add(1)
                .saturating_add(rows)
                .saturating_mul(size_of::<u32>()),
        };
        let ids = id_rows(rows, ids).saturating_mul(size_of::<u32>());
        rows.saturating_add(values).saturating_add(ids)
    }

    /// Bytes of this column's string region its packed values take.
    pub fn packed_bytes(&self) -> usize {
        match self.values {
            Values::Bytes {
                layout: Layout::Packed { used },
                ..
            } => used,
            _ => 0,
        }
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Whether each row is present (1) or NULL (0).
    pub fn present(&self) -> &[u8] {
        &self.present[..self.rows]
    }

    /// Its first `rows` rows, as catalog column `column`: their values, given `strings`, the
    /// column's string region, or their dictionary ids, given `dictionary`, the column's.
    ///
    /// Panics if `rows` is more than [`Self::rows`], whose buffers past them hold an earlier
    /// batch's rows, or if the rows are ids and there is no dictionary.
    pub fn view<'a>(
        &'a self,
        column: u32,
        rows: usize,
        strings: &'a [u8],
        page: Option<&'a [u8]>,
        dictionary: Option<DictRef<'a>>,
    ) -> WcolColumn<'a> {
        assert!(rows <= self.rows, "{rows} rows of {}", self.rows);
        let present = &self.present[..rows];
        match (self.mode, &self.values) {
            (Mode::Ids, _) => WcolColumn::DictId {
                column,
                ids: &self.ids[..rows],
                present,
                dictionary: dictionary.expect("ids index a dictionary"),
            },
            (Mode::Values, Values::Ints(v)) => WcolColumn::I64 {
                column,
                values: v.view().slice(0..rows),
                present,
            },
            (Mode::Values, Values::Floats(v)) => WcolColumn::F64 {
                column,
                values: v.view().slice(0..rows),
                present,
            },
            (
                Mode::Values,
                Values::Bytes {
                    offsets,
                    lengths,
                    layout,
                },
            ) => match layout {
                Layout::Lent => WcolColumn::Utf8 {
                    column,
                    offsets: &offsets[..rows],
                    lengths: Some(&lengths[..rows]),
                    bytes: page.unwrap_or(&[]),
                    present,
                },
                Layout::Packed { .. } => WcolColumn::Utf8 {
                    column,
                    offsets: &offsets[..=rows],
                    lengths: None,
                    bytes: &strings[..offsets[rows] as usize],
                    present,
                },
            },
        }
    }

    /// Whether no row of its batch has been read: rows read fix the batch's mode; rows only
    /// passed over do not.
    pub(super) fn unread(&self) -> bool {
        self.rows == self.passed
    }

    pub(super) fn is_lent_bytes(&self) -> bool {
        matches!(
            (&self.mode, &self.values),
            (
                Mode::Values,
                Values::Bytes {
                    layout: Layout::Lent,
                    ..
                }
            )
        )
    }

    /// Whether it has room for dictionary ids.
    pub(super) fn holds_ids(&self) -> bool {
        !self.ids.is_empty()
    }

    /// Bytes its rows' dictionary ids take.
    pub(super) fn id_bytes(&self) -> usize {
        self.present.len().saturating_mul(size_of::<u32>())
    }

    /// Make room for dictionary ids: [`IdRoom::Rows`], for one made with none.
    pub(crate) fn hold_ids(&mut self) -> Result<(), Error> {
        if !self.holds_ids() {
            self.ids = zeroed(self.present.len())?;
        }
        Ok(())
    }

    /// Whether its rows are byte arrays, which a batch may stop short of the rows asked for.
    pub fn holds_bytes(&self) -> bool {
        matches!(self.values, Values::Bytes { .. })
    }

    /// Add `n` rows that its batch's selection dropped, unread: NULL, which only `present`
    /// says. Their ids, numbers and byte arrays' lengths and lent starts keep whatever they
    /// held, as no reader takes a dropped row's value; a packed byte array's end at `used`, as
    /// the view, the next row read and `keep_from` take their offsets. A column whose pages
    /// have given no row yet has no dictionary, so passed rows begin in values.
    pub(super) fn pass(&mut self, n: usize) {
        let (from, to) = (self.rows, self.rows + n);
        if self.passed == from {
            self.passed = to;
            if from == 0 {
                self.mode = Mode::Values;
            }
        }
        self.present[from..to].fill(0);
        if let Values::Bytes {
            offsets,
            layout: Layout::Packed { used },
            ..
        } = &mut self.values
        {
            offsets[from..=to].fill(*used as u32);
        }
        #[cfg(debug_assertions)]
        self.scribble(from..to);
        self.rows = to;
    }

    /// Debug builds: garbage over what [`Self::pass`] leaves, so that a test fails if a reader
    /// relies on a dropped row's value. Ids lie past any dictionary, numbers at their
    /// extremes, booleans are neither 0 nor 1, floats NaN or the largest, and byte arrays'
    /// lengths and lent starts past any page.
    #[cfg(debug_assertions)]
    fn scribble(&mut self, rows: std::ops::Range<usize>) {
        fn alternate<T: Copy>(slots: &mut [T], rows: std::ops::Range<usize>, even: T, odd: T) {
            for (r, slot) in rows.clone().zip(&mut slots[rows]) {
                *slot = if r % 2 == 0 { even } else { odd };
            }
        }
        if let Some(ids) = self.ids.get_mut(rows.clone()) {
            for (r, id) in rows.clone().zip(ids) {
                *id = u32::MAX - r as u32 % 1024;
            }
        }
        match &mut self.values {
            Values::Ints(IntVec::I64(v)) => alternate(v, rows, i64::MAX, i64::MIN),
            Values::Ints(IntVec::I32(v)) => alternate(v, rows, i32::MAX, i32::MIN),
            Values::Ints(IntVec::Bools(v)) => v[rows].fill(0xA5),
            Values::Floats(FloatVec::F64(v)) => alternate(v, rows, f64::NAN, f64::MAX),
            Values::Floats(FloatVec::F32(v)) => alternate(v, rows, f32::NAN, f32::MAX),
            Values::Bytes {
                offsets,
                lengths,
                layout,
            } => {
                lengths[rows.clone()].fill(u32::MAX);
                if *layout == Layout::Lent {
                    offsets[rows].fill(u32::MAX);
                }
            }
        }
    }

    /// Start the next batch with the rows from `row` on, moved to the front: the rows a column
    /// read past the end of a batch that byte arrays cut short, their values moved to the
    /// front of `strings`, the column's string region. `row` is at most [`Self::rows`]; at it,
    /// the output is emptied.
    pub fn keep_from(&mut self, row: usize, strings: &mut [u8]) {
        let (rows, kept) = (self.rows, self.rows - row);
        // A batch ends short only after a row its cutting column read, at or after the first
        // row every column filled before it read: no column's leading rows passed over reach
        // the rows kept. Rows passed over between runs may: their bits are 0, so none is read.
        debug_assert!(
            self.passed <= row,
            "{} rows passed over, kept from {row}",
            self.passed
        );
        self.passed = 0;
        self.present.copy_within(row..rows, 0);
        match (self.mode, &mut self.values) {
            (Mode::Ids, _) => self.ids.copy_within(row..rows, 0),
            (Mode::Values, Values::Ints(v)) => v.copy_within(row..rows, 0),
            (Mode::Values, Values::Floats(v)) => v.copy_within(row..rows, 0),
            (
                Mode::Values,
                Values::Bytes {
                    offsets,
                    lengths,
                    layout,
                },
            ) => match layout {
                Layout::Lent => {
                    // Every lent row is on the current page, which stays pinned until the
                    // output is empty: rows past the batch keep their starts in that page.
                    offsets.copy_within(row..rows, 0);
                    lengths.copy_within(row..rows, 0);
                    if kept == 0 {
                        // Packed offsets start at 0; a lent start would be read as one.
                        *layout = Layout::Packed { used: 0 };
                        offsets[0] = 0;
                    }
                }
                Layout::Packed { used } => {
                    let base = offsets[row];
                    for offset in &mut offsets[row..=rows] {
                        *offset -= base;
                    }
                    offsets.copy_within(row..=rows, 0);
                    lengths.copy_within(row..rows, 0);
                    strings.copy_within(base as usize..*used, 0);
                    *used -= base as usize;
                }
            },
        }
        self.rows = kept;
    }
}

fn id_rows(rows: usize, ids: IdRoom) -> usize {
    match ids {
        IdRoom::None => 0,
        IdRoom::Rows => rows,
    }
}

/// Bytes `rows` rows of `values` take if they are numbers, at their width; none for byte arrays.
pub(super) fn number_bytes(values: &Values, rows: usize) -> u64 {
    let width = match values {
        Values::Ints(IntVec::I64(_)) | Values::Floats(FloatVec::F64(_)) => 8,
        Values::Ints(IntVec::I32(_)) | Values::Floats(FloatVec::F32(_)) => 4,
        Values::Ints(IntVec::Bools(_)) => 1,
        Values::Bytes { .. } => 0,
    };
    width * rows as u64
}

pub(super) fn value_bytes(values: &Values, filled: usize, read: usize) -> u64 {
    match values {
        Values::Ints(_) | Values::Floats(_) => number_bytes(values, read),
        Values::Bytes {
            offsets,
            lengths,
            layout,
        } => match layout {
            Layout::Lent => lengths
                .get(filled..filled + read)
                .map(|w| w.iter().map(|&n| u64::from(n)).sum())
                .unwrap_or(0),
            Layout::Packed { .. } => {
                let start = u64::from(offsets.get(filled).copied().unwrap_or(0));
                let end = u64::from(offsets.get(filled + read).copied().unwrap_or(0)).max(start);
                end - start
            }
        },
    }
}

/// Write the values of the rows' dictionary ids, given whether each is present, to `values`
/// from row `at`, at their width. A NULL row gets zero, as when values are read.
pub(super) fn resolve(
    (ids, present): (&[u32], &[u8]),
    entries: Entries<'_>,
    values: &mut Values,
    at: usize,
) {
    match (entries, values) {
        (Entries::Bools(e), Values::Ints(IntVec::Bools(v))) => {
            gather(ids, present, e, &mut v[at..], |[b]| b)
        }
        (Entries::Int32(e), Values::Ints(IntVec::I32(v))) => {
            gather(ids, present, e, &mut v[at..], i32::from_le_bytes)
        }
        (Entries::Int64(e), Values::Ints(IntVec::I64(v))) => {
            gather(ids, present, e, &mut v[at..], i64::from_le_bytes)
        }
        (Entries::Float(e), Values::Floats(FloatVec::F32(v))) => {
            gather(ids, present, e, &mut v[at..], f32::from_le_bytes)
        }
        (Entries::Double(e), Values::Floats(FloatVec::F64(v))) => {
            gather(ids, present, e, &mut v[at..], f64::from_le_bytes)
        }
        _ => unreachable!("byte-array ids are kept as ids, and numbers' entries are their type's"),
    }
}

/// A present row's id is in the dictionary: the id decoder checks.
fn gather<T: Copy + Default, const N: usize>(
    ids: &[u32],
    present: &[u8],
    dictionary: &[u8],
    out: &mut [T],
    from_le: fn([u8; N]) -> T,
) {
    let (entries, _) = dictionary.as_chunks::<N>();
    for ((o, &id), &p) in out.iter_mut().zip(ids).zip(present) {
        *o = match p {
            0 => T::default(),
            _ => from_le(entries[id as usize]),
        };
    }
}

#[cfg(test)]
mod tests;
