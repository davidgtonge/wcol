//! An Arrow stream as a table that queries read ([`ArrowTable`]): its arrays are held as their
//! maker made them, and scans read their columns where they lie.

use wcol_data::catalog::Logical;
use wcol_data::error::{WcolError, WcolResult};
use wcol_exec::tasks::scan::held::{Bits, HeldColumn, HeldTable, HeldValues, Ints, Texts};
use wcol_parquet::footer_plan::Leaf;
use wcol_parquet::Physical;
use wcol_plan::plan::held::{Facts, HeldFile, Known};

use super::reader::{bad, OFFSETS};
use super::types::{column, Column, Layout};
use super::{ArrowArray, ArrowArrayStream, ArrowSchema};

/// An Arrow stream's batches, held as a table ([`Tables::with_arrow`](crate::query::Tables)).
#[derive(Debug)]
pub struct ArrowTable {
    columns: Vec<Column>,
    chunks: Vec<ArrowArray>,
}

/// The arrays of a table, whose columns lie as `layouts` say: `None` of a type WCOL does not read.
pub(crate) struct Held {
    layouts: Vec<Option<Layout>>,
    chunks: Vec<ArrowArray>,
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Held({} chunks of {:?})",
            self.chunks.len(),
            self.layouts
        )
    }
}

impl ArrowTable {
    /// Read `stream` to its end. A column of a type WCOL has none for is refused once a query
    /// reads it.
    pub fn read(mut stream: ArrowArrayStream) -> WcolResult<Self> {
        let mut table = Self::empty(&stream.schema()?)?;
        while let Some(chunk) = stream.next_array()? {
            // SAFETY: whoever made the stream has each of its arrays be of its schema.
            unsafe { table.add(chunk)? };
        }
        Ok(table)
    }

    /// The table of `chunks`, batches of `schema`, otherwise as [`Self::read`]'s.
    ///
    /// # Safety
    /// Each of `chunks` is a batch whose columns are of the types that `schema` gives.
    pub unsafe fn of_batches(
        schema: &ArrowSchema,
        chunks: impl IntoIterator<Item = WcolResult<ArrowArray>>,
    ) -> WcolResult<Self> {
        let mut table = Self::empty(schema)?;
        for chunk in chunks {
            // SAFETY: the caller's.
            unsafe { table.add(chunk?)? };
        }
        Ok(table)
    }

    fn empty(schema: &ArrowSchema) -> WcolResult<Self> {
        if schema.format()? != "+s" {
            return Err(bad("a stream of no record batches"));
        }
        let fields = schema.children()?;
        let of = fields.len();
        let columns = fields.into_iter().enumerate().map(|(at, field)| {
            let placed = |why: WcolError| why.context(format!("column {} of {of}", at + 1));
            column(field).map_err(placed)
        });
        Ok(Self {
            columns: columns.collect::<WcolResult<_>>()?,
            chunks: Vec::new(),
        })
    }

    /// Hold `chunk` too, once each of its columns is seen to be what its scans rely on.
    ///
    /// # Safety
    /// It is a batch of the schema that the table was made of ([`Self::empty`]).
    unsafe fn add(&mut self, chunk: ArrowArray) -> WcolResult<()> {
        let rows = u32::try_from(chunk.length)
            .map_err(|_| bad("a batch of more than 4,294,967,295 rows"))?;
        if chunk.n_children != self.columns.len() as i64 {
            return Err(bad("a batch without a column for each field"));
        }
        if chunk.has_null_rows()? {
            return Err(bad("a batch that is NULL in some rows as a whole"));
        }
        for (at, column) in self.columns.iter_mut().enumerate() {
            let Column::Read {
                leaf,
                layout,
                facts,
            } = column
            else {
                continue;
            };
            // SAFETY: the layout is of the schema's type for the column, which is the caller's.
            let column = unsafe { chunk.column(at, *layout) };
            let known = column.and_then(|column| facts_of(&column, rows as usize));
            // Planning proves from the schema that a column has no NULL, and what runs relies on it.
            let known = known.and_then(|known| match known.nulls && leaf.max_def == 0 {
                true => Err(bad("NULLs in a column that its schema says has none")),
                false => Ok(known),
            });
            let known = known.map_err(|why| why.context(format!("column {}", leaf.name)))?;
            *facts = Facts {
                nulls: facts.nulls | known.nulls,
                bytes: facts.bytes.saturating_add(known.bytes),
                longest: facts.longest.max(known.longest),
                copied: facts.copied | known.copied,
            };
        }
        if rows > 0 {
            self.chunks.push(chunk);
        }
        Ok(())
    }

    /// How many rows it holds.
    pub fn rows(&self) -> u64 {
        self.chunks.iter().map(|chunk| chunk.length as u64).sum()
    }

    /// What planning reads of it, and what its scans do.
    pub(crate) fn into_parts(self) -> (HeldFile, Held) {
        let columns = self.columns.into_iter().map(|column| match column {
            Column::Read {
                leaf,
                layout,
                facts,
            } => ((leaf, Known::Read(facts)), Some(layout)),
            Column::Unread { name, ty } => {
                let mut leaf = Leaf::flat(&name, Physical::ByteArray, true);
                leaf.logical = Logical::Other(0);
                ((leaf, Known::Unread(ty)), None)
            }
        });
        let (columns, layouts) = columns.unzip();
        // Seen to fit as each was added.
        let rows = self.chunks.iter().map(|chunk| chunk.length as u32);
        let file = HeldFile::new(columns, rows.collect());
        let chunks = self.chunks;
        (file, Held { layouts, chunks })
    }
}

impl HeldTable for Held {
    fn column(&self, chunk: u32, column: u32) -> HeldColumn<'_> {
        let read = || {
            let layout = (*self.layouts.get(column as usize)?)?;
            let chunk = &self.chunks[chunk as usize];
            // SAFETY: as `add` had it when it took the chunk.
            unsafe { chunk.column(column as usize, layout) }.ok()
        };
        // Each column of each chunk was made once before, as the table was.
        read().expect("a column that was read as its table was made")
    }
}

/// Refuse `texts` unless what scans rely on holds: offsets that never fall, and views within their
/// buffers where `valid` says there is a value.
fn check_texts(texts: Texts<'_>, valid: Option<Bits<'_>>) -> WcolResult<()> {
    let (sound, why) = match texts {
        // The last is the end of `bytes`.
        Texts::Short { offsets, .. } => (offsets.is_sorted(), OFFSETS),
        Texts::Long { offsets, .. } => (offsets.is_sorted(), OFFSETS),
        Texts::Views { views, .. } => {
            let mut held = (0..views.len()).filter(|&at| valid.is_none_or(|valid| valid.get(at)));
            (
                held.all(|at| texts.text(at).is_some()),
                "views past their buffers",
            )
        }
        Texts::Fixed { .. } => return Ok(()),
    };
    sound.then_some(()).ok_or_else(|| bad(why))
}

/// What planning is told of `column`'s `rows` rows, once what its scans rely on is seen to hold.
fn facts_of(column: &HeldColumn<'_>, rows: usize) -> WcolResult<Facts> {
    let mut nulls = column
        .valid
        .is_some_and(|valid| !(0..rows).all(|row| valid.get(row)));
    let width = match column.values {
        HeldValues::Bools(_) | HeldValues::Ints(Ints::I8(_) | Ints::U8(_)) => 1,
        HeldValues::Ints(Ints::I16(_) | Ints::U16(_)) => 2,
        HeldValues::Ints(Ints::I32(_) | Ints::U32(_)) | HeldValues::F32(_) => 4,
        HeldValues::Ints(Ints::I64(_) | Ints::U64(_)) | HeldValues::F64(_) => 8,
        HeldValues::I128(_) => 16,
        HeldValues::Texts(texts) => {
            check_texts(texts, column.valid)?;
            match texts {
                Texts::Short { .. } | Texts::Long { .. } => 4,
                Texts::Views { .. } => 16,
                Texts::Fixed { .. } => 0,
            }
        }
        HeldValues::Keyed {
            keys,
            entries,
            valid,
        } => {
            check_texts(entries, valid)?;
            let count = entries.count();
            for row in (0..rows).filter(|&row| column.is_valid(row)) {
                let key = keys.key(row).filter(|&key| key < count);
                let key = key.ok_or_else(|| bad("keys past their dictionary"))?;
                nulls |= valid.is_some_and(|valid| !valid.get(key));
            }
            4
        }
    };
    let (mut bytes, mut longest) = (0, 0);
    if let Some(texts) = column.texts() {
        for text in (0..rows).filter_map(|row| column.text_of(row)) {
            let length = texts.len_of(text) as u64;
            bytes += length;
            longest = longest.max(length);
        }
    }
    Ok(Facts {
        nulls,
        bytes: bytes + (rows * width) as u64,
        longest,
        copied: column.is_copied(),
    })
}

#[cfg(test)]
mod tests;
