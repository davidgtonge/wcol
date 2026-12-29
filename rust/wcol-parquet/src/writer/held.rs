//! A column's rows of the next row group, held until they are encoded.

use compact_parquet_thrift::encode::ColumnValues;
use wcol_data::catalog::PhysicalType;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{DictEntries, Entries, Entry, WcolColumn};

use super::{has_value, ParquetSinkColumn, Selected, BYTE_ARRAY_OVERHEAD};

/// A column's rows of the next row group not yet encoded.
pub(super) struct Held {
    pub(super) rows: usize,
    /// A bit a row, set where it has a value; none for a required column.
    pub(super) present: Vec<u8>,
    pub(super) values: HeldValues,
}

/// The values of a column's held rows, as every batch of its row group so far gave them.
pub(super) enum HeldValues {
    Plain(Values),
    /// Ids of the entries of `dictionary`, shared with the batches that gave it.
    Ids {
        dictionary: DictEntries,
        ids: Vec<u32>,
    },
}

/// A column's rows, ready to encode.
pub(super) struct Chunk {
    pub(super) rows: usize,
    pub(super) present: Vec<u8>,
    /// The rows' values, or the dictionary entries `ids` index.
    pub(super) values: Values,
    pub(super) ids: Option<Vec<u32>>,
}

impl Held {
    pub(super) fn new(schema: &ParquetSinkColumn) -> Self {
        Self {
            rows: 0,
            present: Vec::new(),
            values: HeldValues::Plain(Values::new(schema.physical)),
        }
    }

    /// The dictionary the rows' ids index; none if they are plain values.
    pub(super) fn dictionary(&self) -> Option<&DictEntries> {
        match &self.values {
            HeldValues::Plain(_) => None,
            HeldValues::Ids { dictionary, .. } => Some(dictionary),
        }
    }

    /// Hold the rows' values themselves in place of their dictionary's ids.
    pub(super) fn make_plain(&mut self, schema: &ParquetSinkColumn) -> WcolResult<()> {
        if let HeldValues::Ids { dictionary, ids } = &self.values {
            let mut values = Values::new(schema.physical);
            values.extend_coded(schema, dictionary.as_entries(), ids.iter().copied())?;
            self.values = HeldValues::Plain(values);
        }
        Ok(())
    }

    /// Bytes that byte arrays the rows' ids index would take as plain values, with their
    /// overhead; 0 for plain rows and any other values.
    pub(super) fn coded_bytes(&self) -> usize {
        let HeldValues::Ids { dictionary, ids } = &self.values else {
            return 0;
        };
        let entries = dictionary.as_entries();
        let bytes = ids.iter().map(|&id| match entries.get(id as usize) {
            Some(Entry::Bytes(value)) => value.len() + BYTE_ARRAY_OVERHEAD,
            _ => 0,
        });
        bytes.sum()
    }

    /// Bytes the rows' byte arrays take, with their overhead; 0 for ids and any other values.
    pub(super) fn value_bytes(&self) -> usize {
        match &self.values {
            HeldValues::Plain(Values::Bytes { ends, bytes }) => {
                bytes.len() + ends.len() * BYTE_ARRAY_OVERHEAD
            }
            HeldValues::Plain(_) | HeldValues::Ids { .. } => 0,
        }
    }

    /// Append `column`'s rows `rows`, plain or ids as the rows held are: ids' own values where
    /// those are plain.
    pub(super) fn extend(
        &mut self,
        schema: &ParquetSinkColumn,
        column: &WcolColumn<'_>,
        rows: Selected<'_>,
    ) -> WcolResult<()> {
        let at = self.rows;
        self.rows += rows.len();
        let present = column.present();
        if schema.optional {
            self.present.resize(self.rows.div_ceil(8), 0);
            for (at, row) in (at..).zip(rows) {
                self.present[at / 8] |= u8::from(has_value(present, row)) << (at % 8);
            }
        } else if rows.into_iter().any(|row| !has_value(present, row)) {
            return Err(schema.null_in_required());
        }
        let rows = rows.filter(|&row| has_value(present, row));
        match (&mut self.values, column) {
            (HeldValues::Plain(values), WcolColumn::I64 { values: from, .. }) => {
                values.extend(schema, rows.map(|row| Entry::Int(from.get(row))))
            }
            (HeldValues::Plain(values), WcolColumn::F64 { values: from, .. }) => {
                values.extend(schema, rows.map(|row| Entry::Float(from.get(row))))
            }
            (HeldValues::Plain(values), WcolColumn::Utf8 { .. }) => {
                values.extend(schema, rows.map(|row| Entry::Bytes(column.text(row))))
            }
            (HeldValues::Ids { ids, .. }, WcolColumn::DictId { ids: from, .. }) => {
                ids.extend(rows.map(|row| from[row]));
                Ok(())
            }
            (
                HeldValues::Plain(values),
                WcolColumn::DictId {
                    ids, dictionary, ..
                },
            ) => values.extend_coded(schema, dictionary.as_entries(), rows.map(|row| ids[row])),
            (HeldValues::Ids { .. }, _) => {
                Err("a row group holds ids of a column whose values are plain".into())
            }
        }
    }

    /// The rows as they are encoded: ids index only the dictionary entries they use, in
    /// first-use order. A row group holding a subset of a batch's rows (a filter's, or one
    /// partition's) would otherwise write the batch's whole dictionary.
    pub(super) fn into_chunk(self, schema: &ParquetSinkColumn) -> WcolResult<Chunk> {
        let (values, ids) = match self.values {
            HeldValues::Plain(values) => (values, None),
            HeldValues::Ids {
                dictionary,
                mut ids,
            } => {
                let entries = dictionary.as_entries();
                let mut places = vec![u32::MAX; entries.len()];
                let mut used = Vec::new();
                for id in &mut ids {
                    let place = places.get_mut(*id as usize);
                    let place = place.ok_or("dictionary id out of range")?;
                    if *place == u32::MAX {
                        *place = used.len() as u32;
                        used.push(*id as usize);
                    }
                    *id = *place;
                }
                let mut values = Values::new(schema.physical);
                let used = used.into_iter().filter_map(|id| entries.get(id));
                values.extend(schema, used)?;
                (values, Some(ids))
            }
        };
        Ok(Chunk {
            rows: self.rows,
            present: self.present,
            values,
            ids,
        })
    }
}

impl Chunk {
    /// The most bytes the body of its dictionary page takes, none without one, and the values
    /// of its data page.
    pub(super) fn page_bytes(&self) -> (usize, usize) {
        let plain = self.values.encoded_bytes();
        match &self.ids {
            // Ids are written eight at a time, as a run or packed at 32 bits an id at most:
            // 32 bytes and a header either way, after a byte for their width.
            Some(ids) => (plain, (ids.len() / 8 + 1) * 33 + 1),
            None => (0, plain),
        }
    }
}

/// Values of one physical type, as the encoder takes them.
pub(super) enum Values {
    Bool(Vec<bool>),
    I32(Vec<i32>),
    I64(Vec<i64>),
    F32(Vec<f32>),
    F64(Vec<f64>),
    /// Byte arrays one after another, and where each ends.
    Bytes {
        ends: Vec<usize>,
        bytes: Vec<u8>,
    },
}

impl Values {
    /// None yet, of a physical type that [`ParquetEncode::open_typed`] allows.
    pub(super) fn new(physical: PhysicalType) -> Self {
        match physical {
            PhysicalType::Boolean => Self::Bool(Vec::new()),
            PhysicalType::Int32 => Self::I32(Vec::new()),
            PhysicalType::Int64 => Self::I64(Vec::new()),
            PhysicalType::Float => Self::F32(Vec::new()),
            PhysicalType::Double => Self::F64(Vec::new()),
            _ => Self::Bytes {
                ends: Vec::new(),
                bytes: Vec::new(),
            },
        }
    }

    /// Append `from`. The type is matched once for all of them, not for each.
    pub(super) fn extend<'a>(
        &mut self,
        schema: &ParquetSinkColumn,
        mut from: impl Iterator<Item = Entry<'a>>,
    ) -> WcolResult<()> {
        let int = |value| match value {
            Entry::Int(value) => Ok(value),
            _ => Err(mismatch(schema)),
        };
        let float = |value| match value {
            Entry::Float(value) => Ok(value),
            _ => Err(mismatch(schema)),
        };
        match self {
            Self::Bool(values) => from.try_for_each(|value| {
                values.push(match int(value)? {
                    0 => false,
                    1 => true,
                    value => return Err(format!("boolean value {value} is not 0 or 1").into()),
                });
                Ok(())
            }),
            Self::I32(values) => from.try_for_each(|value| {
                let value = int(value)?;
                let narrow = i32::try_from(value);
                values.push(narrow.map_err(|_| schema.past_int32(value))?);
                Ok(())
            }),
            Self::I64(values) => from.try_for_each(|value| match value {
                Entry::Int(value) => {
                    values.push(value);
                    Ok(())
                }
                // A SUM that outgrew `i64` comes with its batch's others as exact text: those
                // that fit are written, and the first that does not is the refusal.
                Entry::Bytes(text) if spells_integer(text) => {
                    let fits = std::str::from_utf8(text).ok().and_then(|t| t.parse().ok());
                    values.push(fits.ok_or_else(|| schema.past_int64(text))?);
                    Ok(())
                }
                Entry::Bytes(_) | Entry::Float(_) => Err(mismatch(schema)),
            }),
            Self::F32(values) => {
                from.try_for_each(|value| float(value).map(|v| values.push(v as f32)))
            }
            Self::F64(values) => from.try_for_each(|value| float(value).map(|v| values.push(v))),
            Self::Bytes { ends, bytes } => from.try_for_each(|value| {
                let Entry::Bytes(value) = value else {
                    return Err(mismatch(schema));
                };
                if schema.physical == PhysicalType::FixedLenByteArray
                    && value.len() != schema.type_length as usize
                {
                    return Err("value length does not match FIXED_LEN_BYTE_ARRAY".into());
                }
                if schema.field_id.is_some() && std::str::from_utf8(value).is_err() {
                    return Err(WcolError::new(
                        ErrorClass::BadInput,
                        format!("column {} holds text that is not UTF-8", schema.name),
                    ));
                }
                bytes.extend_from_slice(value);
                ends.push(bytes.len());
                Ok(())
            }),
        }
    }

    /// Append the entries of `entries` that `ids` index.
    fn extend_coded(
        &mut self,
        schema: &ParquetSinkColumn,
        entries: Entries<'_>,
        ids: impl Iterator<Item = u32>,
    ) -> WcolResult<()> {
        let mut known = true;
        let found = ids.map_while(|id| {
            let entry = entries.get(id as usize);
            known = entry.is_some();
            entry
        });
        self.extend(schema, found)?;
        known
            .then_some(())
            .ok_or_else(|| "dictionary id out of range".into())
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Bool(values) => values.len(),
            Self::I32(values) => values.len(),
            Self::I64(values) => values.len(),
            Self::F32(values) => values.len(),
            Self::F64(values) => values.len(),
            Self::Bytes { ends, .. } => ends.len(),
        }
    }

    /// Keep the first `len`.
    pub(super) fn truncate(&mut self, len: usize) {
        match self {
            Self::Bool(values) => values.truncate(len),
            Self::I32(values) => values.truncate(len),
            Self::I64(values) => values.truncate(len),
            Self::F32(values) => values.truncate(len),
            Self::F64(values) => values.truncate(len),
            Self::Bytes { ends, bytes } => {
                ends.truncate(len);
                bytes.truncate(ends.last().copied().unwrap_or(0));
            }
        }
    }

    /// Bytes they hold.
    pub(super) fn held_bytes(&self) -> usize {
        match self {
            Self::Bool(values) => values.capacity(),
            Self::I32(values) => values.capacity() * size_of::<i32>(),
            Self::I64(values) => values.capacity() * size_of::<i64>(),
            Self::F32(values) => values.capacity() * size_of::<f32>(),
            Self::F64(values) => values.capacity() * size_of::<f64>(),
            Self::Bytes { ends, bytes } => bytes.capacity() + ends.capacity() * size_of::<usize>(),
        }
    }

    /// Each byte array; none of any other type.
    pub(super) fn slices(&self) -> Vec<&[u8]> {
        let Self::Bytes { ends, bytes } = self else {
            return Vec::new();
        };
        let starts = std::iter::once(&0).chain(ends);
        starts.zip(ends).map(|(&s, &e)| &bytes[s..e]).collect()
    }

    /// The values as the encoder takes them, `slices` being [`Self::slices`].
    pub(super) fn encoded<'a>(
        &'a self,
        schema: &ParquetSinkColumn,
        slices: &'a [&'a [u8]],
    ) -> ColumnValues<'a> {
        match self {
            Self::Bool(values) => ColumnValues::Bool(values),
            Self::I32(values) => ColumnValues::I32(values),
            Self::I64(values) => ColumnValues::I64(values),
            Self::F32(values) => ColumnValues::F32(values),
            Self::F64(values) => ColumnValues::F64(values),
            Self::Bytes { .. } if schema.physical == PhysicalType::FixedLenByteArray => {
                ColumnValues::Fixed {
                    width: schema.type_length as u32,
                    values: slices,
                }
            }
            Self::Bytes { .. } => ColumnValues::Bytes(slices),
        }
    }

    /// The bytes the values take encoded plain, or a few more.
    pub(super) fn encoded_bytes(&self) -> usize {
        match self {
            Self::Bool(values) => values.len().div_ceil(8) + 16,
            Self::I32(values) => size_of_val(&values[..]),
            Self::I64(values) => size_of_val(&values[..]),
            Self::F32(values) => size_of_val(&values[..]),
            Self::F64(values) => size_of_val(&values[..]),
            Self::Bytes { ends, bytes } => 16 + bytes.len() + ends.len() * 4,
        }
    }
}

/// Whether `text` is an integer in decimal, as a finaliser writes each SUM of a batch where
/// one outgrew `i64`.
fn spells_integer(text: &[u8]) -> bool {
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    !digits.is_empty() && digits.iter().all(u8::is_ascii_digit)
}

fn mismatch(schema: &ParquetSinkColumn) -> WcolError {
    format!(
        "column {} of physical type {} cannot hold its batch's values",
        schema.name,
        schema.physical.name()
    )
    .into()
}
