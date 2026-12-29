//! A column's dictionary: its entries, lent or owned, and which one it is.

use std::sync::Arc;

use crate::error::WcolResult;

/// A dictionary's entries as their Parquet page holds them, which dictionary ids index:
/// numbers little-endian at their type's width, booleans a byte each (0 or 1), and byte
/// arrays back to back after each entry's end. The scanner lends its own; [`DictEntries`]
/// owns a copy. Nothing widens or repacks them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entries<'a> {
    Bools(&'a [u8]),
    Int32(&'a [u8]),
    Int64(&'a [u8]),
    Float(&'a [u8]),
    Double(&'a [u8]),
    /// Byte arrays: each entry's end, and the entries back to back.
    Bytes(&'a [u32], &'a [u8]),
}

/// What a dictionary's entries are, whatever their width.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    /// Booleans, INT32 and INT64.
    Int,
    /// FLOAT and DOUBLE.
    Float,
    Bytes,
}

/// One entry, as kernels compare, print and key it: an integer as `i64`, a float as `f64`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Entry<'a> {
    Int(i64),
    Float(f64),
    Bytes(&'a [u8]),
}

impl<'a> Entries<'a> {
    pub fn len(&self) -> usize {
        match *self {
            Entries::Bools(e) => e.len(),
            Entries::Int32(e) | Entries::Float(e) => e.len() / 4,
            Entries::Int64(e) | Entries::Double(e) => e.len() / 8,
            Entries::Bytes(ends, _) => ends.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn kind(&self) -> EntryKind {
        match self {
            Entries::Bools(_) | Entries::Int32(_) | Entries::Int64(_) => EntryKind::Int,
            Entries::Float(_) | Entries::Double(_) => EntryKind::Float,
            Entries::Bytes(..) => EntryKind::Bytes,
        }
    }

    /// Entry `id`, or `None` past the last.
    #[inline]
    pub fn get(&self, id: usize) -> Option<Entry<'a>> {
        match self.kind() {
            EntryKind::Int => self.int(id).map(Entry::Int),
            EntryKind::Float => self.float(id).map(Entry::Float),
            EntryKind::Bytes => self.bytes(id).map(Entry::Bytes),
        }
    }

    /// Integer entry `id`; `None` past the last, or when the entries are not integers.
    #[inline]
    pub fn int(&self, id: usize) -> Option<i64> {
        match *self {
            Entries::Bools(e) => e.get(id).map(|&b| i64::from(b)),
            Entries::Int32(e) => le::<4>(e, id).map(|b| i64::from(i32::from_le_bytes(b))),
            Entries::Int64(e) => le::<8>(e, id).map(i64::from_le_bytes),
            _ => None,
        }
    }

    /// Float entry `id`; `None` past the last, or when the entries are not floats.
    #[inline]
    pub fn float(&self, id: usize) -> Option<f64> {
        match *self {
            Entries::Float(e) => le::<4>(e, id).map(|b| f64::from(f32::from_le_bytes(b))),
            Entries::Double(e) => le::<8>(e, id).map(f64::from_le_bytes),
            _ => None,
        }
    }

    /// Byte-array entry `id`; `None` past the last, or when the entries are numbers.
    #[inline]
    pub fn bytes(&self, id: usize) -> Option<&'a [u8]> {
        let Entries::Bytes(ends, bytes) = *self else {
            return None;
        };
        let end = *ends.get(id)? as usize;
        let start = match id {
            0 => 0,
            _ => ends[id - 1] as usize,
        };
        bytes.get(start..end)
    }

    /// Byte entry `id`, where a caller has checked there is one: its `ends` not bounding it
    /// within the bytes is a broken dictionary, not an empty text.
    pub(crate) fn held_bytes(&self, id: usize) -> WcolResult<&'a [u8]> {
        self.bytes(id)
            .ok_or_else(|| format!("dictionary entry {id} lies outside its bytes").into())
    }

    /// The entries at `ids`, in that order, as an owned copy.
    pub fn subset(&self, ids: &[u32]) -> WcolResult<DictEntries> {
        let count = self.len();
        if let Some(bad) = ids.iter().find(|id| **id as usize >= count) {
            return Err(format!("dictionary id {bad} out of range ({count} entries)").into());
        }
        let fixed = |e: &[u8], width: usize| -> Arc<Vec<u8>> {
            let mut out = Vec::with_capacity(ids.len() * width);
            for &id in ids {
                out.extend_from_slice(&e[id as usize * width..][..width]);
            }
            Arc::new(out)
        };
        Ok(match *self {
            Entries::Bools(e) => DictEntries::Bools(fixed(e, 1)),
            Entries::Int32(e) => DictEntries::Int32(fixed(e, 4)),
            Entries::Int64(e) => DictEntries::Int64(fixed(e, 8)),
            Entries::Float(e) => DictEntries::Float(fixed(e, 4)),
            Entries::Double(e) => DictEntries::Double(fixed(e, 8)),
            Entries::Bytes(..) => {
                let mut ends = Vec::with_capacity(ids.len());
                let mut bytes = Vec::new();
                for &id in ids {
                    bytes.extend_from_slice(self.held_bytes(id as usize)?);
                    ends.push(u32::try_from(bytes.len()).map_err(|_| "dictionary too large")?);
                }
                DictEntries::Bytes {
                    ends: Arc::new(ends),
                    bytes: Arc::new(bytes),
                }
            }
        })
    }
}

/// The `N` bytes of fixed-width entry `id`.
#[inline]
fn le<const N: usize>(bytes: &[u8], id: usize) -> Option<[u8; N]> {
    let at = id.checked_mul(N)?;
    bytes
        .get(at..at + N)
        .map(|b| b.try_into().expect("N bytes"))
}

/// [`Entries`] owned: a copy that outlives the scanner's step, or what a row stream installed.
/// `Arc`s, so kept rows share one copy and a stream appends chunks in place while none does.
#[derive(Clone, Debug, PartialEq)]
pub enum DictEntries {
    Bools(Arc<Vec<u8>>),
    Int32(Arc<Vec<u8>>),
    Int64(Arc<Vec<u8>>),
    Float(Arc<Vec<u8>>),
    Double(Arc<Vec<u8>>),
    Bytes {
        ends: Arc<Vec<u32>>,
        bytes: Arc<Vec<u8>>,
    },
}

impl DictEntries {
    /// A copy of `entries`, at their width.
    pub fn copy(entries: Entries<'_>) -> Self {
        let own = |e: &[u8]| Arc::new(e.to_vec());
        match entries {
            Entries::Bools(e) => Self::Bools(own(e)),
            Entries::Int32(e) => Self::Int32(own(e)),
            Entries::Int64(e) => Self::Int64(own(e)),
            Entries::Float(e) => Self::Float(own(e)),
            Entries::Double(e) => Self::Double(own(e)),
            Entries::Bytes(ends, bytes) => Self::Bytes {
                ends: Arc::new(ends.to_vec()),
                bytes: own(bytes),
            },
        }
    }

    /// INT64 entries.
    #[cfg(any(test, feature = "test-support"))]
    pub fn int64(values: &[i64]) -> Self {
        Self::Int64(Arc::new(
            values.iter().flat_map(|v| v.to_le_bytes()).collect(),
        ))
    }

    /// DOUBLE entries.
    #[cfg(any(test, feature = "test-support"))]
    pub fn double(values: &[f64]) -> Self {
        Self::Double(Arc::new(
            values.iter().flat_map(|v| v.to_le_bytes()).collect(),
        ))
    }

    /// Byte-array entries. Panics past 4 GiB of them.
    pub fn byte_arrays<T: AsRef<[u8]>>(values: &[T]) -> Self {
        let mut ends = Vec::with_capacity(values.len());
        let mut bytes = Vec::new();
        for value in values {
            bytes.extend_from_slice(value.as_ref());
            ends.push(u32::try_from(bytes.len()).expect("dictionary under 4 GiB"));
        }
        Self::Bytes {
            ends: Arc::new(ends),
            bytes: Arc::new(bytes),
        }
    }

    pub fn as_entries(&self) -> Entries<'_> {
        match self {
            Self::Bools(e) => Entries::Bools(e),
            Self::Int32(e) => Entries::Int32(e),
            Self::Int64(e) => Entries::Int64(e),
            Self::Float(e) => Entries::Float(e),
            Self::Double(e) => Entries::Double(e),
            Self::Bytes { ends, bytes } => Entries::Bytes(ends, bytes),
        }
    }

    /// Where its entries are: the same for every holder of them while one holds them, so a
    /// holder of many batches can tell a dictionary they share from another.
    pub fn place(&self) -> usize {
        match self {
            Self::Bools(e) | Self::Int32(e) | Self::Int64(e) | Self::Float(e) | Self::Double(e) => {
                Arc::as_ptr(e).addr()
            }
            Self::Bytes { ends, .. } => Arc::as_ptr(ends).addr(),
        }
    }

    /// Bytes the entries take.
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Bools(e) | Self::Int32(e) | Self::Int64(e) | Self::Float(e) | Self::Double(e) => {
                e.len()
            }
            Self::Bytes { ends, bytes } => ends.len() * size_of::<u32>() + bytes.len(),
        }
    }
}

/// Which dictionary a column's ids index ([`WcolBatch::dictionary_id`]): its batch's scope (a
/// row group), its column, and how many entries it has. A scan gives each row group's column one
/// dictionary, and a stream's dictionary only grows by appending, so the count tells a grown one
/// apart and tables built for its first entries stay right for them. The entries themselves say
/// none of this: a batch and its columns are where it is kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DictionaryId {
    pub scope: u32,
    pub column: u32,
    pub entries: usize,
}

/// The dictionary a column's ids index.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum DictRef<'a> {
    /// Lent until the lender's next step, as the scanner holds it: a row kept past then copies
    /// it. The lender gives a row group's column one dictionary.
    Lent(Entries<'a>),
    /// Owned, so rows kept from it share it.
    Shared(&'a DictEntries),
}

impl<'a> DictRef<'a> {
    pub fn as_entries(self) -> Entries<'a> {
        match self {
            DictRef::Lent(entries) => entries,
            DictRef::Shared(entries) => entries.as_entries(),
        }
    }

    pub fn entry_count(self) -> usize {
        self.as_entries().len()
    }

    /// The dictionary, owned: shared when it is, copied when lent.
    pub fn keep(self) -> DictEntries {
        match self {
            DictRef::Lent(entries) => DictEntries::copy(entries),
            DictRef::Shared(entries) => entries.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_whose_ends_pass_their_bytes_are_an_error_not_empty_text() {
        let broken = DictEntries::Bytes {
            ends: Arc::new(vec![1, 9]),
            bytes: Arc::new(b"abc".to_vec()),
        };
        let error = broken.as_entries().subset(&[0, 1]).unwrap_err();
        assert_eq!(error.class(), crate::error::ErrorClass::Bug);
        assert_eq!(error.as_str(), "dictionary entry 1 lies outside its bytes");
    }
}
