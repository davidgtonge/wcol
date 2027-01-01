//! Where a data file's deleted rows are: in a file of the table's, or in the log itself. Their bytes
//! are as Iceberg's: [`wcol_iceberg::vector_rows`] reads those of a file, and
//! [`wcol_iceberg::bitmap_rows`] those of the log.

use std::fmt::Write;

use serde_json::Value as Json;

use crate::log::{count, text};
use crate::{malformed, unsupported, Error};

/// The characters of Z85, each at the digit it stands for.
const Z85: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
/// The characters of a UUID's 16 bytes.
const UUID: usize = 20;
/// A file's length of a vector before it, and its checksum after.
const FRAME_BYTES: u64 = 8;

/// The deleted rows of a data file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeletionVector {
    /// How many there are.
    pub records: u64,
    pub stored: Stored,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stored {
    /// `length` bytes from `offset` of the file `path`, within the table's folder, for
    /// [`wcol_iceberg::vector_rows`].
    File {
        path: String,
        offset: u64,
        length: u64,
    },
    /// Here, for [`wcol_iceberg::bitmap_rows`].
    Log(Vec<u8>),
}

/// What tells `vector`, an action's, from another of the same data file.
pub(crate) fn identity(vector: &Json) -> Result<String, Error> {
    let (kind, at) = (
        text(vector, "storageType")?,
        text(vector, "pathOrInlineDv")?,
    );
    Ok(match offset(vector)? {
        Some(offset) => format!("{kind}{at}@{offset}"),
        None => format!("{kind}{at}"),
    })
}

fn offset(vector: &Json) -> Result<Option<u64>, Error> {
    match &vector["offset"] {
        Json::Null => Ok(None),
        _ => count(vector, "offset").map(Some),
    }
}

impl DeletionVector {
    /// That of `vector`, an action's.
    pub(crate) fn of(vector: &Json) -> Result<Self, Error> {
        let at = text(vector, "pathOrInlineDv")?;
        let size = count(vector, "sizeInBytes")?;
        let stored = match (text(vector, "storageType")?, offset(vector)?) {
            ("i", None) => Stored::Log(inline(at, size)?),
            ("i", Some(_)) => return Err(malformed("a deletion vector in the log with an offset")),
            ("u", Some(offset)) => Stored::File {
                path: named_by_uuid(at)?,
                offset,
                length: (size.checked_add(FRAME_BYTES))
                    .filter(|length| offset.checked_add(*length).is_some())
                    .ok_or_else(|| malformed("a deletion vector past the end of any file"))?,
            },
            ("u", None) => return Err(malformed("a deletion vector without its offset")),
            ("p", _) => {
                return Err(unsupported(
                    "a deletion vector named by its whole path, as a shallow clone names another \
                     table's",
                ))
            }
            (kind, _) => return Err(unsupported(format!("deletion vectors stored as {kind:?}"))),
        };
        Ok(Self {
            records: count(vector, "cardinality")?,
            stored,
        })
    }
}

/// The `size` bytes that `text` holds, after which it may be filled up.
fn inline(text: &str, size: u64) -> Result<Vec<u8>, Error> {
    let mut bytes = z85(text)?;
    let size = usize::try_from(size).unwrap_or(usize::MAX);
    if size.checked_next_multiple_of(4) != Some(bytes.len()) {
        return Err(malformed("a deletion vector of another size than it says"));
    }
    bytes.truncate(size);
    Ok(bytes)
}

/// The path of the file that `text` names: a folder's name, if it has one, then a UUID's bytes.
fn named_by_uuid(text: &str) -> Result<String, Error> {
    let wrong = || malformed("a deletion vector's file without its UUID");
    let at = text.len().checked_sub(UUID).ok_or_else(wrong)?;
    let (folder, uuid) = text.split_at_checked(at).ok_or_else(wrong)?;
    if !folder.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        return Err(malformed("a deletion vector's folder with an unknown name"));
    }
    let mut path = String::with_capacity(text.len() + 48);
    if !folder.is_empty() {
        path = format!("{folder}/");
    }
    path.push_str("deletion_vector_");
    for (at, byte) in z85(uuid)?.iter().enumerate() {
        let dash = if matches!(at, 4 | 6 | 8 | 10) {
            "-"
        } else {
            ""
        };
        write!(path, "{dash}{byte:02x}").expect("a String takes all text");
    }
    path.push_str(".bin");
    Ok(path)
}

/// The bytes of Z85 `text`: 4 of each 5 characters.
fn z85(text: &str) -> Result<Vec<u8>, Error> {
    let wrong = || malformed("a deletion vector that is not Z85");
    let (groups, rest) = text.as_bytes().as_chunks::<5>();
    if !rest.is_empty() {
        return Err(wrong());
    }
    let mut bytes = Vec::with_capacity(groups.len() * 4);
    for group in groups {
        let value = group.iter().try_fold(0u32, |value, byte| {
            let digit = Z85.iter().position(|digit| digit == byte)?;
            value.checked_mul(85)?.checked_add(digit as u32)
        });
        bytes.extend(value.ok_or_else(wrong)?.to_be_bytes());
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests;
