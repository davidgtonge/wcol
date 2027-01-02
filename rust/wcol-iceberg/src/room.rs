//! The memory that a table's metadata takes once it is read. A few bytes of a file may stand for
//! megabytes: deflated, in a list of empty values, or as JSON. So all that is made of a table's
//! files counts towards one limit, whatever it is, before it is made.

use serde_json::Value as Json;

use crate::Error::{self, Unsupported};

/// What is left of a table's memory. What is kept while the rest of the table is read is taken
/// from the one `Room` of the table, and what is let go of sooner from a copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Room(u64);

impl Room {
    /// The most that what is made of one table's metadata may take, beside the files themselves:
    /// the coordinator, which has 128 MB for all it does, holds both (`METADATA_MAX_MIB` of
    /// `cloudflare/src/coordinator/iceberg.ts`).
    pub const MAX_BYTES: u64 = 40 << 20;
    /// Of a table of which nothing is read.
    pub const WHOLE: Self = Self(Self::MAX_BYTES);

    /// What is left of it, in bytes.
    pub fn left(self) -> u64 {
        self.0
    }

    /// What `bytes` more leave of it.
    pub fn less(self, bytes: u64) -> Result<Self, Error> {
        self.0.checked_sub(bytes).map(Self).ok_or_else(|| {
            let most = Self::MAX_BYTES >> 20;
            Unsupported(format!(
                "its metadata takes more than {most} MiB of memory to read; expiring old \
                 snapshots, rewriting manifests and compacting deletes make it smaller"
            ))
        })
    }
}

/// The most that `text`, JSON, takes parsed, but for `text` itself.
pub fn json_bytes(text: &[u8]) -> u64 {
    /// An object's fields are in a B-tree's nodes of 11, each at least 5 full but for a root.
    const NODE: u64 = (11 * size_of::<(String, Json)>() + 16) as u64;
    /// An array has room for 4 values at first.
    const ARRAY: u64 = (4 * size_of::<Json>()) as u64;
    let (mut bytes, mut escaped) = (text.len() as u64, false);
    // The bytes so far of the string this is in, and of the longest.
    let (mut string, mut longest) = (None, 0);
    for &byte in text {
        match (&mut string, byte) {
            (Some(_), _) if escaped => escaped = false,
            (Some(_), b'\\') => escaped = true,
            (Some(_), b'"') => string = None,
            (None, b'"') => string = Some(0),
            (None, b'{') => bytes += NODE,
            (None, b'[') => bytes += ARRAY,
            (None, b',') => bytes += NODE / 5,
            _ => {}
        }
        if let Some(string) = &mut string {
            *string += 1;
            longest = longest.max(*string);
        }
    }
    // One with escapes is put together in a buffer that grows by doubling.
    bytes + 2 * longest
}
