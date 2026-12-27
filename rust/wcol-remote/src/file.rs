//! One version of a file elsewhere.

use std::fmt;
use std::sync::Arc;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::client::{Client, Store, Version};
use crate::stop::Until;

/// A file as it was when it was opened, for any number of threads to read: a read of it fails
/// once its store has another version.
pub struct RemoteFile<S: Store> {
    client: Arc<Client<S>>,
    file: S::File,
    version: Version,
}

impl<S: Store> RemoteFile<S> {
    /// `file` as it is now, and its last `tail` bytes, or all of them if it has fewer: one
    /// request, as a Parquet file's reader wants its end first.
    pub fn open(
        client: &Arc<Client<S>>,
        file: S::File,
        tail: u64,
        until: &Until,
    ) -> WcolResult<(Self, Vec<u8>)> {
        let (version, bytes) = client.last(&file, tail, until)?;
        if !version.is_told() {
            let why =
                "its server gives it neither an ETag nor a Last-Modified time, so WCOL could \
                       not tell if it changed while a query read it";
            return Err(WcolError::new(
                ErrorClass::Refused,
                format!("{file}: {why}"),
            ));
        }
        let client = Arc::clone(client);
        let opened = Self {
            client,
            file,
            version,
        };
        Ok((opened, bytes))
    }

    /// Its size in bytes.
    pub fn size(&self) -> u64 {
        self.version.size
    }

    /// Fill `buf` with its bytes from `offset`, the calling thread waiting for them
    /// `until` then. A range past
    /// its end is [`ErrorClass::BadInput`].
    pub fn read_exact_at(&self, buf: &mut [u8], offset: u64, until: &Until) -> WcolResult<()> {
        let end = offset.checked_add(buf.len() as u64);
        if end.is_none_or(|end| end > self.size()) {
            let why = format!(
                "{}: read at {offset}+{} is out of range",
                self.file,
                buf.len()
            );
            return Err(WcolError::new(ErrorClass::BadInput, why));
        }
        (self.client).range_of(&self.file, Some(&self.version), offset, buf, until)
    }
}

impl<S: Store> fmt::Display for RemoteFile<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.file.fmt(f)
    }
}

impl<S: Store> fmt::Debug for RemoteFile<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RemoteFile({}, {} bytes)", self.file, self.size())
    }
}
