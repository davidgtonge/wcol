//! One version of a file elsewhere.

use std::fmt;
use std::sync::Arc;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::client::{Client, Store, Version};
use wcol_data::stop::Until;

/// A file as it was when it was opened, for any number of threads to read: a read of it fails
/// once its store has another version.
pub struct RemoteFile<S: Store> {
    client: Arc<Client<S>>,
    file: S::File,
    version: Version,
    /// See [`Self::identity`].
    identity: String,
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
                "its server gives it neither a strong ETag nor a Last-Modified time, so WCOL \
                       could not tell if it changed while a query read it";
            return Err(WcolError::new(
                ErrorClass::Refused,
                format!("{file}: {why}"),
            ));
        }
        let opened = Self {
            identity: format!("{} {version}", client.url(&file)?),
            client: Arc::clone(client),
            file,
            version,
        };
        Ok((opened, bytes))
    }

    /// Its size in bytes.
    pub fn size(&self) -> u64 {
        self.version.size
    }

    /// Its address, and its version by all that its store tells of it. A store that tells the same
    /// of other bytes, as one that goes by size and time may, gives them the same identity. Not for
    /// a message: a URL's query may be a signature.
    pub fn identity(&self) -> &str {
        &self.identity
    }

    /// Whether its store, which is asked `until` then, has this version still.
    pub fn is_current(&self, until: &Until) -> WcolResult<bool> {
        let (now, _) = self.client.last(&self.file, 1, until)?;
        Ok(now == self.version)
    }

    /// Fill `buf` with its bytes from `offset`, the calling thread waiting for them `until` then. A
    /// range past its end is [`ErrorClass::BadInput`]. An error does not name the file, as those who
    /// hear of it may not know where it is.
    pub fn read_exact_at(&self, buf: &mut [u8], offset: u64, until: &Until) -> WcolResult<()> {
        let end = offset.checked_add(buf.len() as u64);
        if end.is_none_or(|end| end > self.size()) {
            let why = format!("read at {offset}+{} is out of range", buf.len());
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
