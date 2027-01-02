//! A query's files in S3 and at URLs
//! ([as the command reads them](https://github.com/davidgtonge/wcol/blob/main/docs/command.md#files-in-s3-and-at-urls)), read through
//! `wcol-remote`. For the `wcol` command and server, where who runs them names the files, and for a
//! program that asks for S3: it may be given names by others, and this process has credentials and
//! reaches servers that they may not.

use std::borrow::Cow;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
pub use wcol_data::stop::Until;
use wcol_parquet::{plan_footer, Plan};
use wcol_plan::plan::TableFile;
use wcol_remote::client::{Client, Store, Usage};
use wcol_remote::concurrent;
use wcol_remote::config::Config;
use wcol_remote::s3::{Object, S3};
use wcol_remote::web::{Address, Web};
use wcol_remote::RemoteFile;

#[cfg(not(feature = "vortex"))]
use crate::footer::vortex_not_built;
use crate::footer::{footer_range, is_csv, is_vortex, not_parquet};
use crate::open_file::{elsewhere, Elsewhere, OpenFile, Place, RemoteVersion, ToOpen};
use crate::query::{Table, Tables, REMOTE_READS};
use wcol_host::run_native::RangeRead;

/// How much of a file's end is read to open it: most footers, in the first request.
const TAIL_BYTES: u64 = 64 << 10;
/// The most files opened together that each keep that end, in memory that a query then lacks: 4 MiB.
/// Those of a table of more are seldom small enough to be read from it.
const MOST_ENDS: usize = 64;

/// The clients that read files, each made for the first file it reads, so that a query of files
/// here sets up neither.
pub struct Stores {
    /// The most requests of each in flight at once.
    at_once: usize,
    s3: Mutex<Option<Arc<S3>>>,
    /// The most files opened together that each keep the end they were opened by.
    ends: usize,
    /// `None` if a file at a URL is refused.
    web: Option<OnceLock<Arc<Web>>>,
}

/// A file to open.
enum Named<'a> {
    Here(ToOpen<'a>),
    S3(Arc<S3>, Object),
    Web(Arc<Web>, Address),
}

impl Default for Stores {
    /// Those of one query.
    fn default() -> Self {
        Self {
            ends: MOST_ENDS,
            ..Self::new(REMOTE_READS)
        }
    }
}

impl Stores {
    /// Those of a host that caches what it reads, `at_once` requests of each in flight: no file
    /// keeps its end, as the cache has a small one whole from the first read of it.
    #[doc(hidden)]
    pub fn new(at_once: usize) -> Self {
        Self {
            at_once,
            ends: 0,
            s3: Mutex::default(),
            web: Some(OnceLock::new()),
        }
    }

    /// Those of one query at a time, whose files are here or in S3 and at no URL.
    pub fn of_s3() -> Self {
        Self {
            web: None,
            ..Self::default()
        }
    }

    /// As [`Tables::open`], of tables whose files may also be in S3 or at URLs. Those are waited for
    /// `until` then, now and as a query reads them.
    pub fn open(&self, tables: Vec<Table>, until: &Until) -> WcolResult<Tables> {
        Tables::open_with(tables, |files| {
            let files = files.map(|file| self.named(file));
            let files = files.collect::<WcolResult<Vec<_>>>()?;
            // Files here are opened one after the other, without a thread.
            let at_once = match files.iter().all(|file| matches!(file, Named::Here(..))) {
                true => 1,
                false => REMOTE_READS,
            };
            let keep = files.len() <= self.ends;
            concurrent::map(&files, at_once, |file| match file {
                Named::Here(file) => OpenFile::here(*file),
                Named::S3(s3, object) => parquet(s3, object.clone(), keep, until),
                Named::Web(web, address) => parquet(web, address.clone(), keep, until),
            })
        })
    }

    /// Whether each file of `tables` is still what its name stands for. An error if a server, asked
    /// `until` then, does not say.
    pub fn is_current(&self, tables: &Tables, until: &Until) -> WcolResult<bool> {
        if !tables.current_here() {
            return Ok(false);
        }
        let elsewhere: Vec<_> = tables.elsewhere().collect();
        let current = concurrent::map(&elsewhere, REMOTE_READS, |file| file.is_current(until))?;
        Ok(current.into_iter().all(|current| current))
    }

    fn s3(&self) -> WcolResult<Arc<S3>> {
        let mut s3 = self.s3.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(s3) = &*s3 {
            return Ok(Arc::clone(s3));
        }
        let made = Arc::new(S3::new(Config::of_process()?, self.at_once));
        Ok(Arc::clone(s3.insert(made)))
    }

    fn named<'a>(&self, file: ToOpen<'a>) -> WcolResult<Named<'a>> {
        match elsewhere(file.path) {
            None => Ok(Named::Here(file)),
            Some(Elsewhere::S3(name)) => {
                let object = Object::parse(name)?;
                one_parquet_file(&object.key, &['*', '?'])?;
                Ok(Named::S3(self.s3()?, object))
            }
            Some(Elsewhere::Web(name)) => {
                let web = self.web.as_ref().ok_or_else(|| {
                    // Without its name, as a URL's query may be a signature.
                    let why = "a file at a URL is not read, only one on this machine or in S3: \
                               copy it to either first";
                    WcolError::new(ErrorClass::Refused, why)
                })?;
                let address = Address::parse(name)?;
                one_parquet_file(address.path(), &['*'])?;
                let web = web.get_or_init(|| Arc::new(Web::new(self.at_once)));
                Ok(Named::Web(Arc::clone(web), address))
            }
        }
    }

    /// What was asked of them all, if anything was.
    #[doc(hidden)]
    pub fn usage(&self) -> Option<Usage> {
        let s3 = self.s3.lock().unwrap_or_else(PoisonError::into_inner);
        let s3 = s3.as_ref().map(|s3| s3.usage());
        let web = self.web.as_ref().and_then(OnceLock::get);
        let web = web.map(|web| web.usage());
        s3.into_iter().chain(web).reduce(|a, b| a + b)
    }
}

/// Refuse a `path` that names many files, by any of `wild`, or one that is read as CSV or
/// Vortex.
fn one_parquet_file(path: &str, wild: &[char]) -> WcolResult<()> {
    let refused = |why| Err(WcolError::new(ErrorClass::Refused, why));
    if path.contains(wild) {
        return refused("a pattern of files in S3 or at a URL is not expanded: name each file");
    }
    if is_csv(Path::new(path)) {
        return refused(
            "a CSV file is read only from this machine, not from S3 or a URL: copy it here first",
        );
    }
    #[cfg(not(feature = "vortex"))]
    if is_vortex(Path::new(path)) {
        return Err(vortex_not_built());
    }
    #[cfg(feature = "vortex")]
    if is_vortex(Path::new(path)) {
        return refused(
            "a Vortex file is read only from this machine, not from S3 or a URL: copy it here first",
        );
    }
    Ok(())
}

/// Open Parquet `file` of `client`'s.
fn parquet<S: Store + 'static>(
    client: &Arc<Client<S>>,
    file: S::File,
    keep: bool,
    until: &Until,
) -> WcolResult<OpenFile> {
    let (file, footer) = open_parquet(client, file, keep, until)?;
    Ok(OpenFile {
        read: TableFile::Parquet(Arc::new(footer)),
        from: Place::Elsewhere {
            name: file.file.to_string(),
            file: Box::new(file),
        },
    })
}

/// Parquet `file` of `client`'s as it is now, and its footer. To `keep` the end that was read to
/// open it answers what lies in it without another request, as all of a small file does: it is kept
/// only where a whole column chunk does.
#[doc(hidden)]
pub fn open_parquet<S: Store>(
    client: &Arc<Client<S>>,
    file: S::File,
    keep: bool,
    until: &Until,
) -> WcolResult<(Ranges<S>, Plan)> {
    let (file, tail) = RemoteFile::open(client, file, TAIL_BYTES, until)?;
    let footer = footer(&file, &tail, until)?;
    let from = file.size() - tail.len() as u64;
    let is_read_from = keep && footer.chunks.iter().any(|chunk| chunk.pages.start >= from);
    let ranges = Ranges {
        file,
        end: if is_read_from { tail } else { Vec::new() },
        until: until.clone(),
    };
    Ok((ranges, footer))
}

/// The footer of `file`, which ends in `tail`.
fn footer<S: Store>(file: &RemoteFile<S>, tail: &[u8], until: &Until) -> WcolResult<Plan> {
    let named = |why: WcolError| why.context(file);
    let size = file.size();
    let at = (tail.last_chunk().ok_or_else(not_parquet))
        .and_then(|trailer| footer_range(trailer, size))
        .map_err(named)?;
    let tail_from = size - tail.len() as u64;
    let held = &tail[at.start.saturating_sub(tail_from) as usize..(at.end - tail_from) as usize];
    let footer = match tail_from.checked_sub(at.start) {
        None | Some(0) => Cow::Borrowed(held),
        Some(before) => {
            let mut bytes = vec![0; before as usize];
            file.read_exact_at(&mut bytes, at.start, until)
                .map_err(named)?;
            bytes.extend(held);
            Cow::Owned(bytes)
        }
    };
    plan_footer(&footer, size).map_err(|err| named(err.into()))
}

/// A `wcol-remote` file as a source the host reads by ranges. The trait is the host's and the
/// file `wcol-remote`'s, so the type that joins them is here; a read through it is the file's own.
#[doc(hidden)]
pub struct Ranges<S: Store> {
    file: RemoteFile<S>,
    /// The last bytes of that version, if any are kept.
    end: Vec<u8>,
    /// What it was opened until: a read that is not told otherwise is waited for until then too.
    until: Until,
}

impl<S: Store> std::fmt::Debug for Ranges<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.file, f)
    }
}

impl<S: Store> RangeRead for Ranges<S> {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        self.read_until(buf, offset, &self.until)
    }
}

impl<S: Store> RemoteVersion for Ranges<S> {
    fn identity(&self) -> &str {
        self.file.identity()
    }

    fn size(&self) -> u64 {
        self.file.size()
    }

    fn is_current(&self, until: &Until) -> WcolResult<bool> {
        self.file.is_current(until)
    }

    fn held_bytes(&self) -> u64 {
        self.end.len() as u64
    }

    fn read_until(&self, buf: &mut [u8], offset: u64, until: &Until) -> WcolResult<()> {
        let kept = (offset.checked_sub(self.size() - self.held_bytes()))
            .and_then(|at| self.end.get(at as usize..)?.get(..buf.len()));
        match kept {
            Some(kept) => {
                buf.copy_from_slice(kept);
                Ok(())
            }
            None => self.file.read_exact_at(buf, offset, until),
        }
    }
}
