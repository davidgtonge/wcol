//! A query's files in S3 and at URLs (`docs/command.md`, "Files in S3 and at URLs"), read through
//! `wcol-remote`. For the `wcol` command, whose user names the files: a program may be given names
//! by others, and this process has credentials and reaches servers that they may not.

use std::borrow::Cow;
use std::path::Path;
use std::sync::Arc;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_parquet::{plan_footer, Plan};
use wcol_plan::plan::TableFile;
use wcol_remote::client::{Client, Store, Usage};
use wcol_remote::concurrent;
use wcol_remote::s3::{Config, Object, S3};
use wcol_remote::web::{Address, Web};
use wcol_remote::RemoteFile;

use crate::native_job::{footer_range, is_csv, not_parquet};
use crate::query::{is_elsewhere, OpenFile, Place, Table, Tables, REMOTE_READS};
use crate::run_native::RangeRead;

/// How much of a file's end is read to open it: most footers, in the first request.
const TAIL_BYTES: u64 = 64 << 10;

/// The clients that read a query's files, each made for the first file it reads, so that a query
/// of files here sets up neither.
#[derive(Default)]
pub(crate) struct Stores {
    s3: Option<Arc<S3>>,
    web: Option<Arc<Web>>,
}

/// A file to open.
enum Named<'a> {
    Here(&'a Path, bool),
    S3(Arc<S3>, Object),
    Web(Arc<Web>, Address),
}

/// As [`Tables::open`], of tables whose files may also be in S3 or at URLs, and what reads those.
pub(crate) fn open(tables: Vec<Table>) -> WcolResult<(Tables, Stores)> {
    let mut stores = Stores::default();
    let tables = Tables::open_with(tables, |files| {
        let files = files.map(|(path, uncut)| stores.named(path, uncut));
        let files = files.collect::<WcolResult<Vec<_>>>()?;
        // Files here are opened one after the other, without a thread.
        let at_once = match files.iter().all(|file| matches!(file, Named::Here(..))) {
            true => 1,
            false => REMOTE_READS,
        };
        concurrent::map(&files, at_once, |file| match file {
            Named::Here(path, uncut) => OpenFile::here(path, *uncut),
            Named::S3(s3, object) => parquet(s3, object.clone()),
            Named::Web(web, address) => parquet(web, address.clone()),
        })
    })?;
    Ok((tables, stores))
}

impl Stores {
    fn named<'a>(&mut self, path: &'a Path, uncut: bool) -> WcolResult<Named<'a>> {
        let Some(name) = path.to_str().filter(|_| is_elsewhere(path)) else {
            return Ok(Named::Here(path, uncut));
        };
        if !name.to_ascii_lowercase().starts_with("http") {
            let object = Object::parse(name)?;
            one_parquet_file(&object.key, &['*', '?'])?;
            let s3 = match &self.s3 {
                Some(s3) => s3,
                None => {
                    let config = Config::of_process()?;
                    self.s3.insert(Arc::new(S3::new(config, REMOTE_READS)))
                }
            };
            return Ok(Named::S3(Arc::clone(s3), object));
        }
        let address = Address::parse(name)?;
        one_parquet_file(address.path(), &['*'])?;
        let web = self
            .web
            .get_or_insert_with(|| Arc::new(Web::new(REMOTE_READS)));
        Ok(Named::Web(Arc::clone(web), address))
    }

    /// What was asked of them all, if anything was.
    pub fn usage(&self) -> Option<Usage> {
        let s3 = self.s3.iter().map(|s3| s3.usage());
        let web = self.web.iter().map(|web| web.usage());
        s3.chain(web).reduce(|a, b| a + b)
    }
}

/// Refuse a `path` that names many files, by any of `wild`, or one that is read as CSV.
fn one_parquet_file(path: &str, wild: &[char]) -> WcolResult<()> {
    let refused = |why| Err(WcolError::new(ErrorClass::Refused, why));
    if path.contains(wild) {
        return refused("a pattern of files in S3 or at a URL is not expanded: name each file");
    }
    if is_csv(Path::new(path)) {
        return refused("a CSV file is read only from this machine, not from S3 or a URL");
    }
    Ok(())
}

/// Open Parquet `file` of `client`'s.
fn parquet<S: Store + 'static>(client: &Arc<Client<S>>, file: S::File) -> WcolResult<OpenFile> {
    let (file, footer) = open_parquet(client, file)?;
    Ok(OpenFile {
        read: TableFile::Parquet(Arc::new(footer)),
        from: Place::Elsewhere(Box::new(file)),
    })
}

/// Parquet `file` of `client`'s as it is now, and its footer.
pub fn open_parquet<S: Store>(
    client: &Arc<Client<S>>,
    file: S::File,
) -> WcolResult<(RemoteFile<S>, Plan)> {
    let (file, tail) = RemoteFile::open(client, file, TAIL_BYTES)?;
    let footer = footer(&file, &tail)?;
    Ok((file, footer))
}

/// The footer of `file`, which ends in `tail`.
fn footer<S: Store>(file: &RemoteFile<S>, tail: &[u8]) -> WcolResult<Plan> {
    let bad = |why: String| WcolError::new(ErrorClass::BadInput, format!("{file}: {why}"));
    let size = file.size();
    let at = (tail.last_chunk().ok_or_else(not_parquet))
        .and_then(|trailer| footer_range(*trailer, size))
        .map_err(|why| bad(why.to_string()))?;
    let tail_from = size - tail.len() as u64;
    let held = &tail[at.start.saturating_sub(tail_from) as usize..(at.end - tail_from) as usize];
    let footer = match tail_from.checked_sub(at.start) {
        None | Some(0) => Cow::Borrowed(held),
        Some(before) => {
            let mut bytes = vec![0; before as usize];
            file.read_exact_at(&mut bytes, at.start)?;
            bytes.extend(held);
            Cow::Owned(bytes)
        }
    };
    plan_footer(&footer, size).map_err(|err| bad(format!("{err:?}")))
}

impl<S: Store> RangeRead for RemoteFile<S> {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        RemoteFile::read_exact_at(self, buf, offset)
    }
}
