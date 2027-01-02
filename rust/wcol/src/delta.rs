//! A Delta table in a folder on this machine: its log is read here, as the planner asks for it
//! (`wcol_plan::plan::delta_table`), and its data files are then a table's files as any others are.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_host::file_at::{read_exact_at, storage_failed};
use wcol_plan::plan::delta_table::{read_table, DeltaRead, DeltaTable, LOG};
use wcol_plan::plan::iceberg_table::MetadataFile;
use wcol_plan::plan::TableFile;

use crate::open_file::{is_elsewhere, path_failed, OpenFile};
use crate::query::Table;

/// The most bytes of a table's log and deleted rows that are read, all of which are held at once.
const METADATA_MAX_BYTES: u64 = 64 << 20;

/// The newest version, when it was opened, of the table in a folder.
pub(crate) struct DeltaFolder {
    folder: PathBuf,
    table: DeltaTable,
}

impl DeltaFolder {
    /// The Delta table in the folder that `table` names, if it names one, whose data files are then
    /// its files.
    pub fn find(table: &mut Table) -> WcolResult<Option<Self>> {
        let [folder] = table.files.as_slice() else {
            return Ok(None);
        };
        if is_elsewhere(folder) || !folder.join(LOG).is_dir() {
            return Ok(None);
        }
        let folder = folder.clone();
        let read = newest(&folder).map_err(|why| why.context(folder.display()))?;
        table.files = read.files().map(|file| folder.join(file)).collect();
        Ok(Some(Self {
            folder,
            table: read,
        }))
    }

    /// `files`, its data files, each as the table has it. Without any, one without rows: a table of
    /// a job has a file, and this one's last commit is a file that is there.
    pub fn data_files(&self, files: Vec<OpenFile>) -> WcolResult<Vec<OpenFile>> {
        if files.is_empty() {
            let none = TableFile::Parquet(Arc::new(self.table.without_rows()));
            return Ok(vec![OpenFile::unread(
                self.folder.join(self.table.commit()),
                none,
            )?]);
        }
        let read: Vec<TableFile> = files.iter().map(|open| open.read.clone()).collect();
        let read =
            (self.table.data_files(&read)).map_err(|why| why.context(self.folder.display()))?;
        let from = files.into_iter().map(|open| open.from);
        Ok(from
            .zip(read)
            .map(|(from, read)| OpenFile { read, from })
            .collect())
    }

    /// The commit that will make its next version.
    pub fn next_commit(&self) -> PathBuf {
        self.folder.join(self.table.next_commit())
    }
}

/// The newest version of the table in `folder`.
fn newest(folder: &Path) -> WcolResult<DeltaTable> {
    let names = names(&folder.join(LOG))?;
    let mut read: Vec<Vec<u8>> = Vec::new();
    let mut left = METADATA_MAX_BYTES;
    loop {
        let bytes: Vec<&[u8]> = read.iter().map(Vec::as_slice).collect();
        match read_table(&names, &bytes)? {
            DeltaRead::Whole(table) => return Ok(table),
            DeltaRead::Next(files) => {
                for file in &files {
                    read.push(metadata(folder, file, &mut left)?);
                }
            }
        }
    }
}

/// The names in the folder `log`. One that is not text is of nothing that a table's log has.
fn names(log: &Path) -> WcolResult<Vec<String>> {
    let failed = |err| path_failed(log, err);
    let mut names = Vec::new();
    for entry in fs::read_dir(log).map_err(failed)? {
        names.extend(entry.map_err(failed)?.file_name().into_string());
    }
    Ok(names)
}

/// The bytes of `file`, in `folder`, which are taken from the `left` that may be read.
fn metadata(folder: &Path, file: &MetadataFile, left: &mut u64) -> WcolResult<Vec<u8>> {
    let path = folder.join(&file.path);
    let failed = |err| path_failed(&path, err);
    let open = File::open(&path).map_err(failed)?;
    let size = open.metadata().map_err(failed)?.len();
    let (offset, len) = file.range.unwrap_or((0, size));
    if offset.checked_add(len).is_none_or(|end| end > size) {
        let why = format!("{} ends before the deleted rows it is to hold", file.path);
        return Err(WcolError::new(ErrorClass::BadInput, why));
    }
    *left = left.checked_sub(len).ok_or_else(|| {
        let most = METADATA_MAX_BYTES >> 20;
        let why = format!("WCOL reads at most {most} MiB of a table's log and deleted rows");
        WcolError::new(ErrorClass::Refused, why)
    })?;
    let mut bytes = vec![0; len as usize];
    read_exact_at(&open, &mut bytes, offset).map_err(|err| storage_failed(&file.path, err))?;
    Ok(bytes)
}
