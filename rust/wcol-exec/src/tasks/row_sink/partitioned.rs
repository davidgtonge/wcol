//! Parquet export split by output values (`partitionBy`): one file per distinct value of the
//! partition columns, under a Hive path such as `EventDate=15887/`.
//!
//! The sink writes several files through one output port, so its bytes are frames that the
//! host splits into objects without reading Parquet. Every integer is little-endian:
//!
//! - `OPEN`  `u8 1, u32 slot, u32 len, path`: a new file under `path` (`Name=value/...`).
//! - `DATA`  `u8 2, u32 slot, u32 len, bytes`: the next bytes of that file.
//! - `CLOSE` `u8 3, u32 slot, u64 rows`: the file is complete.
//!
//! A slot names one file for the life of the task; slots are never reused. At most
//! [`MAX_OPEN_FILES`] are open at once. A new value past that closes the least recently used
//! file, and a later row with the closed value starts another file in the same directory, so
//! clustered data writes few files and scattered data writes more, smaller ones. Partition
//! columns are not stored in the files: their values are in the path, as Hive, Spark and
//! DuckDB write them.

use std::collections::HashMap;

use crate::kernels::project::ProjectOp;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{Entry, OwnedWcolBatch, SelectionMask, WcolColumn};

use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};

pub const FRAME_OPEN: u8 = 1;
pub const FRAME_DATA: u8 = 2;
pub const FRAME_CLOSE: u8 = 3;

/// Files open at once. The host stages one 5 MiB multipart part for each.
pub const MAX_OPEN_FILES: usize = 8;
/// Files one task may write. Past this the values are too scattered to export this way.
pub const MAX_FILES: u32 = 4096;

/// One value in a partition path, read from a final output column.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PartitionValue<'a> {
    Null,
    Int(i64),
    Bytes(&'a [u8]),
}

/// The path segment for one value: Hive's null marker, an integer in decimal, or bytes with
/// everything but `A-Z a-z 0-9 - _ .` percent-encoded (so `/` is `%2F` and `=` is `%3D`).
pub fn partition_path_value(value: PartitionValue<'_>) -> String {
    match value {
        PartitionValue::Null => "__HIVE_DEFAULT_PARTITION__".to_string(),
        PartitionValue::Int(value) => value.to_string(),
        PartitionValue::Bytes(bytes) => percent_encode(bytes),
    }
}

fn percent_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len());
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.') {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

struct OpenFile {
    slot: u32,
    encode: ParquetEncode,
    rows: u64,
    last_used: u64,
}

pub struct PartitionedParquetEncode {
    file_columns: Vec<ParquetSinkColumn>,
    config: ParquetEncodeConfig,
    /// Batch column ids of the partition columns, in `partitionBy` order, and their names.
    partition_ids: Vec<u32>,
    partition_names: Vec<String>,
    /// Column ids written to each file: the output columns less the partition columns.
    project: ProjectOp,
    open: HashMap<String, OpenFile>,
    next_slot: u32,
    clock: u64,
    frames: Vec<u8>,
}

impl PartitionedParquetEncode {
    /// `columns` and `ids` are the output columns and their batch column ids, in order;
    /// `partition` holds ordinals into them.
    pub fn open(
        columns: Vec<ParquetSinkColumn>,
        ids: &[u32],
        partition: &[u32],
        config: ParquetEncodeConfig,
    ) -> WcolResult<Self> {
        if columns.len() != ids.len() {
            return Err("partitioned sink columns and ids differ in length".into());
        }
        let partition: Vec<usize> = partition.iter().map(|&p| p as usize).collect();
        if partition.is_empty() || partition.iter().any(|&p| p >= columns.len()) {
            return Err("partitionBy names no output column".into());
        }
        if partition.len() >= columns.len() {
            return Err("partitionBy leaves no column to write".into());
        }
        if config.row_group_bytes > 0 {
            return Err("a partitioned file's row groups end with each write".into());
        }
        let keep: Vec<usize> = (0..columns.len())
            .filter(|i| !partition.contains(i))
            .collect();
        let file_columns = keep.iter().map(|&i| columns[i].clone()).collect();
        // Validates the file schema once, before any row arrives.
        ParquetEncode::open_typed(Vec::clone(&file_columns), config)?;
        Ok(Self {
            file_columns,
            config,
            partition_ids: partition.iter().map(|&p| ids[p]).collect(),
            partition_names: partition
                .iter()
                .map(|&p| percent_encode(columns[p].name.as_bytes()))
                .collect(),
            project: ProjectOp::from_columns(keep.iter().map(|&i| ids[i]).collect())?,
            open: HashMap::new(),
            next_slot: 0,
            clock: 0,
            frames: Vec::new(),
        })
    }

    /// Append the batch's selected rows to their partitions' files, opening and closing
    /// files as needed. Their frames wait for [`Self::take_output`].
    pub fn push_rows(&mut self, batch: &OwnedWcolBatch) -> WcolResult<()> {
        if batch.row_count() == 0 {
            return Ok(());
        }
        let partitions = self.partitions(batch)?;
        let mut col_view = Vec::new();
        let mut file_rows = self
            .project
            .project(&batch.view_with(&mut col_view), batch.selection_mask())?;
        for (path, mask) in partitions {
            let selected = mask.selected_count();
            file_rows.set_selection_mask(mask);
            let file = self.file_for(&path)?;
            file.encode.push_rows(&file_rows)?;
            file.rows += selected;
            let slot = file.slot;
            self.take_data(&path, slot);
        }
        self.release_held()
    }

    /// The batch's selected rows by partition, in the order their first rows come: each one's
    /// path, formatted once, and which rows are its.
    fn partitions(&self, batch: &OwnedWcolBatch) -> WcolResult<Vec<(String, SelectionMask)>> {
        let selected = batch.effective_selection_mask();
        let mut col_view = Vec::new();
        let view = batch.view_with(&mut col_view);
        let columns = self
            .partition_ids
            .iter()
            .map(|id| {
                view.columns
                    .iter()
                    .find(|col| col.column() == *id)
                    .ok_or_else(|| format!("partition column {id} is not in the batch"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut partitions = Vec::new();
        let mut at_key: HashMap<Vec<PartitionValue<'_>>, usize> = HashMap::new();
        let mut key = Vec::with_capacity(columns.len());
        for row in (0..view.row_count).filter(|&row| selected.is_selected(row)) {
            key.clear();
            for col in &columns {
                key.push(cell(col, row)?);
            }
            let at = match at_key.get(key.as_slice()) {
                Some(&at) => at,
                None => {
                    partitions.push((self.path(&key), SelectionMask::with_rows(view.row_count)));
                    at_key.insert(key.clone(), partitions.len() - 1);
                    partitions.len() - 1
                }
            };
            partitions[at].1.set_selected(row, true);
        }
        Ok(partitions)
    }

    /// The Hive path of the partition whose values are `key`.
    fn path(&self, key: &[PartitionValue<'_>]) -> String {
        let segment = |(name, &value): (&String, &PartitionValue<'_>)| {
            format!("{name}={}", partition_path_value(value))
        };
        let segments: Vec<_> = self.partition_names.iter().zip(key).map(segment).collect();
        segments.join("/")
    }

    /// The open file for `path`, opening one (and closing the least recently used) if needed.
    fn file_for(&mut self, path: &str) -> WcolResult<&mut OpenFile> {
        self.clock += 1;
        if !self.open.contains_key(path) {
            if self.open.len() >= MAX_OPEN_FILES {
                let oldest = self
                    .open
                    .iter()
                    .min_by_key(|(_, file)| file.last_used)
                    .map(|(path, _)| path.clone())
                    .ok_or("no open file to close")?;
                self.close(&oldest)?;
            }
            if self.next_slot >= MAX_FILES {
                return Err(WcolError::new(
                    ErrorClass::Refused,
                    format!(
                        "partitionBy needs more than {MAX_FILES} files on one task: its values are too scattered"
                    ),
                ));
            }
            let slot = self.next_slot;
            self.next_slot += 1;
            let encode = ParquetEncode::open_typed(self.file_columns.clone(), self.config)?;
            self.frame_header(FRAME_OPEN, slot);
            self.frame_bytes(path.as_bytes())?;
            self.open.insert(
                path.to_string(),
                OpenFile {
                    slot,
                    encode,
                    rows: 0,
                    last_used: 0,
                },
            );
        }
        let clock = self.clock;
        let file = self.open.get_mut(path).ok_or("partition file vanished")?;
        file.last_used = clock;
        Ok(file)
    }

    /// While the open files hold more than the budget, write the largest one's rows out.
    fn release_held(&mut self) -> WcolResult<()> {
        loop {
            let held: usize = self
                .open
                .values()
                .map(|file| file.encode.held_bytes())
                .sum();
            if held <= self.config.held_bytes {
                return Ok(());
            }
            let Some((path, slot)) = self
                .open
                .iter()
                .max_by_key(|(_, file)| file.encode.held_bytes())
                .map(|(path, file)| (path.clone(), file.slot))
            else {
                return Ok(());
            };
            if let Some(file) = self.open.get_mut(&path) {
                file.encode.write_held_rows()?;
            }
            self.take_data(&path, slot);
        }
    }

    fn close(&mut self, path: &str) -> WcolResult<()> {
        let Some(mut file) = self.open.remove(path) else {
            return Ok(());
        };
        file.encode.finish_file()?;
        self.data_frame(&mut file.encode, file.slot);
        self.frame_header(FRAME_CLOSE, file.slot);
        self.frames.extend_from_slice(&file.rows.to_le_bytes());
        Ok(())
    }

    /// Close every open file, in slot order. Nothing may be pushed after.
    pub fn finish(&mut self) -> WcolResult<()> {
        let mut paths: Vec<(u32, String)> = self
            .open
            .iter()
            .map(|(path, file)| (file.slot, path.clone()))
            .collect();
        paths.sort_unstable();
        for (_, path) in paths {
            self.close(&path)?;
        }
        Ok(())
    }

    /// Move the frames not yet taken onto the end of `out`.
    pub fn take_output(&mut self, out: &mut Vec<u8>) {
        out.append(&mut self.frames);
    }

    fn take_data(&mut self, path: &str, slot: u32) {
        if let Some(mut file) = self.open.remove(path) {
            self.data_frame(&mut file.encode, slot);
            self.open.insert(path.to_string(), file);
        }
    }

    /// One `DATA` frame with whatever `encode` has written since it was last taken.
    fn data_frame(&mut self, encode: &mut ParquetEncode, slot: u32) {
        let header = self.frames.len();
        self.frame_header(FRAME_DATA, slot);
        let len_at = self.frames.len();
        self.frames.extend_from_slice(&[0; 4]);
        encode.take_output(&mut self.frames);
        let len = self.frames.len() - len_at - 4;
        if len == 0 {
            self.frames.truncate(header);
        } else {
            self.frames[len_at..len_at + 4].copy_from_slice(&(len as u32).to_le_bytes());
        }
    }

    fn frame_header(&mut self, tag: u8, slot: u32) {
        self.frames.push(tag);
        self.frames.extend_from_slice(&slot.to_le_bytes());
    }

    fn frame_bytes(&mut self, bytes: &[u8]) -> WcolResult<()> {
        let len = u32::try_from(bytes.len()).map_err(|_| "partition path too long")?;
        self.frames.extend_from_slice(&len.to_le_bytes());
        self.frames.extend_from_slice(bytes);
        Ok(())
    }
}

fn cell<'a>(col: &WcolColumn<'a>, row: usize) -> WcolResult<PartitionValue<'a>> {
    // A float column is refused even where its row is NULL.
    if matches!(col, WcolColumn::F64 { .. }) {
        return Err(floats_refused());
    }
    match col.entry(row)? {
        None => Ok(PartitionValue::Null),
        Some(Entry::Int(value)) => Ok(PartitionValue::Int(value)),
        Some(Entry::Bytes(bytes)) => Ok(PartitionValue::Bytes(bytes)),
        Some(Entry::Float(_)) => Err(floats_refused()),
    }
}

fn floats_refused() -> WcolError {
    WcolError::new(
        ErrorClass::Refused,
        "partitionBy on a floating-point column is not supported",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::OwnedColumn;

    #[test]
    fn path_values_are_hive_segments() {
        assert_eq!(
            partition_path_value(PartitionValue::Null),
            "__HIVE_DEFAULT_PARTITION__"
        );
        assert_eq!(partition_path_value(PartitionValue::Int(-42)), "-42");
        assert_eq!(
            partition_path_value(PartitionValue::Bytes(b"a/b=c d.e_f-g")),
            "a%2Fb%3Dc%20d.e_f-g"
        );
        assert_eq!(
            partition_path_value(PartitionValue::Bytes("é".as_bytes())),
            "%C3%A9"
        );
    }

    /// Rows go to a partition by all its values, NULL one of them, in the order the partitions'
    /// first rows come; rows the batch does not select go to none.
    #[test]
    fn rows_are_grouped_by_every_partition_value() {
        use wcol_data::catalog::{Logical, PhysicalType};
        let column = |name: &str, physical| ParquetSinkColumn {
            name: name.into(),
            optional: true,
            physical,
            type_length: 0,
            logical: Logical::None,
            field_id: None,
        };
        let columns = vec![
            column("day", PhysicalType::Int64),
            column("v", PhysicalType::Int64),
            column("kind", PhysicalType::ByteArray),
        ];
        let config = ParquetEncodeConfig::default();
        let sink = PartitionedParquetEncode::open(columns, &[0, 1, 2], &[0, 2], config).unwrap();
        let mut columns = vec![
            OwnedColumn::i64(0, vec![1, 0, 1, 1, 9, 0], vec![1, 0, 1, 1, 1, 0]),
            OwnedColumn::i64(1, (0..6).collect(), vec![1; 6]),
        ];
        let kinds = b"abbaab".to_vec();
        columns.push(OwnedColumn::utf8(2, (0..=6).collect(), kinds, vec![1; 6]));
        let mut batch = OwnedWcolBatch::of_columns(columns).unwrap();
        let mut selected = SelectionMask::all(6);
        selected.set_selected(4, false);
        batch.set_selection_mask(selected);
        let found = sink.partitions(&batch).unwrap();
        let rows = |mask: &SelectionMask| (0..6).filter(|&r| mask.is_selected(r)).collect();
        let found: Vec<(&str, Vec<usize>)> = found
            .iter()
            .map(|(path, mask)| (path.as_str(), rows(mask)))
            .collect();
        let expected = [
            ("day=1/kind=a", vec![0, 3]),
            ("day=__HIVE_DEFAULT_PARTITION__/kind=b", vec![1, 5]),
            ("day=1/kind=b", vec![2]),
        ];
        assert_eq!(found, expected);
    }
}
