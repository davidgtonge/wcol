//! An Iceberg position-delete file: a Parquet file of data files' paths and the positions of
//! their deleted rows.

use crate::plan::refusal::bad_input;

use wcol_data::batch::WcolColumn;
use wcol_data::catalog::PhysicalType;
use wcol_data::error::{WcolError, WcolResult};
use wcol_exec::tasks::scan::program::scanner::{describe, RowGroupAt};
use wcol_iceberg::Room;
use wcol_parquet::footer::{metadata_range, Footer, FooterError};
use wcol_parquet::footer_plan::{self, Plan};
use wcol_parquet::{
    bytes_for, footer_budgets, plan_footer, Action, Batch, Config, Event, Fusion, Scanner,
};

use crate::plan::iceberg_table::classed;

/// The field ids Iceberg reserves for a position-delete file's columns.
const PATH: i32 = 2_147_483_546;
const POSITION: i32 = 2_147_483_545;
const BATCH_ROWS: usize = 8192;
const READ_BYTES: usize = 256 << 10;

/// Add the rows the position-delete file `bytes`, of `records` of them, deletes of the data
/// files `paths`, sorted, to `deleted`, at each index `paths` gives them: a table may name a file
/// twice. Reading it takes from `room`.
pub fn position_rows(
    bytes: &[u8],
    records: u64,
    paths: &[(&[u8], usize)],
    room: Room,
    deleted: &mut [Vec<u64>],
) -> WcolResult<()> {
    let tail = bytes
        .last_chunk()
        .ok_or_else(|| malformed("is cut short"))?;
    let at = metadata_range(bytes.len() as u64, tail).map_err(bad_footer)?;
    let metadata = &bytes[at.start as usize..at.end as usize];
    let plan = plan_footer(metadata, bytes.len() as u64)?;
    if plan.rows != records {
        return Err(malformed("has other rows than its manifest counts"));
    }
    let [path, position] = path_and_position(&plan)?;
    let columns = vec![path.min(position), path.max(position)];
    let (path, position) = (usize::from(path > position), usize::from(position > path));
    let row_groups: Vec<usize> = (0..plan.row_groups.len()).collect();
    let pages = plan.chunks.iter().map(|chunk| chunk.pages).collect();
    let footer = Footer::new(plan.leaves, plan.row_groups, pages).map_err(bad_footer)?;
    let names: Vec<String> = (footer.leaves().iter())
        .map(|leaf| leaf.name.clone())
        .collect();
    let places: Vec<RowGroupAt> = (0..row_groups.len() as u32)
        .map(|row_group| RowGroupAt {
            source: 0,
            row_group,
        })
        .collect();
    // Of no source: a delete file is not one of the job's.
    let unreadable = |error| {
        let why = describe(error, &names, &places);
        WcolError::new(why.class(), why.to_string())
    };
    let budgets = footer_budgets(&footer, &columns).map_err(&unreadable)?;
    let config = Config {
        columns,
        batch_rows: BATCH_ROWS,
        page_bytes: budgets.page_bytes,
        dictionary_bytes: budgets.dictionary_bytes,
        string_bytes: budgets.string_bytes,
        window: 1,
        ahead: 0,
        read_bytes: READ_BYTES,
        gap_bytes: 0,
        header_bytes: wcol_parquet::HEADER_BYTES,
        queued_row_groups: 1,
    };
    let scanner_bytes = bytes_for(&footer, &config).map_err(&unreadable)?;
    room.less(scanner_bytes as u64).map_err(classed)?;
    let mut scanner = Scanner::new(footer, config, Fusion::default()).map_err(&unreadable)?;
    let mut given = 0;
    let mut event = Event::Poll;
    loop {
        event = match scanner.step(event) {
            Action::Read { op, offset, len } => {
                let page = usize::try_from(offset)
                    .ok()
                    .and_then(|at| bytes.get(at..)?.get(..len));
                let page = page.ok_or_else(|| malformed("is cut short"))?;
                let buffer = scanner.read_buffer(op).expect("the read just asked for");
                buffer.copy_from_slice(page);
                Event::Done(op)
            }
            Action::Batch(batch) => {
                add_rows(&batch, path, position, paths, deleted)?;
                Event::Poll
            }
            Action::NeedRowGroups { room } => {
                let some = &row_groups[given..row_groups.len().min(given + room)];
                given += some.len();
                match some {
                    [] => Event::NoMoreRowGroups,
                    some => Event::RowGroups(some),
                }
            }
            Action::Wait => return Err("a scan of bytes in memory waits on nothing".into()),
            Action::Done => return Ok(()),
            // It opened with the room the footer's bounds give.
            Action::NeedRoom(need) => return Err(unreadable(need.into())),
            Action::Failed(error) => return Err(unreadable(error)),
        };
    }
}

/// The leaves of a position-delete file's paths and positions. A path of another type than text
/// would name no data file, and its rows would stay.
fn path_and_position(file: &Plan) -> WcolResult<[usize; 2]> {
    let leaf = |id| file.field_ids.iter().position(|&at| at == Some(id));
    let (Some(path), Some(position)) = (leaf(PATH), leaf(POSITION)) else {
        return Err(malformed("lacks a column of positions or of paths"));
    };
    match file.leaves[path].physical {
        PhysicalType::ByteArray => Ok([path, position]),
        _ => Err(malformed("has paths that are not text")),
    }
}

fn add_rows(
    batch: &Batch<'_>,
    path: usize,
    position: usize,
    paths: &[(&[u8], usize)],
    deleted: &mut [Vec<u64>],
) -> WcolResult<()> {
    let files = batch.column(path, 0);
    let positions = batch.column(position, 1);
    // Rows are sorted by path, so most are of the file before's.
    let mut last: (&[u8], &[(&[u8], usize)]) = (&[], &[]);
    for row in 0..batch.rows {
        if positions.present()[row] == 0 || files.present()[row] == 0 {
            return Err(malformed("has a row without its path or position"));
        }
        let position = match positions {
            WcolColumn::I64 { values, .. } => Some(values.get(row)),
            WcolColumn::DictId {
                ids, dictionary, ..
            } => dictionary.as_entries().int(ids[row] as usize),
            _ => None,
        };
        let position = position.and_then(|position| u64::try_from(position).ok());
        let position = position.ok_or_else(|| malformed("has a position that is not a row's"))?;
        let file = files.text(row);
        if last.0 != file {
            let from = paths.partition_point(|(path, _)| *path < file);
            let named = paths[from..].partition_point(|(path, _)| *path == file);
            last = (file, &paths[from..][..named]);
        }
        for &(_, at) in last.1 {
            deleted[at].push(position);
        }
    }
    Ok(())
}

fn bad_footer(error: FooterError) -> WcolError {
    footer_plan::FooterPlanError::from(error).into()
}

fn malformed(what: &str) -> WcolError {
    bad_input(format!("the file {what}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::iceberg_files::without_rows;
    use wcol_data::error::ErrorClass;
    use wcol_iceberg::{Column, ColumnType};

    /// A damaged file is whoever sent it to mend, and one WCOL does not read is refused.
    #[test]
    fn a_delete_file_that_cannot_be_read_says_whose_fault_it_is() {
        let file = include_bytes!("../../../../tests/fixtures/iceberg/deletes/positions.parquet");
        let read = |file: &[u8]| {
            position_rows(file, 7, &[], Room::WHOLE, &mut [])
                .map_err(|error| (error.class(), error.to_string()))
        };
        assert_eq!(read(file), Ok(()));
        let mut damaged = file.to_vec();
        damaged[25] ^= 0xff;
        assert_eq!(
            read(&damaged),
            Err((
                ErrorClass::BadInput,
                "column 'file_path' in row group 0, page at byte 4 of the file: its data \
                 ends before all the values it says it holds"
                    .to_string()
            ))
        );
        // The codec after a chunk's path in the footer: Snappy's code to LZ4_RAW's.
        let codec = b"file_path\x15\x02";
        let at = file.windows(codec.len()).position(|at| at == codec);
        let mut lz4 = file.to_vec();
        lz4[at.unwrap() + codec.len() - 1] = 7 << 1;
        assert_eq!(
            read(&lz4),
            Err((
                ErrorClass::Refused,
                "column 'file_path' in row group 0: it is compressed with LZ4, which \
                 WCOL does not read"
                    .to_string()
            ))
        );
    }

    #[test]
    fn a_delete_file_of_paths_that_are_not_text_is_malformed() {
        let file = |path| {
            let column = |id, column_type| Column {
                id,
                name: String::new(),
                required: true,
                column_type,
                initial_default: None,
            };
            without_rows(&[column(POSITION, ColumnType::Long), column(PATH, path)])
        };
        assert_eq!(
            path_and_position(&file(ColumnType::String)).unwrap(),
            [1, 0]
        );
        let error = path_and_position(&file(ColumnType::Long)).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput, "{error}");
    }
}
