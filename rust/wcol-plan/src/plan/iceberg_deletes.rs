//! An Iceberg position-delete file: a Parquet file of data files' paths and the positions of
//! their deleted rows.

use std::collections::HashMap;

use wcol_data::batch::WcolColumn;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_parquet::footer::{metadata_range, Footer, FooterError};
use wcol_parquet::footer_plan;
use wcol_parquet::{bytes_for, footer_budgets, plan_footer, Action, Batch, Config, Event, Scanner};

/// The field ids Iceberg reserves for a position-delete file's columns.
const PATH: i32 = 2_147_483_546;
const POSITION: i32 = 2_147_483_545;
/// The memory reading one file may take, in the coordinator, beside the file itself.
const MAX_SCAN_BYTES: usize = 48 << 20;
const BATCH_ROWS: usize = 8192;
const READ_BYTES: usize = 256 << 10;

/// Add the rows the position-delete file `bytes`, of `records` of them, deletes of the data
/// files `paths` to `deleted`, at the index `paths` gives each.
pub fn position_rows(
    bytes: &[u8],
    records: u64,
    paths: &HashMap<&[u8], usize>,
    deleted: &mut [Vec<u64>],
) -> WcolResult<()> {
    let tail = bytes
        .last_chunk()
        .ok_or_else(|| malformed("is cut short"))?;
    let at = metadata_range(bytes.len() as u64, tail).map_err(bad_footer)?;
    let metadata = &bytes[at.start as usize..at.end as usize];
    let plan = plan_footer(metadata, bytes.len() as u64).map_err(WcolError::from)?;
    if plan.rows != records {
        return Err(malformed("has other rows than its manifest counts"));
    }
    let leaf = |id| plan.field_ids.iter().position(|&at| at == Some(id));
    let (Some(path), Some(position)) = (leaf(PATH), leaf(POSITION)) else {
        return Err(malformed("lacks a column of positions or of paths"));
    };
    let columns = vec![path.min(position), path.max(position)];
    let (path, position) = (usize::from(path > position), usize::from(position > path));
    let row_groups: Vec<usize> = (0..plan.row_groups.len()).collect();
    let pages = plan.chunks.iter().map(|chunk| chunk.pages).collect();
    let footer = Footer::new(plan.leaves, plan.row_groups, pages).map_err(bad_footer)?;
    let budgets = footer_budgets(&footer, &columns).map_err(unreadable)?;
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
    if bytes_for(&footer, &config).map_err(unreadable)? > MAX_SCAN_BYTES {
        return Err(WcolError::new(
            ErrorClass::Refused,
            "a position-delete file of row groups too large to read while planning",
        ));
    }
    let mut scanner = Scanner::new(footer, config).map_err(unreadable)?;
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
            Action::Failed(error) => return Err(unreadable(error)),
        };
    }
}

fn add_rows(
    batch: &Batch<'_>,
    path: usize,
    position: usize,
    paths: &HashMap<&[u8], usize>,
    deleted: &mut [Vec<u64>],
) -> WcolResult<()> {
    let files = batch.column(path, 0, 0);
    let positions = batch.column(position, 1, 0);
    // Rows are sorted by path, so most are of the file before's.
    let mut last: (&[u8], Option<usize>) = (&[], None);
    for row in 0..batch.rows {
        if positions.nulls()[row] == 0 || files.nulls()[row] == 0 {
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
            last = (file, paths.get(file).copied());
        }
        if let Some(at) = last.1 {
            deleted[at].push(position);
        }
    }
    Ok(())
}

fn bad_footer(error: FooterError) -> WcolError {
    footer_plan::Error::from(error).into()
}

fn unreadable(error: wcol_parquet::Error) -> WcolError {
    let message = format!("the scanner cannot read the file: {error:?}");
    WcolError::new(ErrorClass::Refused, message)
}

fn malformed(what: &str) -> WcolError {
    WcolError::new(ErrorClass::BadInput, format!("the file {what}"))
}
