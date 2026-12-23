//! Several Parquet files of one schema as one: the row groups of the first stay where they are,
//! the others' pages are copied after them, and one footer places them all. No page is decoded.
//! What goes where is the plan of a bucket export's concat
//! ([`concat_program`](wcol_plan::plan::concat_program)); a disk takes writes at any offset, so
//! here every worker copies.

use std::fs::File;
use std::sync::{Mutex, PoisonError};

use wcol_data::error::WcolResult;
use wcol_exec::tasks::page_copy::{self, program::PageCopyProgram};
use wcol_parquet::Plan;
use wcol_plan::plan::{chunk_stats, concat_program};

use crate::file_at::{read_exact_at, storage_failed, write_all_at};
use crate::native_job::footer;
use crate::run_native::Executor;

/// Where a file's pages start: after its magic, `PAR1`.
const PAGES_START: u64 = 4;
/// The most bytes a worker copies, and holds, at once.
const COPY_BYTES: u64 = 1 << 20;

/// Bytes that lie together in a part and go together in the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Run {
    /// The part, counted from 1: the file itself is 0.
    input: usize,
    from: u64,
    to: u64,
    len: u64,
}

/// Put the rows of `parts` after those of `file`, on as many threads as `executor` has workers.
pub(super) fn join(file: &File, parts: &[File], executor: Executor) -> WcolResult<()> {
    // Every chunk's description is large for a long file, and one scan leaves nothing to join.
    if parts.is_empty() {
        return Ok(());
    }
    let plans = std::iter::once(file).chain(parts);
    let plans: Vec<Plan> = plans
        .map(|file| Ok(Plan::clone(&*footer(file)?)))
        .collect::<WcolResult<_>>()?;
    if plans[1..].iter().all(|part| part.chunks.is_empty()) {
        return Ok(());
    }
    let program = concat_program(&plans)?;
    let footer = page_copy::footer(&program, chunk_stats(&plans))?;
    let runs = runs(&program);
    if runs.iter().any(|run| run.input == 0 && run.from != run.to) {
        return Err("the first part's pages do not lie together".into());
    }
    let end = runs.last().map_or(PAGES_START, |run| run.to + run.len);
    let pieces = (runs.into_iter().filter(|run| run.input > 0)).flat_map(pieces);
    let pieces = Mutex::new(pieces);
    let workers = match executor {
        Executor::Single(_) => 1,
        Executor::Threads(threads) => threads.workers.max(1),
    };
    let next = || pieces.lock().unwrap_or_else(PoisonError::into_inner).next();
    let copy = || {
        let mut held = vec![0; COPY_BYTES as usize];
        while let Some(piece) = next() {
            let held = &mut held[..piece.len as usize];
            read_exact_at(&parts[piece.input - 1], held, piece.from)?;
            write_all_at(file, held, piece.to)?;
        }
        std::io::Result::Ok(())
    };
    let copied = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..workers).map(|_| scope.spawn(copy)).collect();
        let mut ends = workers.into_iter().map(|worker| worker.join());
        ends.try_for_each(|end| end.unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
    });
    copied
        .and_then(|()| write_all_at(file, &footer, end))
        .and_then(|()| file.set_len(end + footer.len() as u64))
        .map_err(|err| storage_failed("joining the export's parts", err))
}

/// The program's chunks, laid one after another from the end of the magic, as the runs they make.
fn runs(program: &PageCopyProgram) -> Vec<Run> {
    let mut to = PAGES_START;
    let mut runs: Vec<Run> = Vec::new();
    for group in &program.row_groups {
        for chunk in &group.chunks {
            let input = usize::from(group.input);
            match runs.last_mut() {
                Some(run) if run.input == input && run.from + run.len == chunk.start => {
                    run.len += chunk.compressed;
                }
                _ => runs.push(Run {
                    input,
                    from: chunk.start,
                    to,
                    len: chunk.compressed,
                }),
            }
            to += chunk.compressed;
        }
    }
    runs
}

/// `run` cut into pieces of at most [`COPY_BYTES`].
fn pieces(run: Run) -> impl Iterator<Item = Run> {
    (0..run.len.div_ceil(COPY_BYTES)).map(move |piece| {
        let at = piece * COPY_BYTES;
        Run {
            from: run.from + at,
            to: run.to + at,
            len: (run.len - at).min(COPY_BYTES),
            ..run
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_is_cut_into_pieces_that_cover_it() {
        let run = Run {
            input: 2,
            from: 4,
            to: 100,
            len: 2 * COPY_BYTES + 5,
        };
        let cut: Vec<_> = pieces(run).map(|run| (run.from, run.to, run.len)).collect();
        assert_eq!(
            cut,
            [
                (4, 100, COPY_BYTES),
                (4 + COPY_BYTES, 100 + COPY_BYTES, COPY_BYTES),
                (4 + 2 * COPY_BYTES, 100 + 2 * COPY_BYTES, 5)
            ]
        );
    }
}
