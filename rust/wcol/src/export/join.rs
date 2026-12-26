//! Several Parquet files of one schema as one: the row groups of the first stay where they are,
//! the others' pages are copied after them, and one footer places them all. No page is decoded.
//! What goes where is the plan of a bucket export's concat
//! ([`concat_program`](wcol_plan::plan::concat_program)); a disk takes writes at any offset, so
//! here every worker copies.

use std::fs::File;
use std::sync::{Arc, Mutex, PoisonError};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::page_copy::{program::CopiedChunk, CopiedFooter};
use wcol_parquet::{footer_plan::Chunk, Plan};
use wcol_plan::plan::{chunk_stats, concat_program};

use crate::native_job::{footer, footer_counts, FooterCounts};
use wcol_host::file_at::{read_exact_at, storage_failed, write_all_at};
use wcol_host::run_native::Executor;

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

/// Put the rows of `parts` after those of `file`, on as many threads as `executor` has workers,
/// within `budget` (none: no limit). Copying holds less than the tasks that wrote the parts did.
pub(super) fn join(
    file: &File,
    parts: &[File],
    executor: Executor,
    budget: Option<u64>,
) -> WcolResult<()> {
    let files = || std::iter::once(file).chain(parts);
    let counts = (files().map(footer_counts)).collect::<WcolResult<Vec<_>>>()?;
    if counts[1..].iter().all(|part| part.chunks == 0) {
        return Ok(());
    }
    let takes = joining_bytes(&counts);
    if let Some(budget) = budget.filter(|&budget| takes > budget) {
        let why = format!(
            "joining the export's parts takes {takes} bytes for their footers, over the host's \
             budget of {budget}"
        );
        return Err(WcolError::new(ErrorClass::Refused, why));
    }
    let Joined { footer, runs } = joined(files())?;
    let footer = footer.finish()?;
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
    let written = copied.and_then(|()| {
        let mut at = end;
        for piece in footer {
            write_all_at(file, &piece, at)?;
            at += piece.len() as u64;
        }
        file.set_len(at)
    });
    written.map_err(|err| storage_failed("joining the export's parts", err))
}

/// What [`joined`] holds at its most of files whose footers count `counts`: the joined footer so
/// far, and the plan of the file it adds, in a list that doubles as it grows, with the program
/// made of it.
fn joining_bytes(counts: &[FooterCounts]) -> u64 {
    let mut footer = 0;
    let takes = counts.iter().map(|file| {
        footer += file.bytes;
        footer
            + file.chunks.next_power_of_two() * size_of::<Chunk>() as u64
            + 2 * file.chunks * size_of::<CopiedChunk>() as u64
    });
    takes.max().unwrap_or(0)
}

/// The one file of several: its footer, and the runs its chunks make.
#[derive(Default)]
struct Joined {
    footer: CopiedFooter,
    runs: Vec<Run>,
}

/// `files` as one, in turn. A file's plan takes several times its footer, so each is dropped before
/// the next is made.
fn joined<'a>(files: impl Iterator<Item = &'a File>) -> WcolResult<Joined> {
    let mut joined = Joined::default();
    for (input, file) in files.enumerate() {
        joined.push(input, Arc::unwrap_or_clone(footer(file)?))?;
    }
    Ok(joined)
}

impl Joined {
    /// Lay the chunks of `plan`, the file `input`, after those before them.
    fn push(&mut self, input: usize, plan: Plan) -> WcolResult<()> {
        let plan = [plan];
        let program = concat_program(&plan)?;
        self.footer.push(&program, chunk_stats(&plan))?;
        let mut to = (self.runs.last()).map_or(PAGES_START, |run| run.to + run.len);
        for chunk in program.row_groups.iter().flat_map(|group| &group.chunks) {
            match self.runs.last_mut() {
                Some(run) if run.input == input && run.from + run.len == chunk.start => {
                    run.len += chunk.compressed;
                }
                _ => self.runs.push(Run {
                    input,
                    from: chunk.start,
                    to,
                    len: chunk.compressed,
                }),
            }
            to += chunk.compressed;
        }
        Ok(())
    }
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
    use wcol_host::run_native::Order;

    #[test]
    fn a_join_past_its_budget_is_refused() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/flat.parquet"
        );
        let open = || File::open(path).unwrap();
        let executor = Executor::Single(Order::Tiers);
        let refused = join(&open(), &[open()], executor, Some(1)).unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused);
        assert!(refused.to_string().ends_with("budget of 1"), "{refused}");
    }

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
