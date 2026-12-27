//! Several Parquet files of one schema as one: the row groups of the first stay where they are,
//! the others' pages are copied after them, and one footer places them all. No page is decoded.
//! What goes where is the plan of a bucket export's concat
//! ([`concat_program`](wcol_plan::plan::concat_program)); a disk takes writes at any offset, so
//! here every worker copies.

use std::fs::File;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::page_copy::{program::CopiedChunk, CopiedFooter};
use wcol_parquet::{footer_plan::Chunk, Plan};
use wcol_plan::plan::{chunk_stats, concat_program};

use crate::footer::{footer, footer_counts, FooterCounts};
use crate::native_job::Runner;
use wcol_host::file_at::{read_exact_at, storage_failed, write_all_at};
use wcol_host::run_native::{Executor, NativeError};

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

/// Put the rows of `parts` after those of `file`, on as many threads as `on` has workers, within
/// its memory and until its stop is set. Copying holds less than the tasks that wrote the parts did.
pub(super) fn join(file: &File, parts: &[File], on: &Runner) -> WcolResult<()> {
    let files = || std::iter::once(file).chain(parts);
    let counts = (files().map(footer_counts)).collect::<WcolResult<Vec<_>>>()?;
    if counts[1..].iter().all(|part| part.chunks == 0) {
        return Ok(());
    }
    let takes = joining_bytes(&counts);
    if takes > on.memory {
        let why = format!(
            "joining the export's parts takes {takes} bytes for their footers, over the host's \
             budget of {}",
            on.memory
        );
        return Err(WcolError::new(ErrorClass::Refused, why));
    }
    let Joined { footer, runs } = joined(files())?;
    let footer = footer.finish()?;
    if runs.iter().any(|run| run.input == 0 && run.from != run.to) {
        return Err("the first part's pages do not lie together".into());
    }
    let end = runs.last().map_or(PAGES_START, |run| run.to + run.len);
    let copied = || runs.iter().filter(|run| run.input > 0);
    let to_copy: u64 = copied().map(piece_count).sum();
    let pieces = Mutex::new(copied().flat_map(pieces));
    let workers = match on.executor {
        Executor::Single(_) => 1,
        Executor::Threads(threads) => threads.workers as u64,
    };
    let stopped = || on.stop.load(Ordering::Relaxed);
    let next = || match stopped() {
        true => None,
        false => pieces.lock().unwrap_or_else(PoisonError::into_inner).next(),
    };
    let copy = || {
        let mut held = vec![0; COPY_BYTES as usize];
        while let Some(piece) = next() {
            let held = &mut held[..piece.len as usize];
            read_exact_at(&parts[piece.input - 1], held, piece.from)?;
            write_all_at(file, held, piece.to)?;
        }
        std::io::Result::Ok(())
    };
    let copied = thread::scope(|scope| {
        // Beside this thread, no more than have a piece each.
        let others = (1..workers.min(to_copy))
            .map(|_| thread::Builder::new().spawn_scoped(scope, copy))
            .collect::<std::io::Result<Vec<_>>>()?;
        copy()?;
        let mut ends = others.into_iter().map(|other| other.join());
        ends.try_for_each(|end| end.unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
    });
    if stopped() {
        return Err(NativeError::Cancelled.into());
    }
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

/// How many [`pieces`] `run` is cut into.
fn piece_count(run: &Run) -> u64 {
    run.len.div_ceil(COPY_BYTES)
}

/// `run` cut into pieces of at most [`COPY_BYTES`].
fn pieces(run: &Run) -> impl Iterator<Item = Run> {
    let run = *run;
    (0..piece_count(&run)).map(move |piece| {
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
    use std::sync::atomic::AtomicBool;

    use wcol_host::file_at::temp_file;
    use wcol_host::run_native::{run_native, Order, Source, Threads};
    use wcol_plan::plan::job::PlannerHints;
    use wcol_plan::plan::job_plan::{JobPlan, ParquetGraph, PlanRequest};
    use wcol_plan::plan::TableFile;

    use super::super::{parquet_job, Options, Target, BATCH_ROWS};
    use super::*;
    use crate::native_job::{plan, NativeTable};

    fn open() -> File {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/ranges/duckdb_ranges.parquet"
        );
        File::open(path).unwrap()
    }

    /// A Parquet file as a part is, one that WCOL wrote: a new one at each call.
    fn part() -> File {
        let job = parquet_job(
            &[NativeTable::one("t")],
            "SELECT n, s FROM t",
            &Target::File("part.parquet".into()),
            &Options::default(),
            PlannerHints::native(None),
        );
        let source = open();
        let request = PlanRequest {
            max_nodes: 1,
            batch_rows: BATCH_ROWS,
            job,
            files: vec![TableFile::Parquet(footer(&source).unwrap())],
            iceberg: Vec::new(),
            append: None,
            statistics: Vec::new(),
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        let JobPlan::Parquet(_, ParquetGraph { exec, .. }) = plan(&request).unwrap() else {
            panic!("not an export");
        };
        let part = temp_file().unwrap();
        let to = |_| part.try_clone().unwrap();
        run_native(&exec, &[Source::File(&source)], Order::Tiers, u64::MAX, to).unwrap();
        part
    }

    /// Run in a process of its own by the test below, where no thread can start.
    #[test]
    #[ignore = "where threads start, as they do here, it fails"]
    fn a_join_without_threads() {
        let on = Runner::new(&[], Threads::new(8).into());
        let joined = |parts: &[File]| join(&part(), parts, &on);
        // One piece, which takes no thread but this.
        assert_eq!(joined(&[part()]), Ok(()));
        let why = joined(&[part(), part()]).unwrap_err();
        assert_eq!(why.class(), ErrorClass::Retryable);
        let said = why.as_str();
        assert!(said.starts_with("joining the export's parts: "), "{said}");
    }

    /// The OS gives no thread a stack of 2^60 bytes, which is one it refuses to start.
    #[cfg(unix)]
    #[test]
    fn a_thread_that_does_not_start_fails_the_join() {
        let test = "export::join::tests::a_join_without_threads";
        let mut tests = std::process::Command::new(std::env::current_exe().unwrap());
        tests.args([test, "--exact", "--ignored", "--test-threads=1"]);
        let ran = tests.env("RUST_MIN_STACK", (1u64 << 60).to_string());
        let ran = ran.output().unwrap();
        let said = String::from_utf8_lossy(&ran.stdout);
        assert!(ran.status.success(), "{said}");
        assert!(said.contains("1 passed"), "{said}");
    }

    #[test]
    fn a_join_past_its_budget_is_refused() {
        let on = Runner {
            memory: 1,
            ..Runner::new(&[], Order::Tiers.into())
        };
        let refused = join(&open(), &[open()], &on).unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused);
        assert!(refused.to_string().ends_with("budget of 1"), "{refused}");
    }

    #[test]
    fn a_join_ends_once_it_is_stopped() {
        let on = Runner {
            stop: &AtomicBool::new(true),
            ..Runner::new(&[], Threads::new(2).into())
        };
        let stopped = join(&part(), &[part(), part()], &on);
        assert_eq!(stopped, Err(NativeError::Cancelled.into()));
    }

    #[test]
    fn a_run_is_cut_into_pieces_that_cover_it() {
        let run = Run {
            input: 2,
            from: 4,
            to: 100,
            len: 2 * COPY_BYTES + 5,
        };
        let cut: Vec<_> = pieces(&run)
            .map(|run| (run.from, run.to, run.len))
            .collect();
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
