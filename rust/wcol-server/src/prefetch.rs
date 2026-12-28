//! What a graph's scans may read, fetched ahead of them. A scan asks for a column's pages as it
//! comes to them, one wait after another; the plan names them all at the start.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use wcol_cache::{blocks_of, runs, BLOCK_BYTES};
use wcol_data::stop::{Switch, Until};
use wcol_exec::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use wcol_exec::tasks::scan::program::ScanProgram;
use wcol_plan::plan::{ExecutionPlan, ExecutionTask, TaskProgram};

use crate::remote::PREFETCHES;

/// The most blocks of one request, which a connection gives in tens of milliseconds.
const REQUEST_BLOCKS: u64 = 8;

/// Blocks of one of a job's sources to ask for at once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub source: usize,
    pub blocks: Range<u64>,
}

/// The row groups that `scan` of `task` is planned to read, in its order: those of its queue's units
/// where it claims them, as its list then has the other scans' too, and all of its list where not.
fn planned<'a>(task: &'a ExecutionTask, scan: &'a ScanProgram) -> Vec<&'a IngestGroup> {
    let groups = scan.source.input.row_groups();
    let Some(work) = &task.work else {
        return groups.iter().collect();
    };
    let of_unit: BTreeMap<u32, &[u32]> = (scan.source.claim_units.iter())
        .map(|unit| (unit.id, &unit.row_groups[..]))
        .collect();
    let by_number: BTreeMap<u32, &IngestGroup> = groups
        .iter()
        .map(|group| (group.row_group, group))
        .collect();
    (work.own_units.iter())
        .flat_map(|unit| of_unit.get(unit).copied().unwrap_or_default())
        .filter_map(|number| by_number.get(number).copied())
        .collect()
}

/// The column chunks that `exec` scans of the sources that `is_read` names, with the turn of each's
/// row group in the scan it is planned for.
fn chunks(
    exec: &ExecutionPlan,
    is_read: impl Fn(usize) -> bool,
) -> impl Iterator<Item = (usize, &IngestGroup, &IngestGroupChunk)> {
    let tasks: &[ExecutionTask] = match exec {
        ExecutionPlan::Graph(graph) => &graph.tasks,
        ExecutionPlan::Footer(_) => &[],
    };
    (tasks.iter())
        .filter_map(|task| match &task.program {
            TaskProgram::Scan(scan) => Some(planned(task, scan)),
            _ => None,
        })
        .flat_map(|groups| groups.into_iter().enumerate())
        .filter(move |(_, group)| is_read(usize::from(group.source)))
        .flat_map(|(turn, group)| group.chunks.iter().map(move |chunk| (turn, group, chunk)))
        // A column its file lacks has no bytes.
        .filter(|(_, _, chunk)| !chunk.is_absent())
}

/// The bytes that `exec` may scan of a job's first `sources` sources, those after them being its
/// steps' own.
pub fn scanned(exec: &ExecutionPlan, sources: usize) -> u64 {
    let once: BTreeMap<_, _> = chunks(exec, |source| source < sources)
        .map(|(_, group, chunk)| ((group.source, chunk.offset), u64::from(chunk.length)))
        .collect();
    once.values().sum()
}

/// The requests for the column chunks that `exec` scans of the sources that `is_read` names, up to
/// `most` bytes: first those of every scan's first row group, as the scans take them.
pub fn requests(exec: &ExecutionPlan, is_read: impl Fn(usize) -> bool, most: u64) -> Vec<Request> {
    // By its turn in its scan, then its place.
    let mut turns: BTreeMap<(usize, usize, u32), BTreeSet<u64>> = BTreeMap::new();
    for (turn, group, chunk) in chunks(exec, is_read) {
        turns
            .entry((turn, usize::from(group.source), group.row_group))
            .or_default()
            .extend(blocks_of(
                chunk.offset..chunk.offset + u64::from(chunk.length),
            ));
    }
    let mut asked = BTreeSet::new();
    let mut left = most / BLOCK_BYTES;
    let mut requests = Vec::new();
    for ((_, source, _), blocks) in turns {
        // Neighbours share blocks, too.
        let new: Vec<u64> = (blocks.into_iter())
            .filter(|&block| asked.insert((source, block)))
            .take(left as usize)
            .collect();
        left -= new.len() as u64;
        let runs = runs(&new, REQUEST_BLOCKS).into_iter();
        requests.extend(runs.map(|blocks| Request { source, blocks }));
    }
    requests
}

/// What `work` gives, with `requests` fetched beside it for as long as it runs, also if it panics.
pub fn beside<R: Sync, T>(
    requests: &[R],
    fetch: impl Fn(&R, &Until) + Sync,
    work: impl FnOnce() -> T,
) -> T {
    let (next, ended) = (AtomicUsize::new(0), Ended::default());
    let until = ended.0.until();
    let fetches = || {
        while !until.is_over() {
            let Some(request) = requests.get(next.fetch_add(1, Ordering::Relaxed)) else {
                break;
            };
            fetch(request, &until);
        }
    };
    thread::scope(|scope| {
        // Dropped before the scope waits for its threads.
        let _ended = ended;
        for _ in 0..PREFETCHES.min(requests.len()) {
            // Without one, less is fetched ahead.
            let _ = thread::Builder::new().spawn_scoped(scope, fetches);
        }
        work()
    })
}

/// Sets its switch when it is dropped.
#[derive(Default)]
struct Ended(Switch);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.set();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs::File;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    use wcol::native_job::{json_job, plan, table_file, NativeTable};
    use wcol_data::stop::Until;
    use wcol_plan::plan::job::PlannerHints;
    use wcol_plan::plan::job_plan::{JobPlan, JsonGraph, PlanRequest};
    use wcol_plan::plan::ExecutionPlan;

    use super::{beside, chunks, requests, BLOCK_BYTES};

    /// Two scans that may take each other's row groups both list all five, in the file's order,
    /// and begin at the fronts of their queues.
    #[test]
    fn row_groups_are_fetched_in_the_order_of_the_scans_queues() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../data/hits_subset_500k.parquet"
        );
        let file = File::open(path).unwrap();
        let table = NativeTable {
            name: "hits",
            files: 1,
            types: Vec::new(),
        };
        let sql = "SELECT URL, COUNT(*) FROM hits GROUP BY URL";
        let request = PlanRequest {
            max_nodes: 2,
            batch_rows: 8192,
            job: json_job(&[table], sql, 10, PlannerHints::native(None)),
            files: vec![table_file(path.as_ref(), &file).unwrap()],
            iceberg: Vec::new(),
            append: None,
            statistics: Vec::new(),
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        let JobPlan::Json(_, JsonGraph { mut exec, .. }) = plan(&request).unwrap() else {
            panic!("a JSON job");
        };
        let ExecutionPlan::Graph(graph) = &mut exec else {
            panic!("a graph");
        };
        let mut queues = [vec![3, 0], vec![1, 4, 2]].into_iter();
        for work in graph.tasks.iter_mut().filter_map(|task| task.work.as_mut()) {
            work.own_units = queues.next().unwrap();
        }
        assert!(queues.next().is_none(), "two scans that claim");
        let starts: BTreeMap<u64, u32> = chunks(&exec, |_| true)
            .map(|(_, group, chunk)| (chunk.offset / BLOCK_BYTES, group.row_group))
            .collect();
        let all = requests(&exec, |_| true, u64::MAX);
        let order: Vec<u32> = (all.iter())
            .flat_map(|request| request.blocks.clone())
            .filter_map(|block| starts.get(&block).copied())
            .collect();
        // By turn, and in the file's order within one.
        assert_eq!(order, [1, 3, 0, 4, 2]);
    }

    #[test]
    fn what_is_fetched_beside_work_ends_with_it_by_a_panic_too() {
        const SILENT: Duration = Duration::from_secs(10);
        for panics in [false, true] {
            let began = Instant::now();
            let (begun, fetching) = mpsc::channel();
            let fetch = |_: &(), until: &Until| {
                begun.send(()).unwrap();
                while !until.is_over() && began.elapsed() < SILENT {
                    thread::sleep(Duration::from_millis(1));
                }
            };
            let work = || {
                fetching.recv().unwrap();
                assert!(!panics, "a fault");
            };
            let ran = catch_unwind(AssertUnwindSafe(|| beside(&[()], fetch, work)));
            assert_eq!(ran.is_err(), panics);
            assert!(began.elapsed() < SILENT / 2, "{:?}", began.elapsed());
        }
    }
}
