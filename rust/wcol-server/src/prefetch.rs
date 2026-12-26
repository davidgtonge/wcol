//! What a graph's scans may read, fetched ahead of them. A scan asks for a column's pages as it
//! comes to them, one wait after another; the plan names them all at the start.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use wcol_exec::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use wcol_plan::plan::{ExecutionPlan, ExecutionTask, TaskProgram};

use crate::blocks::{blocks_of, runs, BLOCK_BYTES};

/// The most blocks of one request, which a connection gives in tens of milliseconds.
const REQUEST_BLOCKS: u64 = 8;

/// Blocks of one of a job's sources to ask for at once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub source: usize,
    pub blocks: Range<u64>,
}

/// The column chunks that `exec` scans of the sources that `is_read` names, with the turn of each's row group in its scan. Scans that may take each other's
/// row groups each list them.
fn chunks(
    exec: &ExecutionPlan,
    is_read: impl Fn(usize) -> bool,
) -> impl Iterator<Item = (usize, &IngestGroup, &IngestGroupChunk)> {
    let tasks: &[ExecutionTask] = match exec {
        ExecutionPlan::Graph { tasks, .. } => tasks,
        ExecutionPlan::Footer(_) => &[],
    };
    (tasks.iter())
        .filter_map(|task| match &task.program {
            TaskProgram::Scan(scan) => Some(scan.source.input.row_groups()),
            _ => None,
        })
        .flat_map(|groups| groups.iter().enumerate())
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
