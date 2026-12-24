//! What a graph's scans may read, fetched ahead of them. A scan asks for a column's pages as it
//! comes to them, one wait after another; the plan names them all at the start.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use wcol_plan::plan::execution_graph::TaskProgram;
use wcol_plan::plan::ExecutionPlan;

use crate::blocks::{blocks_of, runs, BLOCK_BYTES};

/// The most blocks of one request, which a connection gives in tens of milliseconds.
const REQUEST_BLOCKS: u64 = 8;

/// Blocks of one of a job's sources to ask for at once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub source: usize,
    pub blocks: Range<u64>,
}

/// The requests for the column chunks that `exec` scans of a job's first `sources` sources, those
/// after them being its steps' own, up to `most` bytes: first those of every scan's first row
/// group, as the scans take them.
pub fn requests(exec: &ExecutionPlan, sources: usize, most: u64) -> Vec<Request> {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Vec::new();
    };
    let scans = tasks.iter().filter_map(|task| match &task.program {
        TaskProgram::Scan(scan) => Some(scan.source.input.row_groups()),
        _ => None,
    });
    // By its turn in its scan, then its place.
    let mut turns: BTreeMap<(usize, usize, u32), BTreeSet<u64>> = BTreeMap::new();
    for groups in scans {
        for (turn, group) in groups.iter().enumerate() {
            let source = usize::from(group.source);
            // A column its file lacks has no bytes.
            let chunks = group.chunks.iter().filter(|chunk| !chunk.is_absent());
            if source < sources {
                turns
                    .entry((turn, source, group.row_group))
                    .or_default()
                    .extend(chunks.flat_map(|chunk| {
                        blocks_of(chunk.offset..chunk.offset + u64::from(chunk.length))
                    }));
            }
        }
    }
    let mut asked = BTreeSet::new();
    let mut left = most / BLOCK_BYTES;
    let mut requests = Vec::new();
    for ((_, source, _), blocks) in turns {
        // Scans that may take each other's row groups each list them, and neighbours share blocks.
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
