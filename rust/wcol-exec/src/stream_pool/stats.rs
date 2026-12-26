//! What a session counted: its task's combiner, keying and reducer traffic, and the bytes copied.

use wcol_aggregate::{stream, CombineStats, ReduceStats};

use super::driver::Driver;
use super::StreamPoolSession;
use crate::tasks::finalise::Input;
use crate::tasks::output::combine::KeyingStats;
use crate::tasks::scan::timings::Timings;

/// One task's combiner and reducer traffic, summed by the native host across a graph.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PipelineStats {
    pub combine: CombineStats,
    /// The scans' keying: kept rows keyed, and keys written and hashed.
    pub keying: KeyingStats,
    /// Exclusive scan-task clocks, summed across scans.
    pub scan: Timings,
    pub reduce: ReduceStats,
    /// Reducer `NeedInput` polls that found no full slot.
    pub reduce_wait_polls: u64,
    /// Nanoseconds of those empty polls, included in the reducer's `step_time`.
    pub reduce_wait_ns: u64,
    /// Nanoseconds lending full input slots to the reducer, and taking them back.
    pub reduce_input_ns: u64,
    /// Nanoseconds encoding reducer output into the slot.
    pub reduce_output_ns: u64,
    /// Bytes a host copied into a scan's read buffer from a buffer of its own (copy 1): on
    /// Workers every byte a scan reads, from the JS heap into Wasm's; natively none, as reads
    /// land there.
    pub read_copy_bytes: u64,
    /// Bytes a task copied out of its input slots: frames a slot's end cuts, which a reducer
    /// or finaliser carries (copy 2). A row finaliser reads whole frames where they lie
    /// (copy 5).
    pub input_copy_bytes: u64,
    /// The scanner's own counters, summed across scans, and each peak the largest.
    pub scanner: wcol_parquet::Counters,
    /// Scan memory reserved, each part's largest across scans.
    pub scan_memory: crate::tasks::scan::ScanMemory,
}

impl PipelineStats {
    pub fn absorb(&mut self, other: Self) {
        self.combine.absorb(other.combine);
        self.keying.absorb(other.keying);
        self.scan.absorb(other.scan);
        self.reduce.absorb(other.reduce);
        self.reduce_wait_polls += other.reduce_wait_polls;
        self.reduce_wait_ns += other.reduce_wait_ns;
        self.reduce_input_ns += other.reduce_input_ns;
        self.reduce_output_ns += other.reduce_output_ns;
        self.read_copy_bytes += other.read_copy_bytes;
        self.input_copy_bytes += other.input_copy_bytes;
        self.scanner += other.scanner;
        self.scan_memory = self.scan_memory.larger(other.scan_memory);
    }
}

impl StreamPoolSession {
    /// Bytes the task's streams copied from the input slots they read in place.
    pub(super) fn input_copy_bytes(&self) -> u64 {
        match &self.driver {
            Driver::Reduce(task) => wcol_aggregate::input_carried(&task.reducer),
            Driver::Finalise(f) => match &f.input {
                Input::Merge(m) => wcol_aggregate::input_carried(&m.reduce.reducer),
                Input::Stream(s) => stream::carried(&s.stream),
                Input::Rows(r) => r.copied(),
            },
            Driver::Scan(_) | Driver::PageCopy(_) | Driver::Join(_) => 0,
        }
    }

    /// Combiner and reducer counters this session observed: a scan's and a reducer's, empty for
    /// any other task's.
    pub fn pipeline_stats(&self) -> PipelineStats {
        let copied = PipelineStats {
            read_copy_bytes: self.read_copy_bytes,
            input_copy_bytes: self.input_copy_bytes(),
            ..PipelineStats::default()
        };
        match &self.driver {
            Driver::Scan(scan) => PipelineStats {
                combine: scan.task.combine_stats(),
                keying: scan.task.keying_stats(),
                scan: scan.task.timings(),
                scanner: scan.task.counters(),
                scan_memory: scan.task.memory(),
                ..copied
            },
            Driver::Reduce(task) => PipelineStats {
                reduce: task.reducer.stats(),
                reduce_wait_polls: task.wait_polls,
                reduce_wait_ns: task.wait_ns,
                reduce_input_ns: task.input_ns,
                reduce_output_ns: task.output_ns,
                ..copied
            },
            _ => copied,
        }
    }
}
