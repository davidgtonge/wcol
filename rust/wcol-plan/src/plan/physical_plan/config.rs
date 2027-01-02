//! Planner configuration and the reducer and node-count heuristics.

use super::*;
use crate::plan::range_sort;
use crate::plan::refusal::bad_input;
use crate::plan::sql_parser::ExtraSteps;
use wcol_data::error::WcolResult;
use wcol_exec::tasks::finalise::coordinator::ExportFormat;
use wcol_exec::tasks::reduce::program::SpillTarget;

/// Two ranges in the same object merge into one request when the gap between them is at most
/// this many bytes.
pub(crate) const MAX_GAP_BYTES: u64 = 128 * 1024;
/// A coalesced request does not grow past this many bytes.
pub(crate) const MAX_REQUEST_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PhysicalPlannerConfig {
    pub read_window: ReadWindow,
    /// The memory its host runs each graph within ([`Self::within`]), if it has a budget.
    pub memory: Option<GraphMemory>,
    /// How edges between different slots move.
    pub cross_slot: CrossSlot,
    /// What takes the plan's rows. A Parquet sink's placement follows the query: scan,
    /// filter, and projection sinks sit on the nodes; an aggregate, `ORDER BY`, or `LIMIT`
    /// sinks on the coordinator after that final step.
    pub sink: Sink,
    /// Output ordinals for `partitionBy`, in request order. Empty means one file
    /// per node. Non-empty is allowed only when every node already emits final
    /// rows. Aggregates, global `ORDER BY`, and `LIMIT` are rejected.
    ///
    /// Not part of `sink`, which is also what a shape's root writes to: a root never splits its
    /// files by a column, and would then have a list that no graph runs.
    pub partition_columns: Vec<u32>,
    /// Floor for `clamp(ceil(planned_bytes / min_bytes_per_node), 1, max_nodes)`.
    /// `1` keeps a caller-supplied slot list fully used. The coordinator Wasm
    /// sets this above a Q1-sized scan (~25 KB) so that scan stays on one node.
    pub min_bytes_per_node: u64,
    /// Account or deployment cap. Not a requested worker count.
    pub max_nodes: u32,
    /// When a grouped aggregate's estimated state exceeds one reducer, partition it.
    pub hash_aggregate: HashAggregateConfig,
    /// The most range workers that share their host's memory: of one, a sorted export sorts at its
    /// root.
    pub max_range_workers: u32,
    /// The fewest rows a query reads, once its filter has ruled out row groups by their footer
    /// bounds, for a text key to be grouped by its fingerprint
    /// ([`crate::plan::fingerprint_keys`]).
    pub fingerprint_rows: u64,
    /// The steps that only make a job faster, where the host has said what they are worth.
    pub extra_steps: Option<ExtraSteps>,
}

/// The memory a host runs a graph within.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GraphMemory {
    /// All its tasks'.
    pub graph: usize,
    /// The most its scans' floors may take of it in all, evenly between them: a scanner holds
    /// less than its own limit if its scan's floor must.
    pub scans: usize,
}

impl GraphMemory {
    /// What each scan of a graph of rows alone may take, as such scans take turns
    /// ([`ROW_SCAN_EIGHTHS`]): no scan is refused its floor for the scans beside it.
    pub(crate) fn row_scan(&self) -> usize {
        self.graph / 8 * ROW_SCAN_EIGHTHS as usize
    }

    /// What the integers of a set that a join implies may take, held once for the graph's scans.
    pub(crate) fn set(&self) -> usize {
        self.graph / SET_PART
    }

    /// What the rows that a JOIN's other side looks up may take, held once as a set is.
    pub(crate) fn lookup(&self) -> usize {
        self.graph / LOOKUP_PART
    }
}

/// The part of its host's memory that a set may take: one in so many bytes.
const SET_PART: usize = 32;
/// The same of a table that a graph's scans look rows up in.
const LOOKUP_PART: usize = 8;

/// The fewest rows a fingerprint query reads, unless a job says
/// ([`PhysicalPlannerConfig::fingerprint_rows`]). Its second graph costs 4 to 11 ms whatever
/// it reads: on a 6-core Ryzen, 1.5 ms to plan it, 2.5 to open its scan and 1 to read the
/// texts back. On full hits each row read repays 7 to 21 ns of that where every row's URL is
/// grouped, and 1 to 3 ns where a filter drops most rows first (Q12), which so breaks even
/// between 2 and 11 million rows. Q36 and Q37 of ClickBench read 1.4 million rows, and took
/// 4 to 11 ms longer by fingerprint.
pub(crate) const FINGERPRINT_ROWS: u64 = 8_000_000;

/// How the planner's edges between different slots move: between Durable Objects on Workers,
/// or between threads of the native host (`docs/native-host.md` decision 5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossSlot {
    /// Workers RPC native WCS stream: the default.
    DoRpcWcs,
    /// The native host: the edge's buffers move between its tasks' threads.
    Thread,
}

/// Memory budget for a hash-partitioned `GROUP BY`. The planner picks a power-of-two
/// reducer count from these numbers and does not change it at runtime.
///
/// Production default is a **16 MiB** target a reducer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HashAggregateConfig {
    /// Where each reducer's table, and that of the finaliser that merges their output, starts to
    /// spill. Its bytes include keys, accumulators, retained hash capacity, and the interner. On
    /// Workers, where each reducer has an isolate of its own, and in any job that fixes it, the
    /// plan's bytes. The native host gives each table an even share of the memory it runs the
    /// graph in, when it opens the graph (`docs/native-host.md` section 6). The counts of tasks
    /// go by [`Self::table_bytes`].
    pub spill_target: SpillTarget,
    /// The most that an aggregate's groups may take, as the footers estimate them, for the plan to
    /// gather them: each scan aggregates its own rows, and one task merges what they send. Not a
    /// window's rows, which are gathered up to [`GATHER_GROUP_BYTES`] on every host. As a group is
    /// charged [`ESTIMATED_GROUP_BYTES`] whatever its key, it is a number of groups: some 175,000
    /// on Workers and 22,000 on the native host.
    pub gather_bytes: u64,
    /// The most reducers the planner picks on its own, in all, for an aggregate whose scans
    /// combine it in several families; it refuses the plan instead of going past this. An
    /// explicit `reducers` is bounded only by the stream limit. At least 1.
    pub max_reducers: u32,
    /// The most tasks a join gets to be faster, where its rows need no more than fewer: one for
    /// each [`ROWS_FOR_SPEED`] of them. `None` where the host says nothing of its threads, as
    /// Workers and the browser do not: a join then has the tasks its rows need.
    pub join_tasks_for_speed: Option<u32>,
    /// The most partitions the planner picks on its own for an aggregate written as one
    /// Parquet shard a partition, each shard's sink beside its reducers. At least 1.
    pub max_shards: u32,
    pub reducers: Reducers,
    /// The most reducers the host runs for one aggregate, in all its families, whoever counts
    /// them: one that needs more is refused. As many as there may be, unless the host says.
    pub host_reducers: u32,
    /// Whether reducers may spill groups past their target, as they may unless a job says not: no
    /// group is then written to R2, and a plan with reducers is refused.
    pub group_spill_enabled: bool,
}

/// Who counts the reducers of an aggregate's hash exchange, or the tasks of a window's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Reducers {
    /// The planner, from its memory estimate.
    #[default]
    Planned,
    /// The host, which knows what it runs them on: the count, or the most below it that a scan
    /// has output streams for.
    Preferred(ReducerCount),
    /// The job. One stays on gather, but for `COUNT(DISTINCT)`s of several columns, which need
    /// two; one a scan has too few output streams for is refused.
    Fixed(ReducerCount),
}

impl Reducers {
    pub fn preferred(count: u32) -> WcolResult<Self> {
        ReducerCount::new(count).map(Self::Preferred)
    }

    pub fn fixed(count: u32) -> WcolResult<Self> {
        ReducerCount::new(count).map(Self::Fixed)
    }
}

/// One, which keeps the gather plan, or a power of two a scan has output streams for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReducerCount(u32);

impl ReducerCount {
    /// `count` as a job gives it, in its request's `hashReducers`, or its host: the one check of
    /// any, so no exchange meets a count that no query could have.
    fn new(count: u32) -> WcolResult<Self> {
        let cap = wcol_exec::transport::ports::MAX_STREAM_OUTPUT_PORTS as u32;
        if count > cap {
            return Err(bad_input(format!(
                "hashReducers {count} exceeds host limit of {cap}"
            )));
        }
        if count > 1 && !count.is_power_of_two() {
            return Err(bad_input("hash reducer override must be a power of two"));
        }
        Ok(Self(count))
    }

    pub fn get(self) -> u32 {
        self.0
    }
}

impl Default for PhysicalPlannerConfig {
    fn default() -> Self {
        Self {
            read_window: ReadWindow::R2,
            memory: None,
            cross_slot: CrossSlot::DoRpcWcs,
            sink: Sink::ROWS,
            partition_columns: Vec::new(),
            min_bytes_per_node: 1,
            // Each scan is one input stream on a reducer, so this is also the scan ceiling.
            max_nodes: wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS as u32,
            hash_aggregate: HashAggregateConfig::default(),
            max_range_workers: range_sort::MOST,
            fingerprint_rows: FINGERPRINT_ROWS,
            extra_steps: None,
        }
    }
}

impl Default for HashAggregateConfig {
    fn default() -> Self {
        Self {
            spill_target: SpillTarget::Bytes(TABLE_BYTES),
            gather_bytes: GATHER_GROUP_BYTES,
            // Up to the stream limit. The estimate picks more than 64 only for groups that do
            // not fit in 64: those spill whatever the count, and 128 reducers spread the spill
            // and its merge (Q32 at 32 x 128: 18-24 s against 37-44 s at 32 x 64).
            max_reducers: wcol_exec::transport::ports::MAX_STREAM_OUTPUT_PORTS as u32,
            join_tasks_for_speed: None,
            max_shards: wcol_exec::transport::ports::MAX_STREAM_OUTPUT_PORTS as u32,
            reducers: Reducers::Planned,
            host_reducers: u32::MAX,
            group_spill_enabled: true,
        }
    }
}

/// What a reducer's table is planned to hold, unless a job says.
const TABLE_BYTES: u64 = 16 * 1024 * 1024;

impl HashAggregateConfig {
    /// What a table is counted to hold, for how many tasks hold them all: its target, or what the
    /// plan's own would be where the host sizes it.
    pub fn table_bytes(&self) -> u64 {
        match self.spill_target {
            SpillTarget::Bytes(bytes) => bytes,
            SpillTarget::HostShare => TABLE_BYTES,
        }
    }
}

impl PhysicalPlannerConfig {
    /// Coordinator default: one node until the planned read exceeds 64 KB, then
    /// several, never more than `max_nodes`.
    pub fn for_coordinator(max_nodes: u32) -> Self {
        Self {
            min_bytes_per_node: 64 * 1024,
            max_nodes: max_nodes.max(1),
            ..Self::default()
        }
    }
}

/// How much a scan reads before it decodes it, and in how many buffers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadWindow {
    /// What the window's buffers hold together, in reads of [`MAX_REQUEST_BYTES`].
    pub reads: u32,
    /// Where set, the window is split into a buffer for each column the scan reads and this many
    /// more, its reads ahead, at most [`WINDOW_BUFFERS`] in all; else into its `reads`.
    pub ahead: Option<usize>,
}

impl ReadWindow {
    /// Scans are bound by R2 request latency, not bytes: eight 2 MiB fetches in flight, and in
    /// flight plus resident at most sixteen, cap a node's read buffering at 32 MiB.
    pub const R2: Self = Self {
        reads: 8,
        ahead: None,
    };

    /// The native host `pread`s a local file, whose reads take tens of microseconds where R2's
    /// take 170 ms, so two reads' worth keeps a scan fed. Each read less leaves a scan's floor
    /// 2 MiB smaller, for the reducers. With two buffers in all, a scan of several columns drops
    /// buffers it has read to make room for the column it waits on, and reads them again: Q22
    /// read 8.6 GiB, 6.0 at eight.
    pub const NATIVE: Self = Self {
        reads: 2,
        ahead: Some(1),
    };
}

/// The most buffers a scan's window is split into: R2's eight 2 MiB reads. A wide scan's
/// columns share them, as smaller buffers would make reads too small.
pub const WINDOW_BUFFERS: usize = 8;

/// Of the memory a host runs a graph within, the eighths its scans' floors may take, evenly
/// between them. The rest opens the reducers and the finaliser, and grows the reducers'
/// tables.
const SCAN_EIGHTHS: u64 = 5;

/// Of the memory a host runs a graph of rows alone within, with no table, the eighths its
/// scans' floors may take at once: scans past it take turns (`run_native::memory`). The rest
/// holds its root and the rows the root asks for as they come.
pub const ROW_SCAN_EIGHTHS: u64 = 7;

impl PhysicalPlannerConfig {
    /// Size the plan for a host that runs each graph within `memory` bytes, every task's floor
    /// reserved before any opens (`docs/native-host.md` section 6): no more reducers than
    /// `memory` holds tables of their target size, no more shards than what the scans leave
    /// holds their sinks, and the scans within [`SCAN_EIGHTHS`] of it. A budget of a few GiB
    /// changes nothing but the shards.
    pub fn within(&mut self, memory: u64) {
        let hash = &mut self.hash_aggregate;
        let tables = memory / hash.table_bytes().max(1);
        let reducers = largest_reducer_count(u32::try_from(tables).unwrap_or(u32::MAX));
        hash.max_reducers = hash.max_reducers.min(reducers);
        let scans = memory / 8 * SCAN_EIGHTHS;
        let sinks = (memory - scans) / shard_bytes();
        let shards = largest_reducer_count(u32::try_from(sinks).unwrap_or(u32::MAX));
        hash.max_shards = hash.max_shards.min(shards);
        let held = |bytes| usize::try_from(bytes).unwrap_or(usize::MAX);
        self.memory = Some(GraphMemory {
            graph: held(memory),
            scans: held(scans),
        });
    }

    /// Run no stage of the graph but its scans in more than `tasks` tasks, unless the job fixes how
    /// many it has.
    pub(crate) fn at_most(&mut self, tasks: u32) {
        let hash = &mut self.hash_aggregate;
        hash.max_reducers = hash.max_reducers.min(tasks);
        hash.max_shards = hash.max_shards.min(tasks);
        self.max_range_workers = self.max_range_workers.min(tasks);
    }

    /// Size the plan to write its share of one table's files, `plans` writing it in turn: a graph
    /// that reads the table takes a scan for each file, and a JOIN may read it
    /// ([`MAX_SIDE_SCANS`]).
    pub(crate) fn share_files(&mut self, plans: usize) {
        let plans = u32::try_from(plans).unwrap_or(u32::MAX);
        let files = (MAX_SIDE_SCANS / plans.max(1)).max(1);
        self.max_nodes = self.max_nodes.min(files);
        let hash = &mut self.hash_aggregate;
        hash.max_shards = hash.max_shards.min(largest_reducer_count(files));
    }

    pub fn validate(&self) -> Result<(), PlaceError> {
        let hash = &self.hash_aggregate;
        let row_group_rows = (self.sink.format()).map(|format| format.row_group_rows);
        let zero = [
            (self.read_window.reads == 0, "read_window.reads"),
            (row_group_rows == Some(0), "parquet.row_group_rows"),
            (self.min_bytes_per_node == 0, "min_bytes_per_node"),
            (self.max_nodes == 0, "max_nodes"),
            (hash.max_reducers == 0, "hash_aggregate.max_reducers"),
            (hash.max_shards == 0, "hash_aggregate.max_shards"),
            (
                hash.spill_target == SpillTarget::Bytes(0),
                "hash_aggregate.spill_target",
            ),
        ];
        if let Some(&(_, setting)) = zero.iter().find(|(is_zero, _)| *is_zero) {
            return Err(PlaceError::BadConfig(BadConfig::Zero(setting)));
        }
        let host_cap = wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS as u32;
        // A request's `max_nodes` is checked where it comes in (`job_plan`): past it here, the
        // planner made the config wrong.
        if self.max_nodes > host_cap {
            return Err(PlaceError::BadConfig(BadConfig::NodesPastStreams));
        }
        if hash.max_reducers > host_cap {
            return Err(PlaceError::BadConfig(BadConfig::ReducersPastStreams));
        }
        Ok(())
    }
}

/// The floor a host reserves for a finaliser that writes its partition's groups, or a range
/// worker its rows, as a Parquet shard ([`wcol_exec::tasks::finalise::task_bytes`]): its sink
/// holds up to a row group's worth of rows, however many come.
pub(super) fn shard_bytes() -> u64 {
    use wcol_exec::tasks::finalise::coordinator::{FinaliseSink, TailProgram};
    use wcol_exec::tasks::finalise::{task_bytes, FinaliseInput, FinaliseProgram, Groups};
    let shard = FinaliseProgram {
        producer_count: 1,
        input: FinaliseInput::Stream(Groups::default()),
        tail: TailProgram {
            steps: Vec::new(),
            sink: FinaliseSink::Parquet {
                format: ExportFormat::plain(1),
                columns: Vec::new(),
            },
        },
    };
    let slots = wcol_exec::transport::port_budget::Slots::for_ports(1, 1);
    let parts = wcol_exec::transport::spill::RunParts::Any;
    task_bytes(&shard, 1, slots, parts).map_or(u64::MAX, |bytes| bytes as u64)
}

/// Bytes charged per group when no measured size is available, hash-table overhead included.
pub(crate) const ESTIMATED_GROUP_BYTES: u64 = 384;

/// What the footers tell of the bytes an aggregate's groups take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupBytes {
    /// From bounds on its keys' distinct values.
    Estimate(u64),
    /// From a group for every row it reads, as its keys have no smaller bound: the most they
    /// can take, which ignores filters and repeated keys.
    UpperBound(u64),
}

impl GroupBytes {
    /// Of no aggregate, or one without keys.
    pub const NONE: Self = Self::Estimate(0);

    /// Of `groups` ([`estimated_distinct_groups`] over `source_rows`), each of `bytes_per_group`.
    pub(super) fn of(groups: u64, source_rows: u64, bytes_per_group: u64) -> Self {
        let bytes = groups.saturating_mul(bytes_per_group);
        if groups < source_rows {
            Self::Estimate(bytes)
        } else {
            Self::UpperBound(bytes)
        }
    }

    pub(super) fn bytes(self) -> u64 {
        let (Self::Estimate(bytes) | Self::UpperBound(bytes)) = self;
        bytes
    }
}

/// The most scans of a table: a task takes an input stream from each.
pub(crate) const MAX_SCANS: u32 = wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS as u32;

/// The most scans of either table of a JOIN: a join task takes an input stream from each scan of
/// both.
pub(crate) const MAX_SIDE_SCANS: u32 = MAX_SCANS / 2;

/// What a gather may hold on Workers, where only its partial rows cross the network and a hash
/// exchange ships every source row to reducers. The merge is cheaper even above one reducer's
/// table: full-hits RegionID (a footer bound of 131K groups) ran in 2.6–3.5s gathered against
/// 4.0–4.4s through 16 reducers.
pub(crate) const GATHER_GROUP_BYTES: u64 = 64 * 1024 * 1024;

/// What a gather may hold on the native host, where rows go to reducers without a network and one
/// thread merges what every scan sends. At 1, 3 and 10 million rows on 4 threads, gathering and
/// partitioning take the same time up to here; at twice it partitioning takes 1 to 25% less, and
/// at eight times, 24 to 84%.
pub(crate) const NATIVE_GATHER_GROUP_BYTES: u64 = 8 * 1024 * 1024;

/// Rows one reducer ingests before another is worth starting. Measured on Cloudflare:
/// ~6M rows per reducer kept full-hits RegionID ingest to ~4s.
pub(crate) const ROWS_PER_REDUCER: u64 = 8 * 1024 * 1024;

/// Rows one window task takes before another is worth starting. It holds them all, sorts them, and
/// under a rank's limit cuts them as they come while every scan waits on it, so fewer a task are
/// quicker for all. Four times as many took 1.2 to 2.3 times as long at 10 million rows, and half
/// as many spill more at 100 million (`docs/diary/experiments/window-task-count.md`).
pub(crate) const ROWS_PER_WINDOW_TASK: u64 = 2 * 1024 * 1024;

/// The probe rows worth a join task of their own while a thread has none. On 4 and 8 threads, joins
/// of 0.75 to 1 million take 10 to 27% less time than by twice as many, for at most 12% more CPU;
/// half as many gain little more, for twice that CPU.
pub(crate) const ROWS_FOR_SPEED: u64 = 256 * 1024;

/// Largest power of two the host can fan out to (reducers are a scan's output stream ports).
pub(super) fn largest_reducer_count(max_reducers: u32) -> u32 {
    let cap = max_reducers
        .min(wcol_exec::transport::ports::MAX_STREAM_OUTPUT_PORTS as u32)
        .max(1);
    1 << (31 - cap.leading_zeros())
}

/// The reducers of each of an aggregate's families where its host prefers `count`: as many as
/// that, or the most below it within `most`, what each family may have.
pub(super) fn preferred_reducers(count: ReducerCount, most: u32) -> u32 {
    count.get().min(largest_reducer_count(most))
}

/// Reducer count when neither the job nor its host gives one: a power of two, or one, the gather
/// plan.
///
/// Memory decides *whether* to hash-partition: groups within
/// [`HashAggregateConfig::gather_bytes`] stay on the gather plan, where scans pre-aggregate, and
/// so do those of which there is only an upper bound, if one table holds even that many. Once
/// partitioned, there are two at least, and the count also scales with input rows so every reducer
/// ingests a bounded share in parallel. Groups past what the most reducers hold spill.
///
/// Memory counts under a host's share too, though the host fits the tables to it: more reducers
/// have smaller tables, and fewer were no faster
/// (`docs/diary/experiments/reducer-count-and-port-costs.md`).
pub(crate) fn auto_reducer_count(
    groups: GroupBytes,
    source_rows: u64,
    hash: &HashAggregateConfig,
) -> u32 {
    let gathered = match groups {
        GroupBytes::Estimate(_) => hash.gather_bytes,
        GroupBytes::UpperBound(_) => hash.table_bytes(),
    };
    if groups.bytes() <= gathered {
        return 1;
    }
    let memory = groups.bytes().div_ceil(hash.table_bytes().max(1));
    let need = memory.max(source_rows.div_ceil(ROWS_PER_REDUCER)).max(2);
    let largest = largest_reducer_count(hash.max_reducers);
    u32::try_from(need).map_or(largest, |need| need.min(largest).next_power_of_two())
}

/// How many tasks a hash join runs: enough that each holds at most
/// [`HashAggregateConfig::table_bytes`] of the build side's `build_bytes`, and joins at most
/// [`ROWS_PER_REDUCER`] of the probe side's `probe_rows`; or one for each [`ROWS_FOR_SPEED`] of
/// them, within [`HashAggregateConfig::join_tasks_for_speed`]. A power of two the host fans out
/// to, at most `max_reducers`: a task spills what it has no memory for.
pub(crate) fn join_task_count(
    build_bytes: u64,
    probe_rows: u64,
    hash: &HashAggregateConfig,
) -> u32 {
    let memory = build_bytes.div_ceil(hash.table_bytes().max(1));
    let input = probe_rows.div_ceil(ROWS_PER_REDUCER);
    let quick = u64::from(hash.join_tasks_for_speed.map_or(1, largest_reducer_count));
    let speed = probe_rows.div_ceil(ROWS_FOR_SPEED).min(quick);
    let need = memory.max(input).max(speed).max(1).next_power_of_two();
    let largest = largest_reducer_count(hash.max_reducers);
    u32::try_from(need).map_or(largest, |need| need.min(largest))
}

/// Distinct-group upper bound for `keys`. Falls back to `source_rows` when any
/// grouping column has no safe footer bound. The product of per-column bounds
/// is a joint-key upper bound; it is not a joint NDV estimate.
pub(crate) fn estimated_distinct_groups(
    keys: &[u32],
    metadata: &ParquetMetadataCatalog,
    source_rows: u64,
) -> u64 {
    if keys.is_empty() || source_rows == 0 {
        return 0;
    }
    let mut groups = 1u64;
    for key in keys {
        let Some(bound) = key_distinct_upper(*key, metadata) else {
            return source_rows;
        };
        groups = groups.saturating_mul(bound.max(1));
        if groups >= source_rows {
            return source_rows;
        }
    }
    groups.min(source_rows)
}

pub(super) fn key_distinct_upper(column: u32, metadata: &ParquetMetadataCatalog) -> Option<u64> {
    let leaf = metadata.leaf(column)?;
    let mut bound: Option<u64> = None;
    if leaf.physical == Some(PhysicalType::Boolean) {
        bound = Some(2);
    }
    if let Some(ndv) = leaf.distinct_upper {
        bound = Some(bound.map_or(ndv, |known| known.min(ndv)));
    }
    bound.filter(|count| *count > 0)
}

/// `clamp(ceil(planned_bytes / min_bytes_per_node), 1, max_nodes)`.
pub(crate) fn planned_node_slots(planned_bytes: u64, config: &PhysicalPlannerConfig) -> u32 {
    let min_bytes = config.min_bytes_per_node.max(1);
    let cap = config.max_nodes.max(1);
    let slots = planned_bytes.div_ceil(min_bytes).max(1);
    u32::try_from(slots).unwrap_or(u32::MAX).clamp(1, cap)
}
