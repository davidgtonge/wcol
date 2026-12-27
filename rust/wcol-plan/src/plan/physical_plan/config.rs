//! Planner configuration and the reducer and node-count heuristics.

use super::*;
use crate::plan::refusal::bad_input;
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
    /// A scan's read window, in reads of [`MAX_REQUEST_BYTES`]: what its buffers hold together.
    pub fetch_depth: usize,
    /// Where set, a scan's window is split into a buffer for each column it reads and this many
    /// more, its reads ahead, at most [`WINDOW_BUFFERS`] in all; else `fetch_depth` buffers.
    pub reads_ahead: Option<usize>,
    /// The most a graph's scans' floors may take in all, evenly between them, when its host
    /// runs it within a memory budget ([`Self::within`]): a scanner holds less than its own
    /// limit if its scan's floor must.
    pub scans_memory: Option<usize>,
    /// The memory its host runs each graph within ([`Self::within`]), if it has a budget.
    pub memory: Option<usize>,
    /// How edges between different slots move.
    pub cross_slot: CrossSlot,
    /// What takes the plan's rows. A Parquet sink's placement follows the query: scan,
    /// filter, and projection sinks sit on the nodes; an aggregate, `ORDER BY`, or `LIMIT`
    /// sinks on the coordinator after that final step.
    pub sink: Sink,
    /// Output ordinals for `partitionBy`, in request order. Empty means one file
    /// per node. Non-empty is allowed only when every node already emits final
    /// rows. Aggregates, global `ORDER BY`, and `LIMIT` are rejected.
    pub partition_columns: Vec<u32>,
    /// Floor for `clamp(ceil(planned_bytes / min_bytes_per_node), 1, max_nodes)`.
    /// `1` keeps a caller-supplied slot list fully used. The coordinator Wasm
    /// sets this above a Q1-sized scan (~25 KB) so that scan stays on one node.
    pub min_bytes_per_node: u64,
    /// Account or deployment cap. Not a requested worker count.
    pub max_nodes: u32,
    /// When a grouped aggregate's estimated state exceeds one reducer, partition it.
    pub hash_aggregate: HashAggregateConfig,
    /// The fewest rows a query reads, once its filter has ruled out row groups by their footer
    /// bounds, for a text key to be grouped by its fingerprint
    /// ([`crate::plan::fingerprint_keys`]).
    pub fingerprint_rows: u64,
}

/// The fewest rows a fingerprint query reads, unless a job says
/// ([`PhysicalPlannerConfig::fingerprint_rows`]). Its second graph costs 4 to 11 ms whatever
/// it reads: on a 6-core Ryzen, 1.5 ms to plan it, 2.5 to open its scan and 1 to read the
/// texts back. On full hits each row read repays 7 to 21 ns of that where every row's URL is
/// grouped, and 1 to 3 ns where a filter drops most rows first (Q12), which so breaks even
/// between 2 and 11 million rows. Q36 and Q37 of ClickBench read 1.4 million rows, and took
/// 4 to 11 ms longer by fingerprint.
pub const FINGERPRINT_ROWS: u64 = 8_000_000;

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
    /// Start spilling when one reducer's accounted group table reaches this.
    /// Accounted bytes include keys, accumulators, retained hash capacity, and the interner.
    pub target_group_bytes: u64,
    /// Who sizes a reducer's table: the plan, or the host when it opens the graph
    /// ([`reducer_target`]). Not the reducer count.
    pub tables: Tables,
    /// The most reducers the planner picks on its own, in all, for an aggregate whose scans
    /// combine it in several families; it refuses the plan instead of going past this. An
    /// explicit `reducers` is bounded only by the stream limit. At least 1.
    pub max_reducers: u32,
    /// The most of them for an aggregate that one task writes, where its reducers share a few
    /// threads ([`PhysicalPlannerConfig::share_threads`]). At least 1.
    pub max_threaded: u32,
    /// The most partitions the planner picks on its own for an aggregate written as one
    /// Parquet shard a partition, each shard's sink beside its reducers. At least 1.
    pub max_shards: u32,
    /// The count a job fixes. `None` uses the memory estimate. One stays on gather, but for
    /// `COUNT(DISTINCT)`s of several columns, which need two.
    pub reducers: Option<FixedReducers>,
    /// Spill overflow groups to R2 instead of hard-failing the group budget. On by
    /// default so a skewed reducer degrades to runs rather than failing the job.
    pub group_spill_enabled: bool,
}

/// The reducers of an aggregate's hash exchange, or the tasks of a window's, as a job fixes
/// them: one, which keeps the gather plan, or a power of two a scan has output streams for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FixedReducers(u32);

impl FixedReducers {
    /// `count` as a job gives it, in its request's `hashReducers` or its host's override: the
    /// one check of either, so no exchange meets a count it must refuse or cut down.
    pub fn new(count: u32) -> WcolResult<Self> {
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
            // Scans are bound by R2 request latency, not bytes: eight 2 MiB fetches in
            // flight, and in flight plus resident at most sixteen, cap a node's read
            // buffering at 32 MiB.
            fetch_depth: 8,
            reads_ahead: None,
            scans_memory: None,
            memory: None,
            cross_slot: CrossSlot::DoRpcWcs,
            sink: Sink::ROWS,
            partition_columns: Vec::new(),
            min_bytes_per_node: 1,
            // Each scan is one input stream on a reducer, so this is also the scan ceiling.
            max_nodes: wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS as u32,
            hash_aggregate: HashAggregateConfig::default(),
            fingerprint_rows: FINGERPRINT_ROWS,
        }
    }
}

impl Default for HashAggregateConfig {
    fn default() -> Self {
        Self {
            target_group_bytes: 16 * 1024 * 1024,
            tables: Tables::Planned,
            // Up to the stream limit. The estimate picks more than 64 only for groups that do
            // not fit in 64: those spill whatever the count, and 128 reducers spread the spill
            // and its merge (Q32 at 32 x 128: 18-24 s against 37-44 s at 32 x 64).
            max_reducers: wcol_exec::transport::ports::MAX_STREAM_OUTPUT_PORTS as u32,
            max_threaded: wcol_exec::transport::ports::MAX_STREAM_OUTPUT_PORTS as u32,
            max_shards: wcol_exec::transport::ports::MAX_STREAM_OUTPUT_PORTS as u32,
            reducers: None,
            group_spill_enabled: true,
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

/// The native host's read window, in 2 MiB reads: it `pread`s a local file, whose reads take
/// tens of microseconds where R2's take 170 ms, so two reads' worth keeps a scan fed
/// (`fetch_depth` 8 is for R2). Each read less leaves a scan's floor 2 MiB smaller, for the
/// reducers.
pub const NATIVE_FETCH_DEPTH: usize = 2;

/// The native host's reads ahead: its window is split into a buffer for each column a scan
/// reads and one more. With two buffers in all, a scan of several columns drops buffers it has read to
/// make room for the column it waits on, and reads them again: Q22 read 8.6 GiB, 6.0 at eight.
pub const NATIVE_READS_AHEAD: usize = 1;

/// The most buffers a scan's window is split into: R2's eight 2 MiB reads. A wide scan's
/// columns share them, as smaller buffers would make reads too small.
pub const WINDOW_BUFFERS: usize = 8;

/// The most reducers the native host has for each scan, of which it has one a thread, or in all if
/// that is more. Each opens a table, and two buffers for each scan, whatever it is sent: at 4
/// threads and 10 million rows, 128 took Q10 a fifth more CPU time than 64. At 32, the larger
/// tables of Q32's 10 million groups took it a tenth more.
const REDUCERS_A_SCAN: u32 = 8;
const NATIVE_REDUCERS: u32 = 64;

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
        let tables = memory / hash.target_group_bytes.max(1);
        let reducers = largest_reducer_count(u32::try_from(tables).unwrap_or(u32::MAX));
        hash.max_reducers = hash.max_reducers.min(reducers);
        let scans = memory / 8 * SCAN_EIGHTHS;
        let sinks = (memory - scans) / shard_bytes();
        let shards = largest_reducer_count(u32::try_from(sinks).unwrap_or(u32::MAX));
        hash.max_shards = hash.max_shards.min(shards);
        self.scans_memory = Some(usize::try_from(scans).unwrap_or(usize::MAX));
        self.memory = Some(usize::try_from(memory).unwrap_or(usize::MAX));
    }

    /// Size the plan for a host whose tasks share its threads: no more reducers than keep those
    /// busy ([`REDUCERS_A_SCAN`]). Joins have as many tasks as their build sides need.
    pub fn share_threads(&mut self) {
        let reducers = self.max_nodes.saturating_mul(REDUCERS_A_SCAN);
        self.hash_aggregate.max_threaded = largest_reducer_count(reducers.max(NATIVE_REDUCERS));
    }

    /// What each scan of a graph of rows alone may take, as such scans take turns
    /// ([`ROW_SCAN_EIGHTHS`]): no scan is refused its floor for the scans beside it.
    pub fn row_scan_memory(&self) -> Option<usize> {
        self.memory
            .map(|memory| memory / 8 * ROW_SCAN_EIGHTHS as usize)
    }

    /// Size the plan to write its share of one table's files, `plans` writing it in turn: a graph
    /// that reads the table takes a scan for each file, and a JOIN may read it
    /// ([`MAX_SIDE_SCANS`]).
    pub fn share_files(&mut self, plans: usize) {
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
            (self.fetch_depth == 0, "fetch_depth"),
            (row_group_rows == Some(0), "parquet.row_group_rows"),
            (self.min_bytes_per_node == 0, "min_bytes_per_node"),
            (self.max_nodes == 0, "max_nodes"),
            (hash.max_reducers == 0, "hash_aggregate.max_reducers"),
            (hash.max_threaded == 0, "hash_aggregate.max_threaded"),
            (hash.max_shards == 0, "hash_aggregate.max_shards"),
            (
                hash.target_group_bytes == 0,
                "hash_aggregate.target_group_bytes",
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

/// The floor a host reserves for a finaliser that writes its partition's groups as a Parquet
/// shard, streamed from one reducer ([`wcol_exec::tasks::finalise::task_bytes`]): its sink holds
/// up to a row group's worth of rows, whatever the groups.
fn shard_bytes() -> u64 {
    use wcol_exec::tasks::finalise::coordinator::CoordinatorStep;
    use wcol_exec::tasks::finalise::{task_bytes, FinaliseInput, FinaliseProgram};
    let shard = FinaliseProgram {
        producer_count: 1,
        input: FinaliseInput::Stream,
        catalog: Vec::new(),
        group_by: Vec::new(),
        aggregates: Vec::new(),
        computed: Vec::new(),
        steps: vec![CoordinatorStep::Parquet {
            format: ExportFormat::plain(1),
            columns: Vec::new(),
        }],
    };
    let slots = wcol_exec::transport::port_budget::Slots::for_ports(1, 1);
    let parts = wcol_exec::transport::spill::RunParts::Any;
    task_bytes(&shard, 1, slots, parts).map_or(u64::MAX, |bytes| bytes as u64)
}

/// Bytes charged per group when no measured size is available, hash-table overhead included.
pub const ESTIMATED_GROUP_BYTES: u64 = 384;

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
}

/// Power-of-two reducer count for `groups` distinct keys. `1` keeps the gather plan.
pub fn hash_reducer_count(
    groups: u64,
    bytes_per_group: u64,
    target_group_bytes: u64,
    max_reducers: u32,
) -> Result<u32, PlaceError> {
    if groups == 0 || bytes_per_group == 0 || target_group_bytes == 0 {
        return Ok(1);
    }
    let memory = groups.saturating_mul(bytes_per_group);
    if memory <= target_group_bytes {
        return Ok(1);
    }
    let need = memory.div_ceil(target_group_bytes).max(2);
    let pow = need.next_power_of_two();
    let reducers = u32::try_from(pow)
        .map_err(|_| PlaceError::Unsupported("hash aggregate exceeds max reducers"))?;
    if reducers > max_reducers {
        return Err(PlaceError::Unsupported(
            "hash aggregate exceeds max reducers (host limit on input/output streams per node)",
        ));
    }
    Ok(reducers)
}

/// The most scans of a table: a task takes an input stream from each.
pub const MAX_SCANS: u32 = wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS as u32;

/// The most scans of either table of a JOIN: a join task takes an input stream from each scan of
/// both.
pub const MAX_SIDE_SCANS: u32 = MAX_SCANS / 2;

/// Who sizes a reducer's table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tables {
    /// The plan, to `target_group_bytes`: on Workers, where each reducer has an isolate of its
    /// own, and in any job that fixes the target.
    Planned,
    /// The native host, to each table's even share of the memory it runs the graph in, when it
    /// opens the graph (`docs/native-host.md` section 6): the plan gives no target of its own.
    HostShare,
}

/// The spill target of a graph's reducers, and of the finaliser that merges their output: the
/// planned target, or none of the plan's own, the host sizing each table to its share.
pub fn reducer_target(hash: &HashAggregateConfig) -> SpillTarget {
    match hash.tables {
        Tables::Planned => SpillTarget::Bytes(hash.target_group_bytes),
        Tables::HostShare => SpillTarget::HostShare,
    }
}

/// Estimated group state the gather plan may hold in one place. There every scan aggregates
/// its own rows and the coordinator merges the partials, so only partial rows cross the
/// network; a hash exchange ships every source row to reducers. Below this the merge is
/// cheaper even above one reducer's `target_group_bytes`: full-hits RegionID (a footer bound
/// of 131K groups) ran in 2.6–3.5s gathered against 4.0–4.4s through 16 reducers. The
/// estimate charges 384 bytes a group; the merge has no run-time budget to trip.
pub const GATHER_GROUP_BYTES: u64 = 64 * 1024 * 1024;

/// Rows one reducer ingests before another is worth starting. Measured on Cloudflare:
/// ~6M rows per reducer kept full-hits RegionID ingest to ~4s.
pub const ROWS_PER_REDUCER: u64 = 8 * 1024 * 1024;

/// Largest power of two the host can fan out to (reducers are a scan's output stream ports).
pub(super) fn largest_reducer_count(max_reducers: u32) -> u32 {
    let cap = max_reducers
        .min(wcol_exec::transport::ports::MAX_STREAM_OUTPUT_PORTS as u32)
        .max(1);
    1 << (31 - cap.leading_zeros())
}

/// Reducer count when the request does not fix one.
///
/// Memory decides *whether* to hash-partition: groups within [`GATHER_GROUP_BYTES`] stay on
/// the gather plan, where scans pre-aggregate. Once partitioned, the count also scales with input rows so every
/// reducer ingests a bounded share in parallel. A memory need above the host limit is capped
/// instead of refused when spill can absorb the excess, or when the need is only an upper
/// bound: a reducer that really overflows fails with the group-budget error.
pub fn auto_reducer_count(
    groups: u64,
    source_rows: u64,
    bytes_per_group: u64,
    hash: &HashAggregateConfig,
) -> Result<u32, PlaceError> {
    let need = GroupBytes::of(groups, source_rows, bytes_per_group);
    // An upper bound tells nothing: it stays partitioned.
    if matches!(need, GroupBytes::Estimate(bytes) if bytes <= GATHER_GROUP_BYTES) {
        return Ok(1);
    }
    let largest = largest_reducer_count(hash.max_reducers);
    let memory = match hash_reducer_count(groups, bytes_per_group, hash.target_group_bytes, largest)
    {
        Ok(count) => count,
        Err(_) if hash.group_spill_enabled || matches!(need, GroupBytes::UpperBound(_)) => largest,
        Err(err) => return Err(err),
    };
    if memory <= 1 {
        return Ok(1);
    }
    let input = u32::try_from(
        source_rows
            .div_ceil(ROWS_PER_REDUCER)
            .max(1)
            .next_power_of_two(),
    )
    .unwrap_or(largest);
    Ok(memory.max(input).min(largest))
}

/// How many tasks a hash join runs: enough that each holds at most
/// `target_group_bytes` of the build side's `build_bytes`, and joins at most
/// [`ROWS_PER_REDUCER`] of the probe side's `probe_rows`, as a power of two the host fans out
/// to, at most `max_reducers`: a task's build rows past its memory fail it.
pub fn join_task_count(build_bytes: u64, probe_rows: u64, hash: &HashAggregateConfig) -> u32 {
    let memory = build_bytes.div_ceil(hash.target_group_bytes.max(1));
    let input = probe_rows.div_ceil(ROWS_PER_REDUCER);
    let need = memory.max(input).max(1).next_power_of_two();
    let largest = largest_reducer_count(hash.max_reducers);
    u32::try_from(need).map_or(largest, |need| need.min(largest))
}

/// Distinct-group upper bound for `keys`. Falls back to `source_rows` when any
/// grouping column has no safe footer bound. The product of per-column bounds
/// is a joint-key upper bound; it is not a joint NDV estimate.
pub fn estimated_distinct_groups(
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
pub fn planned_node_slots(planned_bytes: u64, config: &PhysicalPlannerConfig) -> u32 {
    let min_bytes = config.min_bytes_per_node.max(1);
    let cap = config.max_nodes.max(1);
    let slots = planned_bytes.div_ceil(min_bytes).max(1);
    u32::try_from(slots).unwrap_or(u32::MAX).clamp(1, cap)
}
