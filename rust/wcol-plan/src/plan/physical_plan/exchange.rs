//! Hash and range exchanges between the scans and the tasks after them.

use super::*;
use crate::plan::{range_sample, range_sort};
use wcol_exec::tasks::reduce::program::SpillTarget;
use wcol_exec::tasks::scan::program::{distinct_columns, scan_computations, RowSend};
use wcol_parquet::Encoding;

/// How a hash exchange lays rows out over the tasks after it: each key of columns `keys` in
/// one of `partitions`. The hash is the aggregate's: `wcol_aggregate`'s key hash of the key
/// written as a GROUP BY of its columns writes it, its high half routed by
/// `wcol_aggregate::combine::route`. A row sent by it reaches the partition its group's
/// partials would.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Partitioning {
    pub keys: Vec<u32>,
    pub partitions: u32,
}

impl Partitioning {
    /// Keys of columns `keys` over `partitions`.
    pub fn by(keys: Vec<u32>, partitions: u32) -> Self {
        Self { keys, partitions }
    }

    /// What a producer sends its rows by to land laid out this way ([`RowSend::Hash`]).
    pub(crate) fn row_send(&self) -> RowSend {
        RowSend::Hash {
            keys: self.keys.clone(),
            partitions: self.partitions,
            tells: None,
        }
    }
}

/// The split points of the range exchange of a sorted Parquet export of rows on two or more
/// nodes. Each range worker sorts and writes one slice of the answer. Not for a LIMIT or
/// OFFSET, which counts rows from the start of the whole answer, which no range worker sees:
/// such an export sorts at one root, as a row top-k does. So does one by a number without footer
/// bounds, which has no split points: on the native host, whose tasks share its memory, and
/// elsewhere where its rows fit one worker. And so does one by a key of one value, and one on a
/// host with no room for a second worker's floor.
///
/// A number without bounds after a key with them leaves the split points to that key. Such an
/// export sorts at one root too, unless the host has room for the rows, whose bytes the footer
/// tells, and for the other workers: one range may have nearly all the rows, and what one root had
/// the memory for is not to be refused.
///
/// A range worker holds all its rows, as that root does, for a sort does not spill: past what memory
/// it is granted for them, the export is refused.
pub(super) fn range_exchange_for(
    plan: &WcolLogicalPlan,
    project: Option<&[u32]>,
    node_count: usize,
    rows: Rows,
    config: &PhysicalPlannerConfig,
    metadata: &ParquetMetadataCatalog,
) -> Result<Option<Vec<Vec<Literal>>>, PlaceError> {
    if node_count < 2 || plan.limit.is_some() {
        return Ok(None);
    }
    let columns = held_columns(plan, project);
    let bytes = sorted_bytes(&columns, rows.source, metadata);
    // On Workers, whose range workers each have an isolate's memory.
    let isolated = (config.cross_slot == CrossSlot::DoRpcWcs).then_some(bytes);
    let samples = range_sample::samples_from_catalog(&plan.sort, metadata)?;
    let of_every_key = |samples: &Vec<Vec<Literal>>| samples[0].len() == plan.sort.len();
    let bounded = samples.as_ref().is_some_and(of_every_key);
    let one_root = || match isolated {
        None => !text_bytes_known(&columns, metadata),
        Some(bytes) => range_sort::fits_one(bytes),
    };
    if !bounded && one_root() {
        return Ok(None);
    }
    let Some(samples) = samples else {
        return match isolated {
            None => Ok(None),
            Some(_) => Err(PlaceError::Unsupported(
                "a sorted export of more rows than one worker holds, by a number whose least and \
                 greatest values the footer does not give: sort by another column, or add a LIMIT",
            )),
        };
    };
    let by_count = range_sort::sort_partitions(rows.source.saturating_mul(16));
    let partitions = match isolated {
        None => {
            let shared = shared_workers(bytes, config, metadata);
            let workers = match bounded {
                true => by_count.max(shared),
                false => shared,
            };
            workers.min(config.max_range_workers)
        }
        Some(bytes) => isolated_partitions(plan, by_count, bytes, metadata)?,
    };
    if partitions < 2 {
        return Ok(None);
    }
    let splits = range_sample::boundaries_from_samples(&plan.sort, partitions, samples)?;
    Ok((!splits.is_empty()).then_some(splits))
}

/// The most range workers that share their host's memory ([`range_sort::shared_partitions`]): none
/// where no budget is known, and for a join, whose rows' text no footer tells of.
fn shared_workers(
    bytes: u64,
    config: &PhysicalPlannerConfig,
    metadata: &ParquetMetadataCatalog,
) -> u32 {
    match config.memory {
        Some(memory) if !metadata.objects.is_empty() => {
            // The most scans are one a thread, or four where the files are elsewhere, and no more
            // than the files that a target size asks for.
            let threads = config.max_nodes;
            range_sort::shared_partitions(threads, bytes, memory.graph as u64, shard_bytes())
        }
        _ => 0,
    }
}

/// The range workers, an isolate each, that hold `bytes` of `plan`'s rows, where `by_count` are
/// what the rows' count alone asks. Nothing says how many rows a filter keeps, or a join gives,
/// which reads no object: such a plan is never refused, and takes more than `by_count` only
/// where those could not hold every row. A table's deleted rows count as kept, for the footers do.
fn isolated_partitions(
    plan: &WcolLogicalPlan,
    by_count: u32,
    bytes: u64,
    metadata: &ParquetMetadataCatalog,
) -> Result<u32, PlaceError> {
    let all_rows = plan.filter.is_empty() && !metadata.objects.is_empty();
    if all_rows && !range_sort::fits_isolates(bytes, range_sort::MOST) {
        return Err(PlaceError::Unsupported(
            "a sorted export of more bytes than the most range workers hold: select fewer \
             columns, or add a filter or a LIMIT",
        ));
    }
    if !all_rows && range_sort::fits_isolates(bytes, by_count) {
        return Ok(by_count);
    }
    Ok(range_sort::sort_partitions(bytes))
}

/// The columns a sort's worker holds of `plan`'s rows: those it writes, and those it sorts by.
fn held_columns(plan: &WcolLogicalPlan, project: Option<&[u32]>) -> Vec<u32> {
    let mut columns = project.unwrap_or(&plan.columns).to_vec();
    columns.extend(plan.sort.iter().filter_map(|key| match key.target {
        SortTarget::Column(column) => Some(column),
        _ => None,
    }));
    columns.sort_unstable();
    columns.dedup();
    columns
}

/// The bytes a sort of `rows` rows of `columns` holds, as the footer tells: each value as a word,
/// and a text's bytes besides, the size of all its pages once decompressed. That is too little
/// where a dictionary holds a repeated text once, where the footer gives no size, so that the
/// pages' bytes in the file stand for it, and for a computed text, of which it says nothing; and
/// too much where a filter skips row groups.
fn sorted_bytes(columns: &[u32], rows: u64, metadata: &ParquetMetadataCatalog) -> u64 {
    let text = |column: &u32| {
        let leaf = metadata.leaf(*column).and_then(|leaf| leaf.physical);
        columns.contains(column) && leaf.is_some_and(PhysicalType::is_bytes)
    };
    let chunks = metadata.objects.iter().flat_map(|object| &object.chunks);
    let texts = chunks.filter(|chunk| text(&chunk.column));
    texts.fold(
        rows.saturating_mul(window_row_bytes(columns.len(), &[])),
        |bytes, chunk| bytes.saturating_add(chunk.weight()),
    )
}

/// Whether the footer tells the bytes of every text of `columns`, as [`sorted_bytes`] counts them:
/// none is computed, and none lies in pages that hold what texts share once, as a dictionary does.
fn text_bytes_known(columns: &[u32], metadata: &ParquetMetadataCatalog) -> bool {
    let shared = Encoding::Dictionary.codes() | Encoding::DeltaByteArray.codes();
    let whole = |chunk: &ChunkMeta| {
        chunk.uncompressed.is_some()
            && chunk.dictionary_bytes.is_none()
            && chunk.encodings.is_some_and(|used| used & shared == 0)
    };
    columns.iter().all(|&column| {
        let number = metadata.physical(column).is_some_and(|p| !p.is_bytes());
        let chunks = metadata.objects.iter().flat_map(|object| &object.chunks);
        let mut own = chunks.filter(|chunk| chunk.column == column).peekable();
        number || (own.peek().is_some() && own.all(whole))
    })
}

/// The hash exchange of a row query's windows: the columns every one partitions by, at least
/// one, and its window tasks, at least two; `None` keeps them at one root, as a window with no
/// PARTITION BY, windows partitioned by no column in common, and a host other than the native
/// one do. A window task holds its rows until they have all come, or spills them by partition: its
/// tasks are counted by their rows ([`window_task_count`]), or given by the job's reducer count or
/// its host's. `row_bytes`: what a row held takes ([`window_row_bytes`]).
pub(super) fn window_exchange_for(
    windows: &[Window],
    source_rows: u64,
    row_bytes: u64,
    config: &PhysicalPlannerConfig,
    metadata: &ParquetMetadataCatalog,
) -> Result<Option<Partitioning>, PlaceError> {
    let keys = wcol_exec::kernels::window::shared_partition(windows);
    // The scans hash source columns, as an aggregate's exchange does.
    let hashable = |key: &u32| metadata.leaf(*key).is_some();
    if config.cross_slot != CrossSlot::Thread || keys.is_empty() || !keys.iter().all(hashable) {
        return Ok(None);
    }
    let hash = &config.hash_aggregate;
    let partitions = match hash.reducers {
        Reducers::Fixed(count) | Reducers::Preferred(count) => count.get(),
        Reducers::Planned => window_task_count(source_rows, row_bytes, hash),
    };
    Ok((partitions > 1).then(|| Partitioning::by(keys, partitions)))
}

/// What a window task holds for a row of `columns` columns, as estimated before any is read:
/// each value as a word and whether it is there, one of them twice as its column is gathered,
/// its place in a window's order, and the values of `windows`.
pub(super) fn window_row_bytes(columns: usize, windows: &[Window]) -> u64 {
    use wcol_exec::kernels::{sort::SORT_ROW_BYTES, window};
    let columns = (columns + 1) * (size_of::<u64>() + 1);
    let values: usize = windows.iter().map(window::window_row_bytes).sum();
    (columns + SORT_ROW_BYTES + values) as u64
}

/// The window tasks for `rows` rows of `row_bytes` each: one, the root, while they fit what
/// a gather holds ([`GATHER_GROUP_BYTES`]); else enough for each to hold and sort at most
/// [`ROWS_PER_WINDOW_TASK`] and, where the plan sizes each task's memory, a reducer's target; a
/// power of two, within the reducers the plan may have. Tasks that share their host's memory, as
/// the native host's do, need no more to fit it: more cost floors, not peak.
pub(crate) fn window_task_count(rows: u64, row_bytes: u64, hash: &HashAggregateConfig) -> u32 {
    let bytes = rows.saturating_mul(row_bytes);
    if bytes <= GATHER_GROUP_BYTES {
        return 1;
    }
    let largest = largest_reducer_count(hash.max_reducers);
    let memory = match hash.spill_target {
        SpillTarget::Bytes(target) => bytes.div_ceil(target.max(1)),
        SpillTarget::HostShare => 1,
    };
    let input = rows.div_ceil(ROWS_PER_WINDOW_TASK);
    let need = memory.max(input).next_power_of_two();
    u32::try_from(need).unwrap_or(u32::MAX).min(largest)
}

/// Exchange keys of a hash aggregate. A `COUNT(DISTINCT)` also partitions on the value it
/// counts, including when `SUM` or `COUNT` sit beside it. One (group, value) pair reaches one
/// reducer; that reducer folds the value away and the finalizer sums the partial sums and the
/// partial distinct counts. Partitioning on the group alone would leave every distinct value of
/// a large group on one reducer. `COUNT(DISTINCT)`s of several columns are a computation each
/// ([`scan_computations`]), partitioned on its own value: the first past the group stands for
/// them here.
pub(crate) fn exchange_keys(group_by: &[u32], aggregates: &[AggExpr]) -> Vec<u32> {
    let value = distinct_columns(aggregates)
        .into_iter()
        .find(|column| !group_by.contains(column));
    group_by.iter().copied().chain(value).collect()
}

/// What the groups of `aggregate` take, as the footers bound them: those of its computation that
/// needs most, as each has tables of its own. A `COUNT(DISTINCT)`'s groups are its (group, value)
/// pairs. Nothing without keys.
pub(super) fn group_bytes(
    aggregate: &Aggregate,
    metadata: &ParquetMetadataCatalog,
    source_rows: u64,
) -> GroupBytes {
    scan_computations(&aggregate.group_by, &aggregate.aggregates)
        .iter()
        .map(|(group_by, aggregates)| {
            let keys = exchange_keys(group_by, aggregates);
            let groups = estimated_distinct_groups(&keys, metadata, source_rows);
            GroupBytes::of(groups, source_rows, group_state_bytes(aggregates))
        })
        .max_by_key(|need| need.bytes())
        .unwrap_or(GroupBytes::NONE)
}

/// Groups a reducer must own on average before a `COUNT(DISTINCT)` partitions on the group
/// alone. Below it (Q8/Q9 by RegionID) one large group's values would all reach one reducer,
/// so the counted value joins the keys and the scans route each pair by both. Above it (Q13 by
/// SearchPhrase) each group is complete on one reducer, its count is final there, and reducers
/// can rank before the finalizer.
pub(super) const GROUP_ONLY_DISTINCT_MIN_GROUPS: u64 = 4096;

/// Dictionary pages below this mark a key with few values. A string key has no footer bound,
/// but its dictionary page size shows it: on full hits MobilePhoneModel's largest page is
/// 829 bytes and SearchPhrase's about 600 KB.
pub(super) const FEW_VALUES_DICTIONARY_BYTES: u64 = 64 * 1024;

/// Every chunk of `column` is dictionary-encoded with a small dictionary.
pub(crate) fn few_valued_key(column: u32, metadata: &ParquetMetadataCatalog) -> bool {
    (metadata.leaf(column))
        .and_then(|leaf| leaf.dictionary_bytes)
        .is_some_and(|bytes| bytes < FEW_VALUES_DICTIONARY_BYTES)
}

/// Planned state of one group: the fixed estimate, plus a dense sketch's registers for each
/// approximate distinct. On the gather plan every scan holds every group's sketches.
fn group_state_bytes(aggregates: &[AggExpr]) -> u64 {
    let sketches = aggregates
        .iter()
        .filter(|agg| agg.kind() == Some(AggKind::ApproxDistinct))
        .count() as u64;
    ESTIMATED_GROUP_BYTES + sketches * wcol_aggregate::agg::REGISTERS as u64
}

/// Whether each of `partitions` holds many groups of `group_by`, at least
/// [`GROUP_ONLY_DISTINCT_MIN_GROUPS`] on average, as far as the footer tells.
pub(super) fn many_groups(
    group_by: &[u32],
    partitions: u32,
    metadata: &ParquetMetadataCatalog,
    source_rows: u64,
) -> bool {
    !group_by.iter().all(|key| few_valued_key(*key, metadata))
        && estimated_distinct_groups(group_by, metadata, source_rows)
            >= u64::from(partitions).saturating_mul(GROUP_ONLY_DISTINCT_MIN_GROUPS)
}

/// The hash exchange of an aggregate: its keys and partitions, at least two, or `None` for the
/// gather plan. With a writer for each partition there are no more of them than memory holds
/// writers for.
pub(super) fn hash_exchange_for(
    plan: &WcolLogicalPlan,
    hash: &HashAggregateConfig,
    rows: Rows,
    metadata: &ParquetMetadataCatalog,
    writers: Writers,
) -> Result<Option<(HashKeys, u32)>, PlaceError> {
    let Some(agg) = plan.aggregate() else {
        return Ok(None);
    };
    // `COUNT(DISTINCT)`s of several columns are a computation each, which only a hash exchange
    // keeps apart: a gather scan has one port, so one computation.
    let several = distinct_columns(&agg.aggregates).len() > 1;
    let gather = || match several {
        true => Err(PlaceError::Unsupported(
            "COUNT(DISTINCT) of several columns without a hash exchange",
        )),
        false => Ok(None),
    };
    let keys = exchange_keys(&agg.group_by, &agg.aggregates);
    if keys.is_empty() || metadata.leaves.is_empty() {
        return gather();
    }
    let families = scan_computations(&agg.group_by, &agg.aggregates)
        .len()
        .max(1) as u32;
    // Each family has reducers of its own: a scan's streams, and the host's reducers, are shared
    // between them.
    let port_cap = (wcol_exec::transport::ports::MAX_STREAM_OUTPUT_PORTS as u32 / families).max(1);
    let most = port_cap.min(hash.host_reducers / families).max(1);
    // COUNT(DISTINCT) beside SUM/COUNT/AVG is summable once each (group, value) is on one
    // reducer. The estimate then includes the distinct column, so a value with no footer
    // bound cannot stay on the gather plan. Every aggregate partitions: an approximate
    // distinct's sketches merge per group, so routing by group sends each group's sketch
    // once instead of once per scan.
    for key in &keys {
        // Integer, float, and string keys all hash by logical value. BYTE_ARRAY and
        // FIXED_LEN_BYTE_ARRAY (6, 7) hash the UTF-8 bytes, never the row-group dictionary id.
        if metadata.leaf(*key).is_none() {
            return gather();
        }
    }
    let reducers = match hash.reducers {
        Reducers::Fixed(count) if count.get() <= 1 && !several => return Ok(None),
        // An explicit count is the caller's choice: only the stream limit bounds it, not
        // the ceiling the planner keeps for its own choice. Each family takes that many of a
        // scan's streams, which a count valid alone may so pass.
        Reducers::Fixed(count) if count.get() > port_cap => {
            return Err(PlaceError::Unsupported(
                "hash reducer count exceeds the per-node output stream limit",
            ));
        }
        Reducers::Fixed(count) => count.get(),
        Reducers::Preferred(count) => preferred_reducers(count, most),
        Reducers::Planned => {
            // Each family has its own reducers: the most in all are shared between them. A
            // partition written as a shard is one shard whatever its families.
            let mut hash = hash.clone();
            let shards = match writers {
                Writers::EachPartition => hash.max_shards,
                Writers::One => u32::MAX,
            };
            hash.max_reducers = (hash.max_reducers / families).min(shards).clamp(1, most);
            auto_reducer_count(rows.groups, rows.source, &hash)
        }
    };
    let reducers = match several {
        true => reducers.max(2),
        false => reducers,
    };
    if reducers <= 1 {
        return Ok(None);
    }
    if reducers.saturating_mul(families) > hash.host_reducers {
        return Err(PlaceError::ReducersPastHost {
            reducers,
            families,
            most: hash.host_reducers,
        });
    }
    // Few-valued keys (Q10/Q11 by MobilePhoneModel) keep the value in the keys: grouping
    // alone would put each large model's users on one reducer.
    let group_only = keys.len() > agg.group_by.len()
        && !agg.group_by.is_empty()
        && many_groups(&agg.group_by, reducers, metadata, rows.source);
    let keys = match keys.get(agg.group_by.len()) {
        Some(&value) if !group_only => HashKeys::GroupsAndValue(value),
        _ => HashKeys::Groups,
    };
    Ok(Some((keys, reducers)))
}
