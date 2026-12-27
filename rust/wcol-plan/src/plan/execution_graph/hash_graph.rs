//! A hash aggregate's graph: scans partition their partials to reducers, which a finaliser
//! reads, and which of its groups each reducer keeps.

use super::*;
use crate::plan::physical_plan::{reducer_target, HashKeys, Merge, Writers};
use crate::plan::query_dispatch::computed_catalog_column;
use crate::plan::refusal::Refusal;
use core::ops::Range;
use hash_layout::{HashLayout, HashShape, Join};
use wcol_aggregate::{CountBound, Cut};
use wcol_exec::program::compute::{ColumnExpr, Computed, Type};
use wcol_exec::program::types::{AggExpr, AggKind, KeyOrder, SortKey, SortTarget};
use wcol_exec::tasks::scan::program::{scan_computations, ScanOutput};

/// The reducer's rank holds `skip + fetch` groups' counts
/// ([`wcol_aggregate::Reducer::rank_bytes`]); past this the planner gives the reducer no rank,
/// and the finalizer cuts the same rows from more groups (`limit-and-rank.md`, decision 3).
const RANK_BYTES: usize = 1 << 20;

/// Whether the rank of `config`, a reducer's, holds at most [`RANK_BYTES`].
pub(super) fn rank_fits(config: &wcol_aggregate::Config) -> bool {
    wcol_aggregate::Reducer::rank_bytes(config).is_ok_and(|bytes| bytes <= RANK_BYTES)
}

/// A hash graph's reducer settings: the reducer's, refused where it cannot run them. Decided
/// once per plan, so every reducer of a job runs the same.
pub(super) fn hash_reducer(reducer: HashReducerProgram) -> Result<HashReducerProgram, Refusal> {
    // Its frames' cap is its host's output slot, known when the task opens.
    let frame_bytes = wcol_aggregate::stream::MAX_FRAME;
    let config = |reducer: &HashReducerProgram| {
        wcol_exec::tasks::reduce::config(reducer, 1, frame_bytes).map_err(Refusal::Reducer)
    };
    if config(&reducer).is_ok_and(|config| rank_fits(&config)) {
        return Ok(reducer);
    }
    let unranked = HashReducerProgram {
        cut: Cut::None,
        ties: Vec::new(),
        ..reducer
    };
    config(&unranked)?;
    Ok(unranked)
}

/// The program of the reducer of `partition`.
pub(super) fn hash_reducer_program(reducer: &HashReducerProgram, partition: u32) -> TaskProgram {
    TaskProgram::Reducer(HashReducerProgram {
        spill: (reducer.spill.0, partition),
        ..reducer.clone()
    })
}

/// Adds a task of `reducer` for each of `partitions`, the reducers' numbers in the graph, each on
/// a slot of its own: `slot` is that of number 0.
fn add_reducers(
    tasks: &mut Vec<ExecutionTask>,
    reducer: &HashReducerProgram,
    partitions: Range<u32>,
    slot: u32,
) {
    for partition in partitions {
        tasks.push(ExecutionTask::fed_by_edges(
            tasks.len() as u32,
            SlotId::Node(slot + partition),
            hash_reducer_program(reducer, partition),
        ));
    }
}

/// Which of its groups a reducer sends on.
struct Kept {
    cut: Cut,
    ties: Vec<u32>,
    having: Option<CountBound>,
}

impl Kept {
    const ALL: Self = Self {
        cut: Cut::None,
        ties: Vec::new(),
        having: None,
    };

    /// Those of one family's reducer that the finaliser of `merge` may need, `whole` when it
    /// holds whole groups. It then applies HAVING, and cuts them to the LIMIT's `skip + fetch`:
    /// the top by count, the least by key when group keys alone order them, or any when nothing
    /// orders them. No reducer may rank what HAVING has yet to drop.
    fn of(keys: HashKeys, merge: &Merge, whole: bool) -> Self {
        let having = merge.aggregate.bound();
        let (cut, ties) = match rank_count_aggregate(keys, merge) {
            Some((aggregate, ties)) if whole || having.is_none() => {
                (Cut::Rank(aggregate as usize), ties)
            }
            None if whole && unordered_limit(merge) => (Cut::Any, Vec::new()),
            None if whole => {
                key_order(merge).map_or((Cut::None, Vec::new()), |ties| (Cut::Least, ties))
            }
            _ => (Cut::None, Vec::new()),
        };
        Self {
            cut,
            ties,
            having: having.filter(|_| whole),
        }
    }
}

/// Gives `programs`' group partials, their first combine's, the schema of the folded output of
/// `aggregates`' reducers, for a reducer to read beside that output: in the place of each
/// COUNT(DISTINCT), whose values go to other reducers, the COUNT of a column that is always NULL.
fn pad_partials(programs: &mut [NodeProgram], aggregates: &[AggExpr]) -> WcolResult<()> {
    for NodeProgram { program, .. } in programs {
        let null = Computed {
            id: program.catalog.len() as u32,
            expr: ColumnExpr::Case {
                branches: Vec::new(),
                otherwise: None,
                of: Type::Int,
            },
        };
        let ScanOutput::Combine(combines) = &mut program.output else {
            return Err("a hash graph's scans combine".into());
        };
        let padded = |agg: &AggExpr| match agg.kind {
            AggKind::CountDistinct => AggExpr {
                kind: AggKind::Count,
                column: Some(null.id),
                ..*agg
            },
            _ => *agg,
        };
        combines[0].aggregates = aggregates.iter().map(padded).collect();
        let entry = computed_catalog_column(&null, &program.catalog)?;
        program.catalog.push(entry);
        program.computed.push(null);
    }
    Ok(())
}

/// Scan tasks emit their partials partitioned by `keys` over `partitions`: the group keys, or a
/// COUNT(DISTINCT)'s group and value (`hash_exchange_for`). One reducer task owns each
/// partition of a family. The finalizer merges reducer partials, then runs `steps`; it does not
/// see the scan rows.
///
/// Several families that partition by the group keys each hold a part of the same groups on one
/// partition. The ordinary aggregates' reducers join them there, where the host runs a reducer
/// that reads reducers and it has a port for each: they read the scans' partials
/// ([`pad_partials`]), or none where every aggregate is a distinct count, and the other
/// families' output. The finaliser, one task, would else join every group.
pub(crate) fn build_hash_graph(
    mut programs: Vec<NodeProgram>,
    keys: HashKeys,
    partitions: u32,
    merge: &Merge,
    config: &PhysicalPlannerConfig,
    steps: Vec<CoordinatorStep>,
) -> WcolResult<ExecutionPlan> {
    let Some(first) = programs.first() else {
        return Err("hash graph has no scans or reducers".into());
    };
    if partitions == 0 {
        return Err("hash graph has no scans or reducers".into());
    }
    let scans = programs.len() as u32;
    let aggregate = &merge.aggregate;
    // The computations each scan combines, one output port per partition each.
    let families = scan_computations(&aggregate.group_by, &aggregate.aggregates);
    let distinct = |agg: &AggExpr| agg.kind == AggKind::CountDistinct;
    let layout = HashLayout::of(HashShape {
        scans,
        families: families.len() as u32,
        partitions,
        keys,
        ordinary: !families[0].1.iter().any(distinct),
        cross_slot: config.cross_slot,
    });
    check_stream_pool_layout(0, layout.scan_ports(), "hash scan")?;
    check_stream_pool_layout(scans, 1, "hash reducer")?;
    check_stream_pool_layout(layout.scan_ports(), 1, "hash finalizer")?;
    let graph = HashGraph {
        scans,
        partitions,
        keys,
        layout,
        catalog: first.program.catalog.clone(),
        merge,
        folded: Merge {
            aggregate: aggregate.folded(),
            ..merge.clone()
        },
        config,
    };
    if layout.join == Join::FirstFamily {
        pad_partials(&mut programs, &aggregate.aggregates)?;
    }
    // The slot of the first reducer.
    let slot = programs.iter().map(|node| node.node.0).max().unwrap_or(0) + 1;
    let mut tasks = scan_tasks(programs, ScanSlots::Nodes);
    for (reducer, numbers) in graph.reducers(&families)? {
        add_reducers(&mut tasks, &reducer, numbers, slot);
    }
    let edges = graph.reducer_edges(&tasks);
    match (merge.writers, layout.whole) {
        (Writers::EachPartition, true) => graph.sharded(tasks, edges, slot, steps),
        (Writers::EachPartition, false) | (Writers::One, _) => graph.merged(tasks, edges, steps),
    }
}

/// What each step of building a hash graph reads.
struct HashGraph<'a> {
    scans: u32,
    partitions: u32,
    keys: HashKeys,
    layout: HashLayout,
    /// The scans' catalog before any padding, which every reducer and the finaliser read by.
    catalog: Vec<wcol_data::catalog::CatalogColumn>,
    merge: &'a Merge,
    /// `merge` with the aggregates of the reducers' output, whose COUNT(DISTINCT)s are folded.
    folded: Merge,
    config: &'a PhysicalPlannerConfig,
}

impl HashGraph<'_> {
    /// Each reducer program with the numbers of its tasks: the joining reducers' first, where
    /// any join, then each family's that has reducers of its own.
    fn reducers(
        &self,
        families: &[(Vec<u32>, Vec<AggExpr>)],
    ) -> Result<Vec<(HashReducerProgram, Range<u32>)>, Refusal> {
        let (keys, whole) = (self.keys, self.layout.whole);
        let mut reducers = Vec::new();
        if let Some(inputs) = self.layout.joining_inputs() {
            let kept = Kept::of(keys, &self.folded, whole);
            let joining = self.reducer(inputs, &self.folded.aggregate.aggregates, kept, None)?;
            reducers.push((joining, 0..self.partitions));
        }
        for (family, (_, aggregates)) in (0..).zip(families) {
            let Some(numbers) = self.layout.family(family) else {
                continue;
            };
            let (kept, emitted) = match families.len() {
                1 => (Kept::of(keys, self.merge, whole), None),
                // Padded to every family's aggregates, its own folded.
                _ => (Kept::ALL, Some(self.merge.aggregate.aggregates.clone())),
            };
            let program = self.reducer(self.scans, aggregates, kept, emitted)?;
            reducers.push((program, numbers));
        }
        Ok(reducers)
    }

    /// The settings of a reducer that reads `producer_count` streams of `aggregates` and sends
    /// on the groups `kept`.
    fn reducer(
        &self,
        producer_count: u32,
        aggregates: &[AggExpr],
        kept: Kept,
        emit_aggregates: Option<Vec<AggExpr>>,
    ) -> Result<HashReducerProgram, Refusal> {
        let hash = &self.config.hash_aggregate;
        if !hash.group_spill_enabled {
            return Err(Refusal::GroupsMayNotSpill);
        }
        let limit = self.merge.limit;
        let (skip, fetch) = limit.map_or((0, None), |limit| (limit.skip, limit.fetch));
        // Each task's program takes its own partition ([`hash_reducer_program`]).
        let unplaced = 0;
        hash_reducer(HashReducerProgram {
            producer_count,
            catalog: self.catalog.clone(),
            group_by: self.merge.aggregate.group_by.clone(),
            aggregates: aggregates.to_vec(),
            skip,
            fetch,
            cut: kept.cut,
            ties: kept.ties,
            having: kept.having,
            spill: (reducer_target(hash), unplaced),
            emit_aggregates,
        })
    }

    /// The edges into the reducers of `tasks`, the scans then the reducers: each scan's partials
    /// to the reducers that read scans, a partition each, and a family's reducers to the joining
    /// one of their partition, where any joins.
    fn reducer_edges(&self, tasks: &[ExecutionTask]) -> Vec<ExecutionEdge> {
        let (scans, reducers) = tasks.split_at(self.scans as usize);
        let fed = reducers[self.layout.first_fed() as usize..].iter();
        let mut edges = partition_edges(scans, fed, self.config);
        let (read, folding) = reducers.split_at(self.layout.outputs() as usize);
        for (reducer, joining) in folding.iter().zip(read.iter().cycle()) {
            edges.push(edge(reducer, joining, EdgeStream::Whole, self.config));
        }
        edges
    }

    /// The finaliser of `producer_count` streams of the reducers' output, read as `input`.
    fn finaliser(
        &self,
        producer_count: u32,
        input: FinaliseInput,
        steps: Vec<CoordinatorStep>,
    ) -> Result<TaskProgram, Refusal> {
        let aggregate = &self.merge.aggregate;
        finaliser_program(
            producer_count,
            input,
            self.catalog.clone(),
            aggregate.group_by.clone(),
            self.folded.aggregate.aggregates.clone(),
            aggregate.computed.clone(),
            steps,
        )
        .map(TaskProgram::Finaliser)
    }

    /// A shard per partition, written from that partition alone on its reducer's slot, `slot`
    /// that of the first: it needs whole groups there. An ungrouped COUNT(DISTINCT)'s one count
    /// is spread over every partition, and [`Self::merged`]'s one finaliser adds them up.
    fn sharded(
        &self,
        mut tasks: Vec<ExecutionTask>,
        mut edges: Vec<ExecutionEdge>,
        slot: u32,
        steps: Vec<CoordinatorStep>,
    ) -> WcolResult<ExecutionPlan> {
        let export_base = tasks.len() as u32;
        for partition in 0..self.layout.outputs() {
            let program = self.finaliser(1, FinaliseInput::Stream, steps.clone())?;
            let (id, slot) = (export_base + partition, SlotId::Node(slot + partition));
            tasks.push(ExecutionTask::fed_by_edges(id, slot, program));
            edges.push(ExecutionEdge {
                from: self.scans + partition,
                to: id,
                transport: EdgeTransport::Colocated,
                stream: EdgeStream::Whole,
            });
        }
        let root_output = sink_output(self.merge.sink);
        Ok(execution_graph(tasks, edges, export_base, root_output))
    }

    /// One finaliser on the coordinator's slot, which merges the reducers it reads.
    fn merged(
        &self,
        mut tasks: Vec<ExecutionTask>,
        mut edges: Vec<ExecutionEdge>,
        steps: Vec<CoordinatorStep>,
    ) -> WcolResult<ExecutionPlan> {
        let outputs = self.layout.outputs();
        // Its table is sized as a reducer's, and its spill runs follow the reducers' sessions.
        let input = FinaliseInput::Merge {
            spill_target: reducer_target(&self.config.hash_aggregate),
            partition: self.layout.reducers(),
            having: (self.merge.aggregate.bound()).filter(|_| !self.layout.whole),
        };
        let program = self.finaliser(outputs, input, steps)?;
        let root = ExecutionTask::fed_by_edges(tasks.len() as u32, SlotId::Coordinator, program);
        let read = &tasks[self.scans as usize..][..outputs as usize];
        edges.extend(whole_streams(read, &root, self.config));
        let root_id = root.id;
        tasks.push(root);
        let root_output = sink_output(self.merge.sink);
        Ok(execution_graph(tasks, edges, root_id, root_output))
    }
}

/// Whether the query takes any `skip + fetch` of its groups: a LIMIT, and after the final
/// aggregate nothing that orders or keeps them. Not of a COUNT(DISTINCT), whose groups a reducer
/// folds from pairs only as it outputs them.
pub(super) fn unordered_limit(merge: &Merge) -> bool {
    let distinct = merge
        .aggregate
        .aggregates
        .iter()
        .any(|agg| agg.kind == AggKind::CountDistinct);
    let limit = merge.limit.is_some_and(|limit| limit.fetch.is_some());
    merge.sort.is_empty() && merge.aggregate.keep.is_none() && !distinct && limit
}

/// The group-by positions a LIMIT orders groups by when its ORDER BY names group keys alone,
/// each ascending with NULLs last ([`tie_parts`]): a reducer of whole groups keeps the least by
/// them. None with a COUNT(DISTINCT), whose pairs no cut takes, or a HAVING no reducer runs.
pub(super) fn key_order(merge: &Merge) -> Option<Vec<u32>> {
    let distinct = merge
        .aggregate
        .aggregates
        .iter()
        .any(|agg| agg.kind == AggKind::CountDistinct);
    let limit = merge.limit.is_some_and(|limit| limit.fetch.is_some());
    if merge.sort.is_empty() || merge.aggregate.keep.is_some() || distinct || !limit {
        return None;
    }
    tie_parts(&merge.sort, &merge.aggregate.group_by)
}

/// The count aggregate a final top-k orders by, and the group-by positions that order the
/// groups tied on it ([`tie_parts`]), of a hash exchange on `keys`.
///
/// Only a descending `Count` or `CountStar` first, with a limit, its ties ordered by group
/// keys, no `COUNT(DISTINCT)` hiding in the same aggregate, and no HAVING but a count's bound,
/// which a reducer runs before it ranks. Anything else still emits every group.
pub(super) fn rank_count_aggregate(keys: HashKeys, merge: &Merge) -> Option<(u32, Vec<u32>)> {
    if merge.aggregate.keep.is_some() {
        return None;
    }
    let group_by = merge.aggregate.group_by.as_slice();
    // A distinct count is final on a reducer only when the exchange kept each group whole.
    let groups_whole = keys == HashKeys::Groups;
    let (first, ties) = merge.sort.split_first()?;
    if merge.limit?.fetch.is_none() || !first.order.descending {
        return None;
    }
    let ties = tie_parts(ties, group_by)?;
    let SortTarget::Aggregate(index) = first.target else {
        return None;
    };
    let aggregates = &merge.aggregate.aggregates;
    let distinct = aggregates
        .iter()
        .any(|agg| agg.kind == AggKind::CountDistinct);
    let agg = aggregates.get(index as usize)?;
    let rankable = if distinct {
        groups_whole && agg.kind == AggKind::CountDistinct
    } else {
        matches!(agg.kind, AggKind::Count | AggKind::CountStar)
    };
    rankable.then_some((index, ties))
}

/// The group-by positions that order a ranked count's tied groups: `ties`, the keys after the
/// count, each a group-by column, ascending, NULLs last, until every group key is ordered. A
/// reducer orders its ties by its own key parts, so `None` when another key comes first: an
/// aggregate, a descending key, or a column that is no group key. A LIMIT's tiebreak over a
/// `SELECT` list that names its keys before its other aggregates has this form. Keys after
/// every group key decide nothing, the group keys naming a group; and groups a shorter
/// tiebreak leaves tied print alike.
fn tie_parts(ties: &[SortKey], group_by: &[u32]) -> Option<Vec<u32>> {
    let mut parts: Vec<u32> = Vec::new();
    for key in ties {
        if parts.len() == group_by.len() {
            break;
        }
        let SortTarget::Column(column) = key.target else {
            return None;
        };
        let part = group_by.iter().position(|&group| group == column)? as u32;
        if key.order != KeyOrder::ASCENDING {
            return None;
        }
        if !parts.contains(&part) {
            parts.push(part);
        }
    }
    Some(parts)
}
