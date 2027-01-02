//! Immutable execution graph: tasks, slot placement, and edge transport derived from slots.
//!
//! The host runs this graph; it does not re-derive placement or HTTP vs RPC.

use crate::plan::job::Host;
use crate::plan::output_plan::{OutputLayout, OutputPlan};
use crate::plan::physical_plan::{CrossSlot, PhysicalPlannerConfig};
use crate::plan::query_dispatch::NodeProgram;
use crate::plan::refusal::refused;
use wcol_data::error::WcolResult;
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, FinaliseSink, TailProgram};
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_exec::tasks::finalise::{
    encode_finalise_program, FinaliseInput, FinaliseProgram, Groups, MergeInput, RowsInput,
    SortRoom,
};
use wcol_exec::tasks::join::{encode_join_program, JoinProgram};
use wcol_exec::tasks::reduce::program::{HashReducerProgram, SpillTarget};
use wcol_exec::tasks::scan::program::{encode_scan_program, RowSend, ScanOutput, ScanProgram};
use wcol_exec::transport::ports::{MAX_STREAM_INPUT_PORTS, MAX_STREAM_OUTPUT_PORTS};

/// One node isolate may attach at most this many ingress/egress streams (`createStreamPool`):
/// a graph that needs more is refused.
fn check_stream_pool_layout(inputs: u32, outputs: u32, role: &str) -> WcolResult<()> {
    if inputs as usize > MAX_STREAM_INPUT_PORTS {
        return Err(refused(format!(
            "{role} needs {inputs} input streams; host limit is {MAX_STREAM_INPUT_PORTS}"
        )));
    }
    if outputs as usize > MAX_STREAM_OUTPUT_PORTS {
        return Err(refused(format!(
            "{role} needs {outputs} output streams; host limit is {MAX_STREAM_OUTPUT_PORTS}"
        )));
    }
    Ok(())
}

/// One Wasm isolate / DO execution slot (not the same as a fused program).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SlotId {
    /// A node's, by its number.
    Node(u32),
    /// The coordinator's own, for the tasks it hosts (final merge, row coordinator).
    Coordinator,
}

impl SlotId {
    /// Its number on the wire: a node's own, and `u32::MAX` for the coordinator's.
    pub fn wire(self) -> u32 {
        match self {
            Self::Node(node) => node,
            Self::Coordinator => u32::MAX,
        }
    }
}

/// Worker scan slots use `NodeId.0` today (one DO per planner node slot).
pub(crate) fn worker_slot(node: wcol_exec::program::types::NodeId) -> SlotId {
    SlotId::Node(node.0)
}

/// Where a graph's root (the finalizer) runs. A graph of at most one node stays colocated in
/// the coordinator; otherwise the root gets its own node slot after every scan slot, so merging
/// never happens in the coordinator and the scan nodes keep their memory for scanning.
fn root_slot(nodes: &[NodeProgram]) -> SlotId {
    if nodes.len() <= 1 {
        return SlotId::Coordinator;
    }
    SlotId::Node(node_after(nodes))
}

/// The first node after those `nodes` run on.
fn node_after(nodes: &[NodeProgram]) -> u32 {
    nodes.iter().map(|node| node.node.0).max().unwrap_or(0) + 1
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeTransport {
    /// Same `SlotId`: a bounded in-process pipe between the two tasks.
    InProcess,
    /// Different slots; Workers RPC native WCS stream (default).
    DoRpcWcs,
    /// One worker fragment shares the coordinator isolate. No node Durable Object.
    Colocated,
    /// Different slots of the native host: the edge's two buffers move between threads.
    Thread,
}

impl EdgeTransport {
    pub(crate) fn wire_byte(self) -> u8 {
        match self {
            Self::InProcess => 0,
            Self::DoRpcWcs => 1,
            Self::Colocated => 2,
            Self::Thread => 3,
        }
    }
}

/// What one task runs. Encoded only for the host: [`TaskProgram::encode`].
#[derive(Clone, Debug, PartialEq)]
pub enum TaskProgram {
    Scan(ScanProgram),
    /// The hash reducer of one partition.
    Reducer(HashReducerProgram),
    Finaliser(FinaliseProgram),
    /// One partition of a hash join ([`wcol_exec::tasks::join`]).
    Join(JoinProgram),
}

impl TaskProgram {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Scan(scan) => encode_scan_program(scan),
            Self::Reducer(reducer) => wcol_exec::tasks::reduce::encode_program(reducer),
            Self::Finaliser(finaliser) => encode_finalise_program(finaliser),
            Self::Join(join) => encode_join_program(join),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ExecutionTask {
    pub id: u32,
    pub slot: SlotId,
    pub program: TaskProgram,
    pub request_count: u32,
    pub fetched_bytes: u64,
    /// A scan that takes units of work at run time: its queue on the coordinator.
    pub work: Option<TaskWork>,
}

impl ExecutionTask {
    /// A task that reads its input edges alone: no source, and no work to take at run time.
    fn fed_by_edges(id: u32, slot: SlotId, program: TaskProgram) -> Self {
        Self {
            id,
            slot,
            program,
            request_count: 0,
            fetched_bytes: 0,
            work: None,
        }
    }
}

/// One scan's run-time work: the units planned for it, and the group whose scans may take each
/// other's units.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskWork {
    pub group: WorkGroup,
    pub own_units: Vec<u32>,
}

/// The scans that may take each other's units, of one `set` of scans planned together, which number
/// their units alike: `source` is the first object among the job's that they read. A table's
/// scans are set 0; each side of a join and each column group of a late read is a set of its
/// own, as two of them may read one object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkGroup {
    pub set: u16,
    pub source: u16,
}

impl WorkGroup {
    /// The scans of a table that read `source`.
    pub fn of(source: u16) -> Self {
        Self { set: 0, source }
    }

    /// The group's number on the wire and in a host's queues: its set above its source.
    pub fn packed(self) -> u32 {
        u32::from(self.set) << 16 | u32::from(self.source)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionEdge {
    pub from: u32,
    pub to: u32,
    pub transport: EdgeTransport,
    pub stream: EdgeStream,
}

/// What of its producer's output an edge carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeStream {
    /// All of it.
    Whole,
    /// One hash partition of it.
    Partition(u32),
}

impl EdgeStream {
    /// Its number on the wire: the partition's, and `u32::MAX` for the whole stream.
    pub fn wire(self) -> u32 {
        match self {
            Self::Whole => u32::MAX,
            Self::Partition(partition) => partition,
        }
    }
}

/// What a task that sends nothing on writes to the host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RootOutputKind {
    /// Typed row frames.
    Rows,
    /// A Parquet file. An export of rows as they come has no edges: every task writes its own.
    Parquet,
    /// The client JSON ([`write_json_at_root`]).
    Json,
}

impl RootOutputKind {
    fn of(program: &TaskProgram) -> Self {
        let rows = |output: &ScanOutput| match output {
            ScanOutput::Rows(rows) if matches!(rows.send, RowSend::Parquet { .. }) => Self::Parquet,
            _ => Self::Rows,
        };
        match program {
            TaskProgram::Scan(scan) => rows(&scan.output),
            TaskProgram::Join(join) => rows(&join.output),
            TaskProgram::Finaliser(finaliser) => match finaliser.tail.sink {
                FinaliseSink::Rows => Self::Rows,
                FinaliseSink::Parquet { .. } => Self::Parquet,
                FinaliseSink::Json { .. } => Self::Json,
            },
            TaskProgram::Reducer(_) => Self::Rows,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ExecutionPlan {
    /// The footer answers the query, with no tasks: its one row, as row frames.
    Footer(Vec<u8>),
    Graph(ExecutionGraph),
}

/// The tasks that answer the query, and what each sends to the next.
#[derive(Clone, Debug, PartialEq)]
pub struct ExecutionGraph {
    pub tasks: Vec<ExecutionTask>,
    pub edges: Vec<ExecutionEdge>,
    pub root_task_id: u32,
    /// Where an export's files go ([`attach_output_plan`]).
    pub output: Option<OutputPlan>,
    /// Of a join that drops its probe side's rows of no match, where testing for them pays. A host
    /// may leave it out: the join drops them too.
    pub sent_keys: Option<SentKeys>,
}

impl ExecutionGraph {
    /// A graph that no output plan is attached to.
    fn new(tasks: Vec<ExecutionTask>, edges: Vec<ExecutionEdge>, root_task_id: u32) -> Self {
        Self {
            tasks,
            edges,
            root_task_id,
            output: None,
            sent_keys: None,
        }
    }

    /// What its root writes to the host.
    pub fn root_output(&self) -> WcolResult<RootOutputKind> {
        let root = self.tasks.iter().find(|task| task.id == self.root_task_id);
        let root = root.ok_or("the graph has no root task")?;
        Ok(RootOutputKind::of(&root.program))
    }

    /// The tasks no edge leaves, in plan order: each writes to the host.
    pub fn sinks(&self) -> impl Iterator<Item = &ExecutionTask> {
        let leaves = |id: u32| self.edges.iter().any(|edge| edge.from == id);
        self.tasks.iter().filter(move |task| !leaves(task.id))
    }

    /// The writers whose files, in this order, are joined into the one object the output plan asks
    /// for: none where it asks for no such thing, or one writes it.
    pub fn joined_shards(&self) -> Vec<u32> {
        let one_file = |output: &OutputPlan| output.layout == OutputLayout::SingleFile;
        if !self.output.as_ref().is_some_and(one_file) {
            return Vec::new();
        }
        let shards = parquet_export_shard_task_ids(self);
        if shards.len() > 1 {
            shards
        } else {
            Vec::new()
        }
    }
}

/// Attach the output plan to a planned graph.
pub(crate) fn attach_output_plan(
    exec: ExecutionPlan,
    output: OutputPlan,
) -> WcolResult<ExecutionPlan> {
    let ExecutionPlan::Graph(graph) = exec else {
        return Err("a footer answer has no output plan".into());
    };
    Ok(ExecutionPlan::Graph(ExecutionGraph {
        output: Some(output),
        ..graph
    }))
}

/// A JSON job's root writes the client JSON where it can, so its rows are never encoded as frames
/// for the host to decode again: anywhere on the native host, on Workers on the coordinator's
/// slot. A root on a node there keeps sending row frames, which the host prints ([`result_json`]):
/// node builds do not link the JSON writer. `row_cap` (0: none) bounds the rows printed, after the
/// steps that fetch at most one more.
pub(crate) fn write_json_at_root(
    exec: &mut ExecutionPlan,
    columns: &[ResultColumn],
    row_cap: u32,
    host: Host,
) -> WcolResult<()> {
    let ExecutionPlan::Graph(graph) = exec else {
        return Ok(());
    };
    let root = (graph.tasks.iter_mut())
        .find(|task| task.id == graph.root_task_id)
        .ok_or("json graph has no root task")?;
    if host == Host::Wasm && root.slot != SlotId::Coordinator {
        return Ok(());
    }
    let writes = RootOutputKind::of(&root.program);
    let TaskProgram::Finaliser(finaliser) = &mut root.program else {
        return Err("json root is not a finaliser".into());
    };
    if writes != RootOutputKind::Rows {
        return Err(format!("a json root that writes {writes:?}").into());
    }
    finaliser.tail.sink = FinaliseSink::Json {
        columns: columns.to_vec(),
        row_cap,
    };
    Ok(())
}

/// Drop a root that would only pass its producers' rows on: each of them is then a sink, whose
/// rows a host that reads several streams at once reads beside the others'.
#[cfg(feature = "native")]
pub(crate) fn write_rows_at_producers(exec: &mut ExecutionPlan) {
    let ExecutionPlan::Graph(graph) = exec else {
        return;
    };
    let root = graph.root_task_id;
    let idle = graph.tasks.iter().any(|task| match &task.program {
        TaskProgram::Finaliser(program) if task.id == root => {
            matches!(program.input, FinaliseInput::Rows(RowsInput::Sent { .. }))
                && program.tail == TailProgram::default()
        }
        _ => false,
    });
    let producer = graph.edges.iter().find(|edge| edge.to == root);
    let Some(first) = producer.filter(|_| idle).map(|edge| edge.from) else {
        return;
    };
    graph.tasks.retain(|task| task.id != root);
    graph.edges.retain(|edge| edge.to != root);
    graph.root_task_id = first;
}

/// The client JSON of a JSON job, from its root's bytes: as the root wrote it, or printed from
/// its row frames (a root on a Workers node, or the footer's row for a footer answer).
pub fn result_json(
    exec: &ExecutionPlan,
    columns: &[ResultColumn],
    root: Vec<u8>,
    row_cap: u32,
) -> WcolResult<String> {
    let sent = match exec {
        ExecutionPlan::Graph(graph) => graph.root_output()?,
        ExecutionPlan::Footer(_) => RootOutputKind::Rows,
    };
    match sent {
        RootOutputKind::Json => Ok(String::from_utf8(root).map_err(|err| err.to_string())?),
        RootOutputKind::Rows => rows_json(columns, &root, row_cap),
        RootOutputKind::Parquet => Err("a parquet root has no client json".into()),
    }
}

pub(crate) fn edge_transport(
    from: SlotId,
    to: SlotId,
    config: &PhysicalPlannerConfig,
) -> EdgeTransport {
    if from == to {
        return EdgeTransport::InProcess;
    }
    match config.cross_slot {
        CrossSlot::DoRpcWcs => EdgeTransport::DoRpcWcs,
        CrossSlot::Thread => EdgeTransport::Thread,
    }
}

/// Tasks that each write one Parquet attempt object, ascending: every task that writes Parquet
/// and sends nothing on, as `run_native` finds its sinks. A gather's root is one; a range sort
/// has one per range, a hash export one per reducer, and an export of rows as they come one per
/// scan or join task.
pub fn parquet_export_shard_task_ids(graph: &ExecutionGraph) -> Vec<u32> {
    let mut ids: Vec<u32> = (graph.sinks())
        .filter(|task| RootOutputKind::of(&task.program) == RootOutputKind::Parquet)
        .map(|task| task.id)
        .collect();
    ids.sort_unstable();
    ids
}

mod builders;
mod hash_graph;
mod hash_layout;
mod sent_keys;
#[cfg(test)]
mod tests;
mod wire;

pub use builders::row_root_program;
pub(crate) use builders::*;
pub(crate) use hash_graph::*;
pub use sent_keys::SentKeys;
pub use wire::*;
