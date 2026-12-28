//! A join's graph: each side's scans feeding the join tasks that stand in a graph's scans' places.

use super::*;

/// Places `joined`, a graph over `joins` join tasks, its first, for Workers, whose coordinator
/// takes edges from nodes only as whole streams. One join of a scan of each side runs with them
/// all on the coordinator's slot, as a lone scan does, unless reducers follow it: true. Any
/// other's tasks run on nodes, and the task that takes their whole streams on the coordinator's
/// slot, as a hash graph's finaliser does.
fn join_slots(
    joined: &mut [ExecutionTask],
    edges: &[ExecutionEdge],
    joins: u32,
    side_scans: u32,
) -> bool {
    let whole = edges.iter().all(|edge| edge.stream == EdgeStream::Whole);
    if joins == 1 && side_scans == 2 && whole {
        (joined.iter_mut()).for_each(|task| task.slot = SlotId::Coordinator);
        return true;
    }
    for task in joined {
        let gathers = |edge: &ExecutionEdge| {
            edge.to == task.id && edge.stream == EdgeStream::Whole && edge.from < joins
        };
        if edges.iter().any(gathers) {
            task.slot = SlotId::Coordinator;
        } else if task.slot == SlotId::Coordinator && joins == 1 && task.id == 0 {
            task.slot = SlotId::Node(0);
        }
    }
    false
}

/// What `graph_over` builds over `stages`, what a join's tasks run over the rows they join,
/// in scans' places, each made a join task by `join`, after each side's `scans`, the
/// build side's first: each sends its rows to every join task, one port a task, by its key's
/// hash. A join task's input ports are the build side's scans', then the probe side's. Workers
/// place its tasks their own way ([`join_slots`]).
pub(crate) fn build_join_graph(
    stages: Vec<NodeProgram>,
    graph_over: impl FnOnce(Vec<NodeProgram>) -> WcolResult<ExecutionGraph>,
    scans: [Vec<NodeProgram>; 2],
    join: impl Fn(ScanProgram) -> JoinProgram,
    config: &PhysicalPlannerConfig,
) -> WcolResult<ExecutionGraph> {
    // Every graph numbers its producers first ([`scan_tasks`]).
    let joins = stages.len() as u32;
    let ExecutionGraph {
        tasks: mut joined,
        edges: after,
        root_task_id,
        root_output,
        ..
    } = graph_over(stages)?;
    let scan_count = (scans.iter().map(Vec::len).sum::<usize>()) as u32;
    let on_workers = config.cross_slot != CrossSlot::Thread;
    let colocated = on_workers && join_slots(&mut joined, &after, joins, scan_count);
    // The graph's tasks follow the scans.
    (joined.iter_mut()).for_each(|task| task.id += scan_count);
    check_stream_pool_layout(0, joins, "join side scan")?;
    check_stream_pool_layout(scan_count, 1, "join task")?;
    // Each scan on a slot of its own, after the graph's, or beside the lone join they feed.
    let used = (joined.iter())
        .filter_map(|task| match task.slot {
            SlotId::Node(node) => Some(node + 1),
            SlotId::Coordinator => None,
        })
        .max()
        .unwrap_or(0);
    let scan_slots = match colocated {
        true => ScanSlots::Coordinator,
        false => ScanSlots::Nodes,
    };
    let mut tasks = scan_tasks(scans.into_iter().flatten().collect(), scan_slots);
    for (task, slot) in tasks.iter_mut().zip(used..).filter(|_| !colocated) {
        task.slot = SlotId::Node(slot);
    }
    let mut edges = partition_edges(&tasks, joined.iter().take(joins as usize), config);
    let slots: Vec<SlotId> = joined.iter().map(|task| task.slot).collect();
    edges.extend(after.into_iter().map(|edge| {
        let (from, to) = (slots[edge.from as usize], slots[edge.to as usize]);
        ExecutionEdge {
            from: scan_count + edge.from,
            to: scan_count + edge.to,
            transport: match on_workers {
                true => edge_transport(from, to, config),
                false => edge.transport,
            },
            ..edge
        }
    }));
    let fed = joined.split_off(joins as usize);
    for task in joined {
        let TaskProgram::Scan(stage) = task.program else {
            return Err("a graph over a join's tasks does not number them first".into());
        };
        let program = join(stage);
        // Refused here, not once its task opens.
        program.keys()?;
        let program = TaskProgram::Join(program);
        tasks.push(ExecutionTask { program, ..task });
    }
    tasks.extend(fed);
    Ok(ExecutionGraph::new(
        tasks,
        edges,
        scan_count + root_task_id,
        root_output,
    ))
}
