//! A join's graph: each side's scans feeding the join tasks that stand in a graph's scans' places.

use super::*;

/// Places `joined`, a graph over a join's tasks, still its scans, for Workers, whose coordinator
/// takes edges from nodes only as whole streams. One join of a scan of each side runs with them
/// all on the coordinator's slot, as a lone scan does, unless reducers follow it: true. Any
/// other's tasks run on nodes, and the task that takes their whole streams on the coordinator's
/// slot, as a hash graph's finaliser does.
fn join_slots(joined: &mut [ExecutionTask], edges: &[ExecutionEdge], side_scans: u32) -> bool {
    let join = |task: &ExecutionTask| matches!(task.program, TaskProgram::Scan(_));
    let joins: Vec<u32> = (joined.iter().filter(|task| join(task)))
        .map(|task| task.id)
        .collect();
    let whole = edges.iter().all(|edge| edge.stream == EdgeStream::Whole);
    if joins.len() == 1 && side_scans == 2 && whole {
        (joined.iter_mut()).for_each(|task| task.slot = SlotId::Coordinator);
        return true;
    }
    for task in joined {
        let gathers = |edge: &ExecutionEdge| {
            edge.to == task.id && edge.stream == EdgeStream::Whole && joins.contains(&edge.from)
        };
        if edges.iter().any(gathers) {
            task.slot = SlotId::Coordinator;
        } else if task.slot == SlotId::Coordinator && joins == [task.id] {
            task.slot = SlotId::Node(0);
        }
    }
    false
}

/// `exec`, the graph that runs what a join's tasks feed, built over them as producers in
/// scans' places, its producers made join tasks by `join`, after each side's `scans`, the
/// build side's first: each sends its rows to every join task, one port a task, by its key's
/// hash. A join task's input ports are the build side's scans', then the probe side's. Workers
/// place its tasks their own way ([`join_slots`]).
pub(crate) fn build_join_graph(
    exec: ExecutionPlan,
    scans: [Vec<NodeProgram>; 2],
    join: impl Fn(ScanProgram) -> JoinProgram,
    config: &PhysicalPlannerConfig,
) -> WcolResult<ExecutionPlan> {
    let ExecutionPlan::Graph {
        tasks: mut joined,
        edges: after,
        root_task_id,
        root_output,
        ..
    } = exec
    else {
        return Err("a join's tasks run in a graph".into());
    };
    let scan_count = (scans.iter().map(Vec::len).sum::<usize>()) as u32;
    let on_workers = config.cross_slot != CrossSlot::Thread;
    let colocated = on_workers && join_slots(&mut joined, &after, scan_count);
    // The graph's tasks follow the scans.
    (joined.iter_mut()).for_each(|task| task.id += scan_count);
    let joins = (joined.iter()).filter(|task| matches!(task.program, TaskProgram::Scan(_)));
    check_stream_pool_layout(0, joins.clone().count() as u32, "join side scan")?;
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
    let mut edges = partition_edges(&tasks, joins, config);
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
    for task in joined {
        let program = match task.program {
            TaskProgram::Scan(program) => {
                let program = join(program);
                // Refused here, not once its task opens.
                program.keys()?;
                TaskProgram::Join(program)
            }
            program => program,
        };
        tasks.push(ExecutionTask { program, ..task });
    }
    Ok(execution_graph(
        tasks,
        edges,
        scan_count + root_task_id,
        root_output,
    ))
}
