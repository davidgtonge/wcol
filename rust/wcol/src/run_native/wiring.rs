//! A graph's tasks and edges as stream pool ports, numbered as Workers numbers them: an edge
//! leaves its producer on the port of its partition (0 for the whole stream), and enters its
//! consumer on the port of its place among the consumer's edges, in plan order. A task with
//! no outgoing edge is a sink: the run's output is what it writes on port 0.
//!
//! Each edge declares how it moves (`docs/native-host.md` decision 5): between threads, or in
//! process on one slot or beside the coordinator. An edge planned to cross Durable Objects is
//! refused, since the job was planned for Workers.
//!
//! Each edge's two buffers move between its producer's output port and its consumer's input
//! port, so they are one size, [`edge_bytes`], at least the producer's [`least_frame`]. A
//! task's ports of a kind share one size, so all its edges of a kind must agree; a sink's port
//! keeps its share.

use std::collections::HashMap;

use wcol_exec::tasks::{join, reduce, scan};
use wcol_exec::transport::port_budget::{edge_bytes, Slots};
use wcol_plan::plan::execution_graph::{
    EdgeTransport, ExecutionEdge, ExecutionTask, TaskProgram, WHOLE_STREAM,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TaskPorts {
    pub inputs: u32,
    pub outputs: u32,
    pub sink: bool,
    /// The longest path to it from a task with no inputs: scans are tier 0.
    pub tier: u32,
}

/// An edge between task indexes, not ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Wire {
    pub from: usize,
    pub output: u32,
    pub to: usize,
    pub input: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Wiring {
    /// By task index, in plan order.
    pub tasks: Vec<TaskPorts>,
    pub wires: Vec<Wire>,
    /// Each task's slot sizes, by task index.
    pub slots: Vec<Slots>,
}

pub(super) fn wire(tasks: &[ExecutionTask], edges: &[ExecutionEdge]) -> Result<Wiring, String> {
    let index: HashMap<u32, usize> = tasks
        .iter()
        .enumerate()
        .map(|(at, task)| (task.id, at))
        .collect();
    if index.len() != tasks.len() {
        return Err("execution graph repeats a task id".into());
    }
    let at = |id: u32| {
        index
            .get(&id)
            .copied()
            .ok_or_else(|| format!("edge names task {id}, which the graph does not have"))
    };
    let mut inputs = vec![0u32; tasks.len()];
    let mut wires = Vec::with_capacity(edges.len());
    for edge in edges {
        let (from, to) = (at(edge.from)?, at(edge.to)?);
        if from == to {
            return Err(format!("task {} feeds itself", edge.from));
        }
        match edge.transport {
            EdgeTransport::Thread | EdgeTransport::InProcess | EdgeTransport::Colocated => {}
            EdgeTransport::DoRpcWcs | EdgeTransport::DoFetchWcs => {
                return Err(format!(
                    "edge {} to {} is planned for Workers ({:?}): plan the job for the native host",
                    edge.from, edge.to, edge.transport
                ))
            }
        }
        let output = if edge.partition == WHOLE_STREAM {
            0
        } else {
            edge.partition
        };
        wires.push(Wire {
            from,
            output,
            to,
            input: inputs[to],
        });
        inputs[to] += 1;
    }
    let outputs = output_ports(tasks, edges, &wires)?;
    let tiers = tiers(tasks.len(), &wires)?;
    let ports: Vec<TaskPorts> = (0..tasks.len())
        .map(|at| TaskPorts {
            inputs: inputs[at],
            outputs: outputs[at].max(1),
            sink: outputs[at] == 0,
            tier: tiers[at],
        })
        .collect();
    let least_frames = tasks
        .iter()
        .map(least_frame)
        .collect::<Result<Vec<_>, _>>()?;
    let slots = slots(&ports, &wires, &least_frames)
        .map_err(|(at, why)| format!("task {}: {why}", tasks[at].id))?;
    Ok(Wiring {
        tasks: ports,
        wires,
        slots,
    })
}

/// The longest frame `task` cannot cut: a reducer's frame of one widest group, as its
/// config computes it, and a combining scan's, as its combiners do. Rows and finalisers'
/// frames are cut to any slot.
pub(super) fn least_frame(task: &ExecutionTask) -> Result<usize, String> {
    match &task.program {
        // A frame of one group does not depend on how long the others may be.
        TaskProgram::Reducer(program) => {
            reduce::config(program, 1, reduce::frame_bytes(usize::MAX))
                .map(|config| config.least_frame_bytes())
                .map_err(|why| format!("task {}: the reducer cannot run: {why:?}", task.id))
        }
        TaskProgram::Scan(program) => scan::task::least_frame_bytes(program)
            .map_err(|why| format!("task {}: the scan cannot run: {why}", task.id)),
        TaskProgram::Join(program) => join::least_frame_bytes(program)
            .map_err(|why| format!("task {}: the join cannot run: {why}", task.id)),
        TaskProgram::Finaliser(_) => Ok(0),
    }
}

/// Each task's slot sizes: its edges' [`edge_bytes`], which must agree across its ports of a
/// kind, or its own share where it has no edge of that kind. An error names the task's index.
fn slots(
    tasks: &[TaskPorts],
    wires: &[Wire],
    least_frames: &[usize],
) -> Result<Vec<Slots>, (usize, String)> {
    let (mut inputs, mut outputs) = (vec![None; tasks.len()], vec![None; tasks.len()]);
    for wire in wires {
        let bytes = edge_bytes(
            tasks[wire.from].outputs as usize,
            tasks[wire.to].inputs as usize,
            least_frames[wire.from],
        );
        let ends = [
            (wire.from, &mut outputs[wire.from]),
            (wire.to, &mut inputs[wire.to]),
        ];
        for (at, size) in ends {
            match size.replace(bytes) {
                Some(other) if other != bytes => {
                    return Err((
                        at,
                        format!(
                            "its edges are {other} and {bytes} bytes, but its ports share one size"
                        ),
                    ))
                }
                _ => {}
            }
        }
    }
    Ok(tasks
        .iter()
        .zip(inputs.into_iter().zip(outputs))
        .map(|(task, (input, output))| {
            let share = Slots::for_ports(task.inputs as usize, task.outputs as usize);
            Slots {
                input: input.unwrap_or(share.input),
                output: output.unwrap_or(share.output),
            }
        })
        .collect())
}

/// Each task's output ports, 0 for a sink. Every port has exactly one edge, and a task sends
/// either its whole stream or hash partitions, never both.
fn output_ports(
    tasks: &[ExecutionTask],
    edges: &[ExecutionEdge],
    wires: &[Wire],
) -> Result<Vec<u32>, String> {
    let mut ports: Vec<Vec<u32>> = vec![Vec::new(); tasks.len()];
    for wire in wires {
        ports[wire.from].push(wire.output);
    }
    for (at, task) in tasks.iter().enumerate() {
        let kinds: Vec<bool> = edges
            .iter()
            .filter(|edge| edge.from == task.id)
            .map(|edge| edge.partition == WHOLE_STREAM)
            .collect();
        if kinds.iter().any(|whole| *whole) && kinds.iter().any(|whole| !*whole) {
            return Err(format!(
                "task {} sends both its whole stream and partitions",
                task.id
            ));
        }
        let list = &mut ports[at];
        list.sort_unstable();
        if list.iter().enumerate().any(|(i, port)| *port != i as u32) {
            return Err(format!(
                "task {}'s edges leave on ports {list:?}: each port needs exactly one edge",
                task.id
            ));
        }
    }
    Ok(ports.iter().map(|list| list.len() as u32).collect())
}

/// Each task's tier; an error for a cycle.
fn tiers(tasks: usize, wires: &[Wire]) -> Result<Vec<u32>, String> {
    let mut waiting = vec![0usize; tasks];
    for wire in wires {
        waiting[wire.to] += 1;
    }
    let mut tier = vec![0u32; tasks];
    let mut ready: Vec<usize> = (0..tasks).filter(|at| waiting[*at] == 0).collect();
    let mut placed = 0;
    while let Some(at) = ready.pop() {
        placed += 1;
        for wire in wires.iter().filter(|wire| wire.from == at) {
            tier[wire.to] = tier[wire.to].max(tier[at] + 1);
            waiting[wire.to] -= 1;
            if waiting[wire.to] == 0 {
                ready.push(wire.to);
            }
        }
    }
    if placed != tasks {
        return Err("execution graph has a cycle".into());
    }
    Ok(tier)
}

#[cfg(test)]
mod tests;
