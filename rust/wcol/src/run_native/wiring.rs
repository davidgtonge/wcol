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
//! port, so every edge's are one size, [`EDGE_BYTES`]; a sink's port keeps its share.

use std::collections::HashMap;

use wcol_exec::transport::port_budget::{port_bytes, Slots, EDGE_BYTES, OUTPUT_SLOTS};
use wcol_plan::plan::execution_graph::{EdgeStream, EdgeTransport, ExecutionEdge, ExecutionTask};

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
        let output = match edge.stream {
            EdgeStream::Whole => 0,
            EdgeStream::Partition(partition) => u32::from(partition),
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
    let slots = ports.iter().map(slots).collect();
    Ok(Wiring {
        tasks: ports,
        wires,
        slots,
    })
}

/// The slot sizes of a task's ports.
pub(super) fn slots(task: &TaskPorts) -> Slots {
    Slots {
        input: EDGE_BYTES,
        output: match task.sink {
            true => port_bytes(OUTPUT_SLOTS, 1),
            false => EDGE_BYTES,
        },
    }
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
            .map(|edge| edge.stream == EdgeStream::Whole)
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
