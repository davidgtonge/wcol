//! A graph's tasks and edges as stream pool ports, numbered as Workers numbers them: an edge
//! leaves its producer on the port of its partition (0 for the whole stream), and enters its
//! consumer on the port of its place among the consumer's edges, in plan order. A task with
//! no outgoing edge is a sink: the run's output is what it writes on port 0.

use std::collections::HashMap;

use wcol_plan::plan::execution_graph::{ExecutionEdge, ExecutionTask, WHOLE_STREAM};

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
    Ok(Wiring {
        tasks: (0..tasks.len())
            .map(|at| TaskPorts {
                inputs: inputs[at],
                outputs: outputs[at].max(1),
                sink: outputs[at] == 0,
                tier: tiers[at],
            })
            .collect(),
        wires,
    })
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
