//! Where a graph's tasks run: which process runs each task, and each process's share of the
//! budget, engine and transport. Pure: the coordinator decides, and each process runs the
//! part it is given.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use wcol_plan::plan::execution_graph::{ExecutionPlan, ExecutionTask, SlotId};

use super::ProcsError;
use crate::run_native::{reserved, tiers, NativeError};

/// A graph's tasks on its processes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    /// Each task's process, in plan order.
    pub process: Vec<u32>,
    /// Each process's engine budget, its pool's: what it reserves, its tasks' floors and the
    /// host's structures for them, and its share of what the reservations and the transport
    /// leave.
    pub budgets: Vec<u64>,
    /// Each process's transport memory, outside its pool: its send buffer on each of its
    /// links, the most the kernel holds of what it has sent and its peers have not read. The
    /// budgets and the transport sum to the run's budget.
    pub transport: Vec<u64>,
}

/// Place `exec`'s tasks on `processes` processes, each linked to every other with `link` bytes
/// of send buffer, and split `budget` between them: refused before any process starts when
/// what the processes reserve and their transport, summed, exceed it.
pub fn placement(
    exec: &ExecutionPlan,
    processes: u32,
    budget: u64,
    link: u64,
) -> Result<Placement, ProcsError> {
    let refused = |error: &str| ProcsError::Native(NativeError::Graph(error.into()));
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Err(refused("a metadata answer runs no task"));
    };
    if processes == 0 {
        return Err(refused("no process to run the graph"));
    }
    let loads: Vec<Load> = tasks
        .iter()
        .zip(tiers(exec).map_err(ProcsError::Native)?)
        .map(|(task, tier)| Load {
            slot: task.slot,
            tier,
            weight: weight(task),
        })
        .collect();
    let process = place(&loads, processes);
    let reserved = reserved(exec, &process, processes).map_err(ProcsError::Native)?;
    let transport = vec![link * u64::from(processes - 1); processes as usize];
    let budgets = split_budget(&reserved, &transport, budget)?;
    Ok(Placement {
        process,
        budgets,
        transport,
    })
}

/// What placing a task needs of it.
#[derive(Clone, Copy, Debug)]
struct Load {
    slot: SlotId,
    /// Its longest path from a scan: scans are tier 0.
    tier: u32,
    weight: u64,
}

/// A scan weighs the units planned for it; any other task, one.
fn weight(task: &ExecutionTask) -> u64 {
    task.work
        .as_ref()
        .map_or(1, |work| work.own_units.len() as u64)
}

/// Each task's process, in plan order. A slot's tasks stay together. Slots are dealt a tier at
/// a time, scans first, the heaviest of a tier first, each to the process holding the least of
/// that tier's weight (the lowest on a tie): each process gets its share of every tier, as
/// every tier runs at once.
fn place(tasks: &[Load], processes: u32) -> Vec<u32> {
    // Each slot's tier (its earliest task's) and weight.
    let mut slots: BTreeMap<SlotId, (u32, u64)> = BTreeMap::new();
    for task in tasks {
        let (tier, weight) = slots.entry(task.slot).or_insert((task.tier, 0));
        *tier = (*tier).min(task.tier);
        *weight += task.weight;
    }
    let mut order: Vec<(SlotId, u32, u64)> = slots
        .into_iter()
        .map(|(slot, (tier, weight))| (slot, tier, weight))
        .collect();
    order.sort_by_key(|&(slot, tier, weight)| (tier, Reverse(weight), slot));
    let mut process_of = BTreeMap::new();
    let mut held = vec![0u64; processes as usize];
    let mut dealing = None;
    for (slot, tier, weight) in order {
        if dealing != Some(tier) {
            held.fill(0);
            dealing = Some(tier);
        }
        let least = (0..held.len())
            .min_by_key(|&process| held[process])
            .expect("at least one process");
        held[least] += weight;
        process_of.insert(slot, least as u32);
    }
    tasks.iter().map(|task| process_of[&task.slot]).collect()
}

/// Each process's engine budget: what it `reserved`, and an equal share of what all
/// reservations and the processes' `transport` leave of `budget`, so that the budgets and the
/// transport sum to it. More than the budget is refused.
fn split_budget(reserved: &[u64], transport: &[u64], budget: u64) -> Result<Vec<u64>, ProcsError> {
    let sum = |bytes: &[u64]| bytes.iter().fold(0u64, |sum, b| sum.saturating_add(*b));
    let (engine, transport) = (sum(reserved), sum(transport));
    let spare =
        budget
            .checked_sub(engine.saturating_add(transport))
            .ok_or(ProcsError::OverBudget {
                engine,
                transport,
                budget,
            })?;
    let count = reserved.len() as u64;
    Ok(reserved
        .iter()
        .zip(0..)
        .map(|(&bytes, at)| bytes + spare / count + u64::from(at < spare % count))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(slot: u32, tier: u32, weight: u64) -> Load {
        Load {
            slot: SlotId(slot),
            tier,
            weight,
        }
    }

    #[test]
    fn each_tier_is_dealt_heaviest_first_to_the_process_holding_least_of_it() {
        // Four scans of 5, 3, 3 and 1 units, four reducers, and a root.
        let mut tasks = vec![load(0, 0, 3), load(1, 0, 5), load(2, 0, 1), load(3, 0, 3)];
        tasks.extend((4..8).map(|slot| load(slot, 1, 1)));
        tasks.push(load(8, 2, 1));
        // Scans: 5 to 0, 3 to 1, 3 to 1, 1 to 0, six units each. Reducers alternate; the root
        // goes to the first.
        assert_eq!(place(&tasks, 2), [1, 0, 0, 1, 0, 1, 0, 1, 0]);
        assert_eq!(place(&tasks, 1), [0; 9]);
    }

    #[test]
    fn a_slots_tasks_stay_together() {
        let tasks = [load(0, 0, 2), load(1, 0, 2), load(1, 1, 1), load(2, 1, 1)];
        let placed = place(&tasks, 2);
        assert_eq!(placed[1], placed[2]);
        assert_eq!(placed, [1, 0, 0, 0]);
    }

    #[test]
    fn each_process_gets_what_it_reserves_and_an_equal_share_of_what_transport_leaves() {
        let (reserved, transport) = ([10, 50], [5, 5]);
        assert_eq!(split_budget(&reserved, &transport, 110).unwrap(), [30, 70]);
        assert_eq!(split_budget(&reserved, &transport, 111).unwrap(), [31, 70]);
        assert_eq!(split_budget(&reserved, &transport, 70).unwrap(), [10, 50]);
        let unlimited = split_budget(&reserved, &transport, u64::MAX).unwrap();
        assert_eq!(unlimited[0] + unlimited[1] + 10, u64::MAX);
    }

    #[test]
    fn reservations_and_transport_over_the_budget_are_refused_each_counted_apart() {
        let err = split_budget(&[40, 20], &[5, 5], 69).unwrap_err();
        let over = ProcsError::OverBudget {
            engine: 60,
            transport: 10,
            budget: 69,
        };
        assert_eq!(err, over);
    }
}
