//! Where a graph's tasks run: which process runs each task, and each process's share of the
//! budget. Pure: the coordinator decides, and each process runs the part it is given.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use wcol_plan::plan::execution_graph::{ExecutionPlan, ExecutionTask, SlotId};

use crate::run_native::{reserved, tiers, NativeError};

/// A graph's tasks on its processes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    /// Each task's process, in plan order.
    pub process: Vec<u32>,
    /// Each process's budget: what it reserves, its tasks' floors and the host's structures
    /// for them, and its share of what all processes' reservations leave.
    pub budgets: Vec<u64>,
}

/// Place `exec`'s tasks on `processes` processes and split `budget` between them: refused
/// before any process starts when what the processes reserve, summed, exceeds it.
pub fn placement(
    exec: &ExecutionPlan,
    processes: u32,
    budget: u64,
) -> Result<Placement, NativeError> {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    if processes == 0 {
        return Err(NativeError::Graph("no process to run the graph".into()));
    }
    let loads: Vec<Load> = tasks
        .iter()
        .zip(tiers(exec)?)
        .map(|(task, tier)| Load {
            slot: task.slot,
            tier,
            weight: weight(task),
        })
        .collect();
    let process = place(&loads, processes);
    let budgets = split_budget(&reserved(exec, &process, processes)?, budget)?;
    Ok(Placement { process, budgets })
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

/// Each process's budget: what it `reserved`, and an equal share of what all reservations
/// leave of `budget`, so the budgets sum to it. Reservations that exceed it are refused.
fn split_budget(reserved: &[u64], budget: u64) -> Result<Vec<u64>, NativeError> {
    let total = reserved
        .iter()
        .fold(0u64, |sum, bytes| sum.saturating_add(*bytes));
    let spare = budget.checked_sub(total).ok_or(NativeError::OverBudget {
        floors: total,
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
    fn each_process_gets_what_it_reserves_and_an_equal_share_of_the_rest() {
        let reserved = [10, 50];
        assert_eq!(split_budget(&reserved, 100).unwrap(), [30, 70]);
        assert_eq!(split_budget(&reserved, 101).unwrap(), [31, 70]);
        assert_eq!(split_budget(&reserved, 60).unwrap(), [10, 50]);
        let unlimited = split_budget(&reserved, u64::MAX).unwrap();
        assert_eq!(unlimited[0].checked_add(unlimited[1]), Some(u64::MAX));
    }

    #[test]
    fn reservations_over_the_budget_are_refused() {
        let err = split_budget(&[40, 20], 50).unwrap_err();
        assert!(matches!(
            err,
            NativeError::OverBudget {
                floors: 60,
                budget: 50
            }
        ));
    }
}
