//! Answers to scans' "next unit" claims, as the job's coordinator gives them on Workers
//! (`src/runtime/coordinator/unit-claims.ts`): each scan starts with its planned units, and a
//! claim takes the front of the fullest queue in the scan's group: its own on a tie, else the
//! first such queue in task order. So a scan that runs out takes another's units, and no unit
//! goes to two scans.
//!
//! Where neighbouring units share bytes (`ScanInput::units_share_bytes`), which a scan that reads
//! both reads once, a scan keeps to its own queue and only then takes the later half of the
//! fullest.

use std::collections::{BTreeMap, VecDeque};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::execution_graph::{ExecutionTask, TaskProgram, WorkGroup};

/// Remaining units by group.
#[cfg_attr(test, derive(Clone))]
pub(super) struct Claims(BTreeMap<WorkGroup, Group>);

/// The scans that share their units.
#[cfg_attr(test, derive(Clone))]
#[derive(Default)]
struct Group {
    /// Each one's remaining units, by task in task order.
    queues: Vec<(u32, VecDeque<u32>)>,
    /// Whether a scan takes units that lie next to each other, as they share bytes.
    in_runs: bool,
}

impl Group {
    /// The next unit for the scan of queue `own`.
    fn next(&mut self, own: usize) -> Option<u32> {
        if self.in_runs && !self.queues[own].1.is_empty() {
            return self.queues[own].1.pop_front();
        }
        let mut fullest = own;
        for (index, (_, queue)) in self.queues.iter().enumerate() {
            if queue.len() > self.queues[fullest].1.len() {
                fullest = index;
            }
        }
        if self.in_runs {
            let queue = &mut self.queues[fullest].1;
            self.queues[own].1 = queue.split_off(queue.len() / 2);
            fullest = own;
        }
        self.queues[fullest].1.pop_front()
    }
}

impl Claims {
    /// Every task's planned units. A task without work does not claim.
    pub(super) fn new<'a>(tasks: impl IntoIterator<Item = &'a ExecutionTask>) -> Self {
        let mut groups: BTreeMap<WorkGroup, Group> = BTreeMap::new();
        for task in tasks {
            if let Some(work) = &task.work {
                let group = groups.entry(work.group).or_default();
                let units = work.own_units.iter().copied().collect();
                group.queues.push((task.id, units));
                group.in_runs = matches!(
                    &task.program,
                    TaskProgram::Scan(scan) if scan.source.input.units_share_bytes()
                );
            }
        }
        Self(groups)
    }

    /// The next unit for `task`, `None` when its group has none left; an error for a task
    /// that has no work.
    pub(super) fn next(&mut self, task: u32) -> WcolResult<Option<u32>> {
        let (group, own) = self
            .0
            .values_mut()
            .find_map(|group| {
                let own = group.queues.iter().position(|(id, _)| *id == task)?;
                Some((group, own))
            })
            .ok_or_else(|| {
                // A plan gives every scan that claims its work: the graph is wrong, not the job.
                let why = format!("task {task} claims a unit but has no work");
                WcolError::new(ErrorClass::Bug, why)
            })?;
        Ok(group.next(own))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_exec::tasks::finalise::RowsInput;
    use wcol_plan::plan::execution_graph::{row_root_program, SlotId, TaskWork};

    fn scan(id: u32, source: u16, own_units: &[u32]) -> ExecutionTask {
        ExecutionTask {
            id,
            slot: SlotId::Node(id),
            program: TaskProgram::Finaliser(row_root_program(
                0,
                RowsInput::PLAIN,
                Default::default(),
            )),
            request_count: 0,
            fetched_bytes: 0,
            work: Some(TaskWork {
                group: WorkGroup::of(source),
                own_units: own_units.to_vec(),
            }),
        }
    }

    #[test]
    fn a_scan_takes_its_own_units_until_another_queue_is_fuller() {
        let tasks = [scan(1, 0, &[10, 11]), scan(2, 0, &[20, 21, 22])];
        let mut claims = Claims::new(&tasks);
        // Task 2's queue is the fullest, so task 1 takes its front.
        assert_eq!(claims.next(1), Ok(Some(20)));
        // A tie goes to the scan's own queue.
        assert_eq!(claims.next(1), Ok(Some(10)));
        assert_eq!(claims.next(2), Ok(Some(21)));
        assert_eq!(claims.next(2), Ok(Some(22)));
        // Out of its own, task 2 takes task 1's last.
        assert_eq!(claims.next(2), Ok(Some(11)));
        assert_eq!(claims.next(1), Ok(None));
        assert_eq!(claims.next(2), Ok(None));
    }

    #[test]
    fn groups_never_share_units_and_every_unit_goes_to_one_scan() {
        let tasks = [
            scan(1, 0, &[1, 2, 3, 4]),
            scan(2, 0, &[]),
            scan(3, 7, &[30]),
            ExecutionTask {
                work: None,
                ..scan(4, 0, &[])
            },
        ];
        let mut claims = Claims::new(&tasks);
        let mut given = Vec::new();
        for task in [2, 2, 3, 3, 1, 2, 1, 2] {
            if let Some(unit) = claims.next(task).unwrap() {
                given.push((task, unit));
            }
        }
        assert_eq!(given, [(2, 1), (2, 2), (3, 30), (1, 3), (2, 4)]);
        let err = claims.next(4).err().unwrap();
        let why = "task 4 claims a unit but has no work".to_string();
        assert_eq!((err.class(), err.to_string()), (ErrorClass::Bug, why));
    }

    #[test]
    fn of_two_fuller_queues_the_first_in_task_order_gives() {
        let tasks = [
            scan(5, 0, &[]),
            scan(4, 0, &[40, 41]),
            scan(3, 0, &[30, 31]),
        ];
        let mut claims = Claims::new(&tasks);
        assert_eq!(claims.next(5), Ok(Some(40)));
    }

    /// Scans of units in runs keep to their own, and one that runs out takes the later half of the
    /// fullest queue, until none is left: none is idle while another has units it has not begun.
    #[test]
    fn a_scan_of_units_in_runs_takes_its_own_and_then_half_of_the_fullest_queue() {
        let mut group = Group {
            queues: vec![
                (1, VecDeque::from([10])),
                (2, (20..25).collect()),
                (3, (30..33).collect()),
            ],
            in_runs: true,
        };
        assert_eq!(group.next(0), Some(10));
        // Of 20..25, task 1 has 22..25, and task 2 goes on with the two before them.
        assert_eq!([0, 1, 0].map(|own| group.next(own)), [22, 20, 23].map(Some));
        assert_eq!([2, 1].map(|own| group.next(own)), [30, 21].map(Some));
        // Only its last is left to task 3.
        assert_eq!([1, 2, 0].map(|own| group.next(own)), [32, 31, 24].map(Some));
        assert_eq!([0, 1, 2].map(|own| group.next(own)), [None; 3]);
    }
}
