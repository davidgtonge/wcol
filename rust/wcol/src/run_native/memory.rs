//! The host's memory (`docs/native-host.md` section 6): each task's floor and the host's own
//! structures, reserved before any task opens, and a pool, the rest of the budget, that grants
//! growths and takes back what a task frees. Pure: an executor holds one in its scheduling state and calls it as tasks ask to
//! grow, finish growing and end.
//!
//! - **Floors plus grants never exceed the budget:** a growth is granted only from the pool.
//! - **A growth's temporary bytes go back once the step that grew returns;** its extra bytes
//!   stay with the task until it ends.
//! - **A task's memory is credited only once it is freed:** its floor and grants when it ends,
//!   but for its output slots, which its consumers may still hold and free only later. Those
//!   stay counted until the run ends.
//! - **What a task held is kept past its end:** its floor, its grants and the most temporary
//!   bytes it held at once, the bytes its heap may reach (checked on a counted run).
//! - **Each reducer table has an even share of the pool** ([`share`]), sized when the graph
//!   opens: a table grows within it, and grants stay first come, first served beneath it. A
//!   growth's move is not in the share: the pool keeps room for one move a worker.

use wcol_exec::transport::spill::GrowPlan;

use super::NativeError;

/// A task's floor, and the part of it in its output slots.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Floor {
    pub bytes: u64,
    pub outputs: u64,
}

/// What the host's memory did over a run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Memory {
    pub budget: u64,
    /// Every task's floor, summed: what the host reserved for its tasks before it opened any.
    pub floors: u64,
    /// The host's own structures, reserved with the floors and held until the run ends.
    pub host: u64,
    /// Growths granted, and refused, which the reducer spilled for instead.
    pub grants: u64,
    pub refusals: u64,
    /// Bytes granted that stayed with their tasks, summed over the run.
    pub granted_bytes: u64,
    /// The most reserved at once: floors not yet credited, grants held, and temporary bytes.
    pub peak: u64,
}

/// Each reducer table's share of the pool (`docs/native-host.md` section 6): what `budget`
/// leaves past every task's floor, `floors` summed, the host's own structures, `host`, and
/// room for `moves`, in even parts among the graph's `tables`. A table grows at most its share
/// past its floor (`reduce::share_target`). A growth's move holds its old buffer only within
/// the step that grows, on the worker that runs it, so the moves held at once are at most one a
/// worker, and `moves` is that many of the largest. Merge blocks past the floor's come from
/// what the pool has free. `None` when the floors and host exceed the budget; moves past what
/// they leave leave no share.
pub(super) fn share(budget: u64, floors: u64, host: u64, moves: u64, tables: u64) -> Option<u64> {
    let pool = budget.checked_sub(floors.checked_add(host)?)?;
    Some(pool.saturating_sub(moves) / tables.max(1))
}

/// The pool, and what each task holds of the budget.
pub(super) struct Pool {
    free: u64,
    tasks: Vec<Held>,
    memory: Memory,
}

#[derive(Clone, Copy, Debug, Default)]
struct Held {
    floor: Floor,
    extra: u64,
    temporary: u64,
    /// The most temporary bytes held at once.
    most_temporary: u64,
}

impl Pool {
    /// Reserve the host's own structures, `host` bytes, and every task's floor from `budget`: a
    /// graph whose floors and host exceed it opens nothing.
    pub fn new(budget: u64, host: u64, floors: Vec<Floor>) -> Result<Self, NativeError> {
        let floor_bytes = floors
            .iter()
            .fold(0u64, |sum, floor| sum.saturating_add(floor.bytes));
        let total = floor_bytes.saturating_add(host);
        let free = budget.checked_sub(total).ok_or(NativeError::OverBudget {
            floors: total,
            budget,
        })?;
        let tasks = floors
            .into_iter()
            .map(|floor| Held {
                floor,
                ..Held::default()
            })
            .collect();
        let memory = Memory {
            budget,
            floors: floor_bytes,
            host,
            peak: total,
            ..Memory::default()
        };
        Ok(Self {
            free,
            tasks,
            memory,
        })
    }

    /// Grant task `at` its growth if the pool holds all of it, both what stays and what goes
    /// back once it has grown (section 6's first policy).
    pub fn grant(&mut self, at: usize, plan: GrowPlan) -> bool {
        let request = plan.bytes();
        if request > self.free {
            self.memory.refusals += 1;
            return false;
        }
        self.free -= request;
        let held = &mut self.tasks[at];
        held.extra += plan.extra_bytes;
        held.temporary += plan.temporary_bytes;
        held.most_temporary = held.most_temporary.max(held.temporary);
        self.memory.grants += 1;
        self.memory.granted_bytes += plan.extra_bytes;
        self.memory.peak = self.memory.peak.max(self.reserved());
        true
    }

    /// Task `at` has grown: its temporary bytes are free again.
    pub fn grown(&mut self, at: usize) {
        self.free += std::mem::take(&mut self.tasks[at].temporary);
    }

    /// Task `at` ended, its memory freed but for its output slots: the most it held of the
    /// budget, its floor, its grants and the most temporary bytes at once.
    pub fn ended(&mut self, at: usize) -> u64 {
        let held = std::mem::take(&mut self.tasks[at]);
        let freed = held.floor.bytes - held.floor.outputs;
        self.free += freed + held.extra + held.temporary;
        held.floor.bytes + held.extra + held.most_temporary
    }

    pub fn memory(&self) -> Memory {
        self.memory
    }

    fn reserved(&self) -> u64 {
        self.memory.budget - self.free
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn floor(bytes: u64, outputs: u64) -> Floor {
        Floor { bytes, outputs }
    }

    fn plan(extra_bytes: u64, temporary_bytes: u64) -> GrowPlan {
        GrowPlan {
            extra_bytes,
            temporary_bytes,
        }
    }

    #[test]
    fn floors_over_the_budget_open_nothing() {
        let floors = || vec![floor(60, 0), floor(40, 0)];
        assert!(Pool::new(100, 0, floors()).is_ok());
        assert!(matches!(
            Pool::new(99, 0, floors()),
            Err(NativeError::OverBudget {
                floors: 100,
                budget: 99
            })
        ));
        // The host's own structures are reserved with them.
        assert!(matches!(
            Pool::new(100, 1, floors()),
            Err(NativeError::OverBudget {
                floors: 101,
                budget: 100
            })
        ));
    }

    #[test]
    fn a_growth_is_granted_whole_or_refused() {
        let mut pool = Pool::new(100, 0, vec![floor(70, 0)]).unwrap();
        assert!(!pool.grant(0, plan(20, 11)));
        assert!(pool.grant(0, plan(20, 10)));
        assert!(!pool.grant(0, plan(1, 0)));
        let memory = pool.memory();
        assert_eq!((memory.grants, memory.refusals), (1, 2));
        assert_eq!((memory.granted_bytes, memory.peak), (20, 100));
    }

    #[test]
    fn temporary_bytes_go_back_once_grown_and_extra_ones_when_the_task_ends() {
        let mut pool = Pool::new(100, 0, vec![floor(50, 0), floor(30, 10)]).unwrap();
        assert!(pool.grant(0, plan(10, 10)));
        assert!(!pool.grant(0, plan(1, 0)));
        pool.grown(0);
        assert!(pool.grant(0, plan(5, 5)));
        pool.grown(0);
        // 50 + 15 + 30 reserved: 5 left.
        assert!(!pool.grant(0, plan(6, 0)));
        // The second task's floor comes back, but for its output slots.
        assert_eq!(pool.ended(1), 30);
        assert!(pool.grant(0, plan(25, 0)));
        assert!(!pool.grant(0, plan(1, 0)));
        // It held its floor, 40 granted, and at most 10 temporary bytes at once.
        assert_eq!(pool.ended(0), 100);
        assert!(pool.grant(0, plan(90, 0)));
        assert_eq!(pool.memory().peak, 100);
    }

    #[test]
    fn a_share_is_the_pool_past_the_floors_host_and_moves_in_even_parts() {
        assert_eq!(share(1_000, 300, 100, 0, 4), Some(150));
        assert_eq!(share(1_000, 300, 100, 200, 4), Some(100));
        // Rounded down, so the shares fit the pool.
        assert_eq!(share(1_000, 300, 100, 0, 7), Some(85));
        // With no table, the pool is one part.
        assert_eq!(share(1_000, 300, 100, 0, 0), Some(600));
        assert_eq!(share(400, 300, 100, 0, 4), Some(0));
        // Moves are room, not reserved: past the pool they leave no share, not a refusal.
        assert_eq!(share(1_000, 300, 100, 700, 4), Some(0));
        assert_eq!(share(399, 300, 100, 0, 4), None);
        assert_eq!(share(u64::MAX, u64::MAX, 1, 0, 1), None);
    }

    /// Every reducer grown to its share draws no refusal when the moves held at once are at
    /// most one a worker, here two, each the largest move; a merge block past the floors comes
    /// from what the pool has free, here a scan's floor once it ends.
    #[test]
    fn every_reducer_grown_to_its_share_draws_no_refusal() {
        let (budget, host, reducers, workers) = (9_400, 100, 4, 2);
        let scan = floor(1_500, 500);
        let floors = [vec![scan], vec![floor(600, 0); reducers]].concat();
        let sum = floors.iter().map(|floor| floor.bytes).sum();
        // Each growth doubles the table, its old buffer the move's temporary bytes: the last
        // growth's extra reaches the share, and its move is the largest.
        let growths = [plan(200, 100), plan(400, 200), plan(600, 300)];
        let moves = workers * growths[2].temporary_bytes;
        let share = share(budget, sum, host, moves, reducers as u64).unwrap();
        let grown: u64 = growths.iter().map(|plan| plan.extra_bytes).sum();
        assert_eq!(grown, share);
        let mut pool = Pool::new(budget, host, floors).unwrap();
        // Each worker grows one reducer at a time: two moves held at once, the last two while
        // the other reducers are at their share.
        for growth in growths {
            for pair in [[1, 2], [3, 4]] {
                for reducer in pair {
                    assert!(pool.grant(reducer, growth), "{reducer}: {growth:?}");
                }
                pair.into_iter().for_each(|reducer| pool.grown(reducer));
            }
        }
        assert_eq!(pool.memory().refusals, 0);
        assert_eq!(pool.memory().peak, budget);
        // The room the moves held is free again, less than these merge blocks.
        assert!(!pool.grant(1, plan(700, 0)));
        pool.ended(0);
        assert!(pool.grant(1, plan(700, 0)));
    }

    #[test]
    fn the_peak_counts_temporary_bytes_held_while_growing() {
        let mut pool = Pool::new(1_000, 0, vec![floor(100, 0)]).unwrap();
        assert!(pool.grant(0, plan(100, 50)));
        pool.grown(0);
        assert!(pool.grant(0, plan(200, 100)));
        pool.grown(0);
        let memory = pool.memory();
        assert_eq!((memory.peak, memory.granted_bytes), (500, 300));
    }
}
