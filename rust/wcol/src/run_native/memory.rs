//! The host's memory (`docs/native-host.md` section 6): each task's floor and the host's own
//! structures, reserved before any task opens, and a pool, the rest of the budget, that grants
//! growths and takes back what a task frees. Pure: an executor holds one in its scheduling state and calls it as tasks ask to
//! grow, finish growing and end.
//!
//! - **Floors plus grants never exceed the budget:** a growth is granted only from the pool.
//! - **Room is kept for the growths a refusal fails** from those it only makes spill rows
//!   ([`GrowPlan::or_spill_rows`]): a window would take all there is, and the scans that feed it
//!   ask for their rows' text and have nowhere to spill.
//! - **A growth's temporary bytes go back once the step that grew returns;** its extra bytes
//!   stay with the task until it ends.
//! - **A task's memory is credited only once it is freed:** its floor and grants when it ends,
//!   but for its output slots, which its consumers may still hold and free only later. Those
//!   stay counted until the run ends.
//! - **Scans of a graph of rows alone may take turns:** where their floors pass
//!   [`ROW_SCAN_EIGHTHS`] of the budget, each is reserved when its scan opens ([`Pool::open`]),
//!   and a scan there is no room for waits until another ends. Rows have nowhere to spill
//!   but a window's, so the rest of the budget is kept for what the graph's root asks to hold.
//! - **A scan's growth waits where it does not fit** ([`Pool::grow`]), in any graph: refused, it
//!   would fail the run, for memory that another scan holds only until it ends or has moved a
//!   buffer. It is refused once no task runs that could give any back. Where scans take turns
//!   it may have what the room for turns has left, and no scan opens before it.
//! - **A scan opens beside another only where one could still grow** ([`Pool::left_by`]): scans
//!   that all wait for room would all be refused.
//! - **What a task held is kept past its end:** its floor, its grants and the most temporary
//!   bytes it held at once, the bytes its heap may reach (checked on a counted run).
//! - **Each reducer table has an even share of the pool** ([`share`]), sized when the graph
//!   opens ([`size_tables`]): a table grows within it, and grants stay first come, first served
//!   beneath it. A growth's move is not in the share: the pool keeps room for one move a worker.

use wcol_exec::tasks::reduce::{self, ConfigError, SharedTable};
use wcol_exec::transport::spill::GrowPlan;
use wcol_plan::plan::physical_plan::ROW_SCAN_EIGHTHS;

use super::NativeError;
use crate::alloc_track;

/// A task's floor, and the part of it in its output slots.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Floor {
    pub bytes: u64,
    pub outputs: u64,
    /// What a scan's has more.
    pub scan: Option<ScanFloor>,
}

/// What sets a scan's floor apart. What a scan reads has nowhere to spill, so a growth of its
/// own waits for room where another task's is refused ([`Pool::grow`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct ScanFloor {
    /// What it may ask for past its floor.
    pub asks: u64,
    pub turns: Turns,
}

/// Whether a scan may wait for others to end before it opens.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Turns {
    #[default]
    Never,
    /// It is in a graph of rows alone.
    Allowed,
}

impl Floor {
    fn takes_turns(&self) -> bool {
        self.scan.is_some_and(|scan| scan.turns == Turns::Allowed)
    }

    fn asks(&self) -> u64 {
        self.scan.map_or(0, |scan| scan.asks)
    }
}

/// The part of its floor a scan may ask for past it: its floor holds a batch of rows, and long
/// text more. ClickBench's scans of up to three columns of text asked for a fifth at most.
pub(super) const SCAN_ASKS: u64 = 4;

/// What the host's memory did over a run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Memory {
    pub budget: u64,
    /// What the host set aside for its tasks before it opened any: every task's floor, summed,
    /// or, where scans take turns, the room they take them in and the other tasks' floors.
    pub floors: u64,
    /// The host's own structures, reserved with the floors and held until the run ends.
    pub host: u64,
    /// Growths granted, and refused, which the task spilled for instead.
    pub grants: u64,
    pub refusals: u64,
    /// Bytes granted that stayed with their tasks, summed over the run.
    pub granted_bytes: u64,
    /// The most reserved at once: floors not yet credited, grants held, and temporary bytes.
    pub peak: u64,
}

/// What a run reserves before any table grows: of its `budget`, every task's floor, `floors`
/// summed, and the host's own structures, `host`.
#[derive(Clone, Copy, Debug)]
pub(super) struct Reserved {
    pub budget: u64,
    pub floors: u64,
    pub host: u64,
}

/// Each reducer table's share of the pool (`docs/native-host.md` section 6): what the budget
/// leaves past what is `reserved` and room for `moves`, in even parts among the graph's
/// `tables`. A table grows at most its share
/// past its floor (`reduce::share_target`). A growth's move holds its old buffer only within
/// the step that grows, on the worker that runs it, so the moves held at once are at most one a
/// worker, and `moves` is that many of the largest. Merge blocks past the floor's come from
/// what the pool has free. `None` when the floors and host exceed the budget; moves past what
/// they leave leave no share.
pub(super) fn share(reserved: Reserved, moves: u64, tables: u64) -> Option<u64> {
    let Reserved {
        budget,
        floors,
        host,
    } = reserved;
    let pool = budget.checked_sub(floors.checked_add(host)?)?;
    Some(pool.saturating_sub(moves) / tables.max(1))
}

/// Why [`size_tables`] sized no table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Unsizable {
    /// The planned floors and the host's structures exceed the budget.
    OverBudget,
    /// The table at `at` of those given cannot be sized.
    Table { at: usize, error: ConfigError },
}

/// Each task's table sized to its share (section 6), `tables` each task's table as planned, if
/// it has one ([`reduce::share_target`]): the share of the budget past what is `reserved`, and
/// room for `movers` moves of the largest a table makes at the share
/// with no such room. A table's move only shrinks with its share, so that room holds the moves
/// of the tables sized to what is left.
pub(super) fn size_tables(
    tables: &[Option<reduce::Config>],
    reserved: Reserved,
    movers: u64,
) -> Result<Vec<Option<SharedTable>>, Unsizable> {
    let count = tables.iter().flatten().count() as u64;
    if count == 0 {
        // Nothing to size: [`Pool::new`] refuses what does not fit.
        return Ok(vec![None; tables.len()]);
    }
    let whole = share(reserved, 0, count).ok_or(Unsizable::OverBudget)?;
    let most_move = at_share(tables, whole)?
        .iter()
        .flatten()
        .map(|table| table.move_bytes)
        .max()
        .unwrap_or(0);
    let moves = movers.saturating_mul(most_move);
    let share = share(reserved, moves, count).ok_or(Unsizable::OverBudget)?;
    at_share(tables, share)
}

/// Each of `tables` sized to `share`. A stage's tables share one config, and sizing one searches
/// targets: each config is sized once.
fn at_share(
    tables: &[Option<reduce::Config>],
    share: u64,
) -> Result<Vec<Option<SharedTable>>, Unsizable> {
    let mut done: Vec<(&reduce::Config, SharedTable)> = Vec::new();
    let mut sized = Vec::with_capacity(tables.len());
    for (at, config) in tables.iter().enumerate() {
        let Some(config) = config else {
            sized.push(None);
            continue;
        };
        let table = match done.iter().find(|(seen, _)| *seen == config) {
            Some(&(_, table)) => table,
            None => {
                let table = reduce::share_target(config, share)
                    .map_err(|error| Unsizable::Table { at, error })?;
                done.push((config, table));
                table
            }
        };
        sized.push(Some(table));
    }
    Ok(sized)
}

/// The pool, and what each task holds of the budget.
pub(super) struct Pool {
    free: u64,
    /// Room for the floors of the scans that take turns, while any waits.
    turns: u64,
    /// What growths have had of that room, which is owed to it from what growths give back.
    lent: u64,
    /// The scans whose floors are not reserved yet, and those of them that found no room.
    waiting: usize,
    refused: Vec<usize>,
    /// The growths that wait for room, oldest first.
    growths: Vec<(usize, GrowPlan)>,
    /// The most a scan of rows has asked to hold past its floor.
    scan_asked: u64,
    tasks: Vec<Held>,
    memory: Memory,
}

#[derive(Clone, Copy, Debug, Default)]
struct Held {
    floor: Floor,
    /// Its floor is not reserved yet.
    waits: bool,
    extra: u64,
    temporary: u64,
    /// The most temporary bytes held at once.
    most_temporary: u64,
}

impl Pool {
    /// Reserve the host's own structures, `host` bytes, and every task's floor from `budget`, or
    /// room for scans to take turns in: a graph that needs more opens nothing.
    pub fn new(budget: u64, host: u64, floors: Vec<Floor>) -> Result<Self, NativeError> {
        let (scans, others): (Vec<&Floor>, Vec<&Floor>) =
            floors.iter().partition(|floor| floor.takes_turns());
        let sum = |bytes: &mut dyn Iterator<Item = u64>| bytes.fold(0u64, u64::saturating_add);
        let all = sum(&mut scans.iter().map(|floor| floor.bytes));
        let others = sum(&mut others.iter().map(|floor| floor.bytes));
        // The largest scan opens at the latest once the others left only their output slots.
        let largest = scans.iter().map(|floor| floor.bytes - floor.outputs).max();
        let least = sum(&mut scans.iter().map(|floor| floor.outputs).chain(largest));
        let left = budget.saturating_sub(others.saturating_add(host));
        let most = left.min(budget / 8 * ROW_SCAN_EIGHTHS);
        let take_turns = all > most;
        let turns = if take_turns { most.max(least) } else { all };
        let floor_bytes = others.saturating_add(turns);
        let total = floor_bytes.saturating_add(host);
        let free = budget.checked_sub(total).ok_or(NativeError::OverBudget {
            floors: total,
            budget,
        })?;
        let tasks: Vec<Held> = floors
            .into_iter()
            .map(|floor| Held {
                floor,
                waits: take_turns && floor.takes_turns(),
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
            turns: if take_turns { turns } else { 0 },
            lent: 0,
            waiting: tasks.iter().filter(|held| held.waits).count(),
            refused: Vec::new(),
            growths: Vec::new(),
            scan_asked: 0,
            tasks,
            memory,
        })
    }

    /// Whether task `at` may open: its floor is reserved, now if it takes turns and there is
    /// room ([`Self::left_by`]), which the process then gets back from what ended tasks freed.
    /// If not, it is one of the next [`Self::woken`].
    pub fn open(&mut self, at: usize) -> bool {
        if !self.tasks[at].waits {
            return true;
        }
        let Some(left) = self.left_by(self.tasks[at].floor.bytes) else {
            self.refused.push(at);
            return false;
        };
        alloc_track::give_back_freed();
        self.tasks[at].waits = false;
        self.turns = left;
        self.waiting -= 1;
        if self.waiting == 0 {
            // No scan needs the room any more: growths may.
            self.free += std::mem::take(&mut self.turns);
            self.lent = 0;
        }
        true
    }

    /// What a scan whose floor is `floor` leaves of the room for turns, if it may open: no
    /// growth waits, and it is alone or what is left holds the most a scan has asked for, and no
    /// less than half its floor, as scans open before any has asked.
    fn left_by(&self, floor: u64) -> Option<u64> {
        let left = self.turns.checked_sub(floor)?;
        let grows = left + self.free >= self.scan_asked.max(floor / 2);
        let alone = || !(self.tasks.iter()).any(|held| held.floor.takes_turns() && !held.waits);
        (self.growths.is_empty() && (grows || alone())).then_some(left)
    }

    /// The tasks that found no room since a task last ended: there may be room now.
    pub fn woken(&mut self) -> Vec<usize> {
        std::mem::take(&mut self.refused)
    }

    /// Answer task `at`'s growth: granted or refused, or `None` for a scan that waits for room,
    /// to be one of the next [`Self::granted`] or [`Self::refuse_waiting`].
    pub fn grow(&mut self, at: usize, plan: GrowPlan) -> Option<bool> {
        let Held { floor, extra, .. } = self.tasks[at];
        if floor.takes_turns() {
            self.scan_asked = self.scan_asked.max(extra.saturating_add(plan.bytes()));
        }
        let granted = self.grant(at, plan);
        if !granted && floor.scan.is_some() {
            self.growths.push((at, plan));
            return None;
        }
        self.memory.refusals += u64::from(!granted);
        Some(granted)
    }

    /// The tasks whose growths waited and have room now, each granted.
    pub fn granted(&mut self) -> Vec<usize> {
        let growths = std::mem::take(&mut self.growths);
        let (granted, waiting): (Vec<_>, Vec<_>) =
            (growths.into_iter()).partition(|&(at, plan)| self.grant(at, plan));
        self.growths = waiting;
        granted.into_iter().map(|(at, _)| at).collect()
    }

    /// The tasks whose growths wait, each refused: no task runs that could give memory back.
    pub fn refuse_waiting(&mut self) -> Vec<usize> {
        let refused = std::mem::take(&mut self.growths);
        self.memory.refusals += refused.len() as u64;
        refused.into_iter().map(|(at, _)| at).collect()
    }

    /// Grant task `at` its growth if the pool holds all of it, both what stays and what goes
    /// back once it has grown (section 6's first policy), beside what is kept from it. What the
    /// pool lacks for a scan, the room for turns lends.
    fn grant(&mut self, at: usize, plan: GrowPlan) -> bool {
        let request = plan.bytes();
        let kept = match plan.or_spill_rows {
            true => self.kept_for_scans(),
            false => 0,
        };
        let lacks = request.saturating_add(kept).saturating_sub(self.free);
        let lends = match self.tasks[at].floor.takes_turns() {
            true => self.turns,
            false => 0,
        };
        if lacks > lends {
            return false;
        }
        self.turns -= lacks;
        self.lent += lacks;
        self.free = self.free + lacks - request;
        let held = &mut self.tasks[at];
        held.extra += plan.extra_bytes;
        held.temporary += plan.temporary_bytes;
        held.most_temporary = held.most_temporary.max(held.temporary);
        self.memory.grants += 1;
        self.memory.granted_bytes += plan.extra_bytes;
        self.memory.peak = self.memory.peak.max(self.reserved());
        true
    }

    /// What rows that would spill leave for the scans yet to end: what those may ask for, up to
    /// half of what was free when the graph opened.
    fn kept_for_scans(&self) -> u64 {
        let asks: u64 = self.tasks.iter().map(|held| held.floor.asks()).sum();
        let Memory {
            budget,
            floors,
            host,
            ..
        } = self.memory;
        asks.min((budget - floors - host) / 2)
    }

    /// Take back `bytes` that a growth held: what is owed to the room for turns first.
    fn give_back(&mut self, bytes: u64) {
        let owed = bytes.min(self.lent);
        self.lent -= owed;
        self.turns += owed;
        self.free += bytes - owed;
    }

    /// Task `at` has grown: its temporary bytes are free again.
    pub fn grown(&mut self, at: usize) {
        let temporary = std::mem::take(&mut self.tasks[at].temporary);
        self.give_back(temporary);
    }

    /// Task `at` ended, its memory freed but for its output slots: the most it held of the
    /// budget, its floor, its grants and the most temporary bytes at once.
    pub fn ended(&mut self, at: usize) -> u64 {
        let held = std::mem::take(&mut self.tasks[at]);
        let freed = held.floor.bytes - held.floor.outputs;
        self.give_back(held.extra + held.temporary);
        if held.floor.takes_turns() && self.waiting > 0 {
            self.turns += freed;
        } else {
            self.free += freed;
        }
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
    use wcol_aggregate::Reducer;
    use wcol_data::catalog::{CatalogColumn, ColumnKind};
    use wcol_exec::program::types::{AggExpr, AggKind};
    use wcol_exec::tasks::reduce::program::{HashReducerProgram, SpillTarget};

    fn floor(bytes: u64, outputs: u64) -> Floor {
        Floor {
            bytes,
            outputs,
            scan: None,
        }
    }

    /// A scan's in a graph of rows alone.
    const TURNS: ScanFloor = ScanFloor {
        asks: 0,
        turns: Turns::Allowed,
    };

    fn plan(extra_bytes: u64, temporary_bytes: u64) -> GrowPlan {
        GrowPlan {
            extra_bytes,
            temporary_bytes,
            or_spill_rows: false,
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

    /// A root and three scans of rows, each with 50 bytes of output slots.
    fn rows_graph() -> Vec<Floor> {
        let scan = |bytes| Floor {
            scan: Some(TURNS),
            ..floor(bytes, 50)
        };
        vec![floor(60, 0), scan(400), scan(400), scan(300)]
    }

    #[test]
    fn scans_of_rows_that_do_not_fit_together_take_turns() {
        // Seven eighths of the budget, 700, for the scans' 1,100 bytes, and 40 left to grow in.
        let mut pool = Pool::new(800, 0, rows_graph()).unwrap();
        assert_eq!(pool.memory().floors, 760);
        assert!(pool.open(0) && pool.open(1));
        assert!(!pool.open(2));
        // The third's floor would fit, with no room for either to grow.
        assert!(!pool.open(3));
        assert!(!pool.grant(0, plan(41, 0)));
        // What a scan frees goes to those waiting, the second once both others end.
        pool.ended(1);
        assert_eq!(pool.woken(), [2, 3]);
        assert!(pool.open(3));
        assert!(!pool.open(2));
        assert!(!pool.grant(0, plan(41, 0)));
        pool.ended(3);
        assert_eq!(pool.woken(), [2]);
        assert!(pool.open(2));
        // None waits now, so the room left over is for growths: 40 and 200.
        assert!(!pool.grant(0, plan(241, 0)));
        assert!(pool.grant(0, plan(240, 0)));
        assert_eq!(pool.memory().peak, 800);
    }

    #[test]
    fn scans_of_rows_that_fit_together_are_all_reserved() {
        let mut pool = Pool::new(1_400, 0, rows_graph()).unwrap();
        assert_eq!(pool.memory().floors, 1_160);
        assert!((0..4).all(|at| pool.open(at)));
        assert!(pool.grant(0, plan(240, 0)));
    }

    #[test]
    fn a_scan_opens_beside_another_where_one_could_still_grow() {
        let scan = Floor {
            scan: Some(TURNS),
            ..floor(100, 0)
        };
        // 350 for turns, and 50 more to grow in.
        let mut pool = Pool::new(400, 0, vec![scan; 5]).unwrap();
        // None has asked, so the third leaves room for half a floor: 50 and 50.
        assert!((0..3).all(|at| pool.open(at)));
        assert!(!pool.open(3));
        pool.ended(1);
        assert_eq!(pool.grow(0, plan(60, 50)), Some(true));
        pool.grown(0);
        pool.ended(0);
        // One asked for 110, which the fourth leaves room for and the fifth, with 100, does not.
        assert_eq!(pool.woken(), [3]);
        assert!(pool.open(3));
        assert!(!pool.open(4));
        pool.ended(2);
        assert_eq!(pool.woken(), [4]);
        assert!(pool.open(4));
    }

    /// A scan of rows alone waits for what another holds, and is refused only when told that no
    /// task runs. Any other task is refused at once.
    #[test]
    fn a_growth_of_a_scan_of_rows_waits_for_room() {
        // The least that holds every scan at once, and 104 to grow in.
        let mut pool = Pool::new(1_264, 0, rows_graph()).unwrap();
        assert_eq!(pool.grow(1, plan(30, 50)), Some(true));
        assert_eq!(pool.grow(2, plan(40, 20)), None);
        assert_eq!(pool.grow(3, plan(90, 0)), None);
        assert_eq!(pool.grow(0, plan(40, 0)), Some(false));
        assert!(pool.granted().is_empty());
        // The first has moved what it held, which leaves 74, and then ends.
        pool.grown(1);
        assert_eq!(pool.granted(), [2]);
        pool.ended(1);
        assert_eq!(pool.granted(), [3]);
        assert_eq!(pool.grow(3, plan(1_000, 0)), None);
        assert_eq!(pool.refuse_waiting(), [3]);
        assert!(pool.refuse_waiting().is_empty());
        let memory = pool.memory();
        assert_eq!((memory.grants, memory.refusals), (3, 2));
    }

    /// A scan beside a join waits too: for the floor and text of a scan that ends, not for what
    /// the join took, which stays with it. The join, which can spill, is refused at once.
    #[test]
    fn a_growth_of_a_scan_beside_a_join_waits_for_another_scan_to_end() {
        let scan = Floor {
            scan: Some(ScanFloor {
                asks: 10,
                turns: Turns::Never,
            }),
            ..floor(40, 0)
        };
        let rows = GrowPlan {
            or_spill_rows: true,
            ..plan(30, 0)
        };
        let mut pool = Pool::new(160, 0, vec![floor(20, 0), scan, scan, scan]).unwrap();
        // The join asks for more than the 20 free.
        assert_eq!(pool.grow(0, rows), Some(false));
        assert_eq!(pool.grow(1, plan(15, 0)), Some(true));
        assert_eq!(pool.grow(2, plan(15, 0)), None);
        assert_eq!(pool.grow(3, plan(200, 0)), None);
        assert!(pool.granted().is_empty());
        pool.ended(1);
        assert_eq!(pool.granted(), [2]);
        // The last asks for more than the others ever give back.
        pool.ended(2);
        assert!(pool.granted().is_empty());
        assert_eq!(pool.refuse_waiting(), [3]);
    }

    /// A scan's growth may have what the room for turns has left, and gives it back. The root's
    /// may not, and no scan opens while a growth waits.
    #[test]
    fn a_scan_grows_into_the_room_no_other_opened_in() {
        let mut pool = Pool::new(800, 0, rows_graph()).unwrap();
        assert!(pool.open(1));
        assert_eq!(pool.grow(0, plan(41, 0)), Some(false));
        // 40 are free, and of the 300 left for turns it has 60.
        assert_eq!(pool.grow(1, plan(50, 50)), Some(true));
        assert!(!pool.open(3));
        pool.grown(1);
        pool.ended(1);
        assert_eq!(pool.woken(), [3]);
        assert!(pool.open(3));
        assert_eq!(pool.grow(3, plan(390, 0)), Some(true));
        assert_eq!(pool.ended(3), 690);
        assert!(pool.open(2));
        assert_eq!(pool.memory().peak, 800);

        // 559 left for turns once the first opens, and 81 free.
        let mut pool = Pool::new(1_100, 0, rows_graph()).unwrap();
        assert!(pool.open(1));
        assert_eq!(pool.grow(1, plan(641, 0)), None);
        assert!(!pool.open(3));
        assert_eq!(pool.refuse_waiting(), [1]);
    }

    /// Rows that would spill leave what the scans may ask for, up to half of what was free, until
    /// the scans end. A growth whose refusal fails its task may have that too.
    #[test]
    fn rows_that_would_spill_leave_room_for_the_scans() {
        let scan = |asks| Floor {
            scan: Some(ScanFloor {
                asks,
                turns: Turns::Never,
            }),
            ..floor(40, 0)
        };
        let rows = |extra| GrowPlan {
            or_spill_rows: true,
            ..plan(extra, 0)
        };
        let mut pool = Pool::new(200, 0, vec![floor(20, 0), scan(10), scan(10)]).unwrap();
        assert!(!pool.grant(0, rows(81)));
        assert!(pool.grant(0, rows(80)));
        assert!(!pool.grant(0, rows(1)));
        assert!(pool.grant(1, plan(15, 0)));
        // A scan's floor and growth come back, and only the other's part is kept.
        pool.ended(1);
        assert!(!pool.grant(0, rows(51)));
        assert!(pool.grant(0, rows(50)));
        assert!(pool.grant(0, plan(10, 0)));

        let mut pool = Pool::new(200, 0, vec![floor(20, 0), scan(90), scan(90)]).unwrap();
        assert!(!pool.grant(0, rows(51)));
        assert!(pool.grant(0, rows(50)));
    }

    /// The least a graph of rows runs in: its largest scan beside its root and the output slots
    /// of every scan that ended. Its scans run one by one.
    #[test]
    fn scans_of_rows_are_refused_only_if_one_does_not_fit_alone() {
        let mut pool = Pool::new(560, 0, rows_graph()).unwrap();
        for scan in 1..4 {
            assert!(pool.open(scan), "{scan}");
            pool.ended(scan);
        }
        assert!(matches!(
            Pool::new(559, 0, rows_graph()),
            Err(NativeError::OverBudget {
                floors: 560,
                budget: 559
            })
        ));
    }

    #[test]
    fn a_growth_is_granted_whole_or_refused() {
        let mut pool = Pool::new(100, 0, vec![floor(70, 0)]).unwrap();
        assert_eq!(pool.grow(0, plan(20, 11)), Some(false));
        assert_eq!(pool.grow(0, plan(20, 10)), Some(true));
        assert_eq!(pool.grow(0, plan(1, 0)), Some(false));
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

    /// A reducer of COUNT(*) and SUM(Price) by `group_by`, of ClickBench's column types: a text
    /// URL, an INT32 region, an INT64 user and a DOUBLE price.
    fn reducer(group_by: u32, target: SpillTarget) -> HashReducerProgram {
        let column = |name: &str, kind, physical| CatalogColumn {
            name: name.into(),
            kind,
            physical,
            type_length: 0,
            logical: wcol_data::catalog::Logical::None,
            max_def: 1,
            max_rep: 0,
            null_free: false,
        };
        let agg = |kind, column| AggExpr {
            kind,
            column,
            offset: 0,
        };
        HashReducerProgram {
            producer_count: 2,
            catalog: vec![
                column("URL", ColumnKind::Text, 6),
                column("RegionID", ColumnKind::Number, 1),
                column("UserID", ColumnKind::Number, 2),
                column("Price", ColumnKind::Number, 5),
            ],
            group_by: vec![group_by],
            aggregates: vec![agg(AggKind::CountStar, None), agg(AggKind::Sum, Some(3))],
            skip: 0,
            fetch: None,
            cut: wcol_aggregate::Cut::None,
            ties: Vec::new(),
            having: None,
            spill: Some((target, 0)),
            emit_aggregates: None,
        }
    }

    fn config(group_by: u32, target: SpillTarget) -> reduce::Config {
        let frame_bytes = reduce::frame_bytes(usize::MAX);
        reduce::config(&reducer(group_by, target), 1, frame_bytes).unwrap()
    }

    fn reserved(budget: u64, floors: u64, host: u64) -> Reserved {
        Reserved {
            budget,
            floors,
            host,
        }
    }

    /// Every table grown to its share at once, with a move a mover beside them, fits what the
    /// budget leaves past the floors and the host. Tables of one config are sized alike, a task
    /// with no table has none, and a budget under the floors and the host sizes nothing.
    #[test]
    fn tables_grown_to_their_shares_fit_the_pool_with_a_move_a_mover() {
        let (users, regions) = (2, 1);
        let group_by = [Some(users), None, Some(regions), Some(users)];
        let tables = group_by.map(|by| by.map(|by| config(by, SpillTarget::HostShare)));
        let (floors, host) = (1 << 20, 4096);
        for budget in [3 << 20, 16 << 20, 256 << 20] {
            for movers in [1, 4] {
                let sized = size_tables(&tables, reserved(budget, floors, host), movers).unwrap();
                assert_eq!(sized[1], None);
                assert_eq!(sized[0], sized[3]);
                let (mut grown, mut most_move) = (0, 0);
                for ((planned, table), by) in tables.iter().zip(&sized).zip(group_by) {
                    let (Some(planned), Some(table), Some(by)) = (planned, table, by) else {
                        continue;
                    };
                    let sized = config(by, SpillTarget::Bytes(table.target));
                    let moves = Reducer::growth_bytes(&sized).unwrap() as u64;
                    let held = Reducer::bytes_for(&sized).unwrap() as u64 - moves;
                    grown += held - Reducer::floor_bytes(planned).unwrap() as u64;
                    most_move = most_move.max(moves);
                }
                let pool = budget - floors - host;
                assert!(grown + movers * most_move <= pool, "{budget}, {movers}");
            }
        }
        let over = size_tables(&tables, reserved(floors + host - 1, floors, host), 1);
        assert_eq!(over, Err(Unsizable::OverBudget));
    }

    /// A share too small for the least target gets it.
    #[test]
    fn a_share_too_small_for_the_least_target_gets_it() {
        let least = config(1, SpillTarget::Bytes(64 << 10));
        let (floors, host) = (1 << 20, 4096);
        let sized = size_tables(&[Some(least)], reserved(floors + host, floors, host), 1).unwrap();
        assert_eq!(sized[0].map(|table| table.target), Some(64 << 10));
    }

    #[test]
    fn a_share_is_the_pool_past_the_floors_host_and_moves_in_even_parts() {
        assert_eq!(share(reserved(1_000, 300, 100), 0, 4), Some(150));
        assert_eq!(share(reserved(1_000, 300, 100), 200, 4), Some(100));
        // Rounded down, so the shares fit the pool.
        assert_eq!(share(reserved(1_000, 300, 100), 0, 7), Some(85));
        // With no table, the pool is one part.
        assert_eq!(share(reserved(1_000, 300, 100), 0, 0), Some(600));
        assert_eq!(share(reserved(400, 300, 100), 0, 4), Some(0));
        // Moves are room, not reserved: past the pool they leave no share, not a refusal.
        assert_eq!(share(reserved(1_000, 300, 100), 700, 4), Some(0));
        assert_eq!(share(reserved(399, 300, 100), 0, 4), None);
        assert_eq!(share(reserved(u64::MAX, u64::MAX, 1), 0, 1), None);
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
        let share = share(reserved(budget, sum, host), moves, reducers as u64).unwrap();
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
