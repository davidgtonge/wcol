//! The host's memory (`docs/native-host.md` section 6): each task's floor and the host's own
//! structures, reserved before any task opens, and a pool, the rest of the budget, that grants
//! growths and takes back what a task frees. Pure: an executor holds one in its scheduling state
//! and calls it as tasks ask to grow, finish growing and end.
//!
//! - **Floors plus grants never exceed the budget:** a growth is granted only from the pool.
//! - **Room is kept for the growths a refusal fails** from those it only makes spill rows
//!   ([`GrowPlan::or_spill_rows`]): a window would take all there is, and the scans that feed it
//!   ask for their rows' text and have nowhere to spill.
//! - **Each task that spills rows is sure of room for a run** ([`Floor::run`]): its neighbours
//!   would take all there is, and it would spill a slot's rows at a time until the list of its
//!   runs, which cannot spill, outgrew its floor.
//! - **A growth's temporary bytes go back once the step that grew returns** ([`Grown`]); its
//!   extra bytes stay with the task until it ends.
//! - **A task's memory is credited only once it is freed** ([`Freed`]): its floor and grants when
//!   it ends, but for its output slots, which its consumers may still hold and free only later.
//!   Those stay counted until the run ends. What a scan that ends early has out in reads is the
//!   one thing credited before it is freed, and no budget counts it
//!   ([`Task::end`](super::task::Task::end)).
//! - **Scans of a graph of rows alone may take turns:** where their floors would leave less than
//!   an eighth of the budget to grow in ([`ROW_SCAN_EIGHTHS`]), each is reserved when its scan
//!   opens ([`Pool::open`]), and a scan there is no room for waits until another ends. Rows have
//!   nowhere to spill but a window's, and a window's dictionaries nowhere at all, so that eighth
//!   is kept for what the tasks past the scans ask to hold, whatever their floors take.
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

use wcol_data::error::WcolResult;
use wcol_exec::stream_pool::StreamPoolSession;
use wcol_exec::tasks::reduce::{self, ConfigError, SharedTable};
use wcol_exec::transport::spill::{Grant, GrowPlan};
use wcol_plan::plan::physical_plan::ROW_SCAN_EIGHTHS;

use super::spill::Grown;
use super::NativeError;

/// A task's floor, and the part of it in its output slots.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Floor {
    pub bytes: u64,
    pub outputs: u64,
    /// What a run of the rows the task may spill takes past it, or 0 where it spills none.
    pub run: u64,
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

/// Where the room for a task that may open comes from ([`Pool::open`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Room {
    /// It was reserved before, for a scan that takes turns as it opened, else before any task did.
    Reserved,
    /// It is reserved now, of what scans take turns in, so ended ones may have freed it: the
    /// process gives the OS back what it has freed before the task opens
    /// ([`give_back_freed`](crate::alloc_track::give_back_freed)).
    Freed,
}

/// An ended task's memory is free: only dropping its session makes one, so the pool is credited
/// with it no sooner.
pub(super) struct Freed(());

impl Freed {
    pub fn by_dropping(session: StreamPoolSession) -> Self {
        drop(session);
        Self(())
    }
}

/// The pool, and what each task holds of the budget.
#[cfg_attr(test, derive(Clone))]
pub(super) struct Pool {
    free: u64,
    /// Room for the floors of the scans that take turns. Once none waits ([`Held::Waits`]) it is as
    /// free as the rest.
    turns: u64,
    /// What growths have had of that room, which is owed to it from what growths give back.
    lent: u64,
    /// The growths that wait for room, oldest first.
    growths: Vec<(usize, GrowPlan)>,
    /// The most a scan of rows has asked to hold past its floor.
    scan_asked: u64,
    /// The most that rows which would spill leave for the scans: half of what was free when the
    /// graph opened.
    most_for_scans: u64,
    tasks: Vec<Held>,
    memory: Memory,
}

/// What a task holds of the budget.
#[derive(Clone, Copy, Debug)]
enum Held {
    /// Nothing yet: it is a scan that waits its turn to open, and needs this floor.
    Waits(Floor),
    Holds(Holding),
    /// Its output slots alone, which nothing asks for.
    Ended,
}

/// What a task that may run holds: its floor, and what its growths were granted.
#[derive(Clone, Copy, Debug)]
struct Holding {
    floor: Floor,
    extra: u64,
    temporary: u64,
    /// The most temporary bytes held at once.
    most_temporary: u64,
}

impl Holding {
    fn new(floor: Floor) -> Self {
        Self {
            floor,
            extra: 0,
            temporary: 0,
            most_temporary: 0,
        }
    }
}

impl Held {
    /// What it may yet ask for, a scan's.
    fn asks(&self) -> u64 {
        match self {
            Held::Waits(floor) | Held::Holds(Holding { floor, .. }) => floor.asks(),
            Held::Ended => 0,
        }
    }

    /// What it lacks for a run of the rows it may spill.
    fn lacks_for_a_run(&self) -> u64 {
        match self {
            Held::Waits(floor) => floor.run,
            Held::Holds(held) => held.floor.run.saturating_sub(held.extra),
            Held::Ended => 0,
        }
    }
}

/// The bytes a run may use, and how many of them its host takes first.
#[derive(Clone, Copy, Debug)]
pub(super) struct Budget {
    pub bytes: u64,
    pub host: u64,
}

/// What a graph within `budget` should have left past its floors, for its tasks to grow in: an
/// eighth of it. Scans take turns to leave as much ([`ROW_SCAN_EIGHTHS`]).
pub fn room_to_grow(budget: u64) -> u64 {
    budget / 8 * (8 - ROW_SCAN_EIGHTHS)
}

impl Pool {
    /// Reserve the host's own structures and every task's floor from `budget`, or room for scans to
    /// take turns in: a graph that needs more opens nothing.
    pub fn new(budget: Budget, floors: Vec<Floor>) -> Result<Self, NativeError> {
        let Budget {
            bytes: budget,
            host,
        } = budget;
        let (scans, others): (Vec<&Floor>, Vec<&Floor>) =
            floors.iter().partition(|floor| floor.takes_turns());
        let sum = |bytes: &mut dyn Iterator<Item = u64>| bytes.fold(0u64, u64::saturating_add);
        let all = sum(&mut scans.iter().map(|floor| floor.bytes));
        let others = sum(&mut others.iter().map(|floor| floor.bytes));
        // The largest scan opens at the latest once the others left only their output slots.
        let largest = scans.iter().map(|floor| floor.bytes - floor.outputs).max();
        let least = sum(&mut scans.iter().map(|floor| floor.outputs).chain(largest));
        let left = budget.saturating_sub(others.saturating_add(host));
        let most = left.saturating_sub(room_to_grow(budget));
        let take_turns = all > most;
        let turns = if take_turns { most.max(least) } else { all };
        let floor_bytes = others.saturating_add(turns);
        let total = floor_bytes.saturating_add(host);
        let free = budget.checked_sub(total).ok_or(NativeError::OverBudget {
            floors: total,
            budget,
        })?;
        // A quarter of what is free at most, in even parts, is kept for runs.
        let spilling = floors.iter().filter(|floor| floor.run > 0).count() as u64;
        let run = free / 4 / spilling.max(1);
        let tasks: Vec<Held> = floors
            .into_iter()
            .map(|floor| {
                let floor = Floor {
                    run: floor.run.min(run),
                    ..floor
                };
                match take_turns && floor.takes_turns() {
                    true => Held::Waits(floor),
                    false => Held::Holds(Holding::new(floor)),
                }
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
            growths: Vec::new(),
            scan_asked: 0,
            most_for_scans: free / 2,
            tasks,
            memory,
        })
    }

    /// The room task `at` may open in: its floor is reserved, now if it takes turns and there is
    /// room ([`Self::left_by`]). `None` where there is not, and may be once a task has ended; and
    /// for one that has ended itself.
    pub fn open(&mut self, at: usize) -> Option<Room> {
        let floor = match self.tasks[at] {
            Held::Waits(floor) => floor,
            Held::Holds(_) => return Some(Room::Reserved),
            Held::Ended => return None,
        };
        self.turns = self.left_by(floor.bytes)?;
        self.tasks[at] = Held::Holds(Holding::new(floor));
        Some(Room::Freed)
    }

    /// What a scan whose floor is `floor` leaves of the room for turns, if it may open: it is
    /// alone or what is left holds the most a scan has asked for, and no less than half its
    /// floor, as scans open before any has asked. So none opens while a growth waits: the scan
    /// that waits is open, and asked for more than all there is before this one takes its floor.
    fn left_by(&self, floor: u64) -> Option<u64> {
        let left = self.turns.checked_sub(floor)?;
        let grows = left + self.free >= self.scan_asked.max(floor / 2);
        let opened = |held: &Held| matches!(held, Held::Holds(held) if held.floor.takes_turns());
        let alone = || !self.tasks.iter().any(opened);
        (grows || alone()).then_some(left)
    }

    /// What any task may have of the room for turns: nothing while a scan waits for it.
    fn left_over(&self) -> u64 {
        let waits = |held: &Held| matches!(held, Held::Waits(_));
        match self.tasks.iter().any(waits) {
            true => 0,
            false => self.turns,
        }
    }

    /// Answer task `at`'s growth: `None` for a scan's there is no room for, which waits to be one
    /// of the next [`Self::granted`] or [`Self::refuse_waiting`]. An error for a task whose floor is
    /// not held, a bug: what it opened in was never reserved.
    pub fn grow(&mut self, at: usize, plan: GrowPlan) -> WcolResult<Option<Grant>> {
        let Held::Holds(Holding { floor, extra, .. }) = self.tasks[at] else {
            return Err("a task grows while its floor is not held".into());
        };
        if floor.takes_turns() {
            self.scan_asked = self.scan_asked.max(extra.saturating_add(plan.bytes()));
        }
        if self.grant(at, plan) {
            return Ok(Some(Grant::Granted));
        }
        if floor.scan.is_some() {
            self.growths.push((at, plan));
            return Ok(None);
        }
        self.memory.refusals += 1;
        Ok(Some(Grant::Refused))
    }

    /// Whether any growth waits for room.
    pub fn growths_wait(&self) -> bool {
        !self.growths.is_empty()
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
    /// pool lacks for a scan, the room for turns lends. A task whose floor is not held gets none.
    fn grant(&mut self, at: usize, plan: GrowPlan) -> bool {
        let request = plan.bytes();
        let kept = match plan.or_spill_rows {
            true => self.kept_for_scans() + self.kept_for_runs(at),
            false => 0,
        };
        let lacks = request.saturating_add(kept).saturating_sub(self.free);
        let left_over = self.left_over();
        let Held::Holds(held) = &mut self.tasks[at] else {
            return false;
        };
        let lends = match held.floor.takes_turns() {
            true => self.turns,
            false => left_over,
        };
        if lacks > lends {
            return false;
        }
        self.turns -= lacks;
        self.lent += lacks;
        self.free = self.free + lacks - request;
        held.extra += plan.extra_bytes;
        held.temporary += plan.temporary_bytes;
        held.most_temporary = held.most_temporary.max(held.temporary);
        self.memory.grants += 1;
        self.memory.granted_bytes += plan.extra_bytes;
        self.memory.peak = self.memory.peak.max(self.reserved());
        true
    }

    /// What rows that would spill leave for the scans yet to end: what those may ask for, up to
    /// [`Self::most_for_scans`].
    fn kept_for_scans(&self) -> u64 {
        let asks: u64 = self.tasks.iter().map(Held::asks).sum();
        asks.min(self.most_for_scans)
    }

    /// What task `at`'s rows leave for the runs of the others that spill: what each lacks for one.
    fn kept_for_runs(&self, at: usize) -> u64 {
        (self.tasks.iter().enumerate())
            .filter(|&(other, _)| other != at)
            .map(|(_, held)| held.lacks_for_a_run())
            .sum()
    }

    /// Take back `bytes` that a growth held: what is owed to the room for turns first.
    fn give_back(&mut self, bytes: u64) {
        let owed = bytes.min(self.lent);
        self.lent -= owed;
        self.turns += owed;
        self.free += bytes - owed;
    }

    /// Task `at` has grown: its temporary bytes are free again.
    pub fn grown(&mut self, at: usize, _: Grown) {
        if let Held::Holds(held) = &mut self.tasks[at] {
            let temporary = std::mem::take(&mut held.temporary);
            self.give_back(temporary);
        }
    }

    /// Task `at` ended, its memory free but for its output slots: the most it held of the
    /// budget, its floor, its grants and the most temporary bytes at once. `None` for one that
    /// held no floor, a bug.
    pub fn ended(&mut self, at: usize, _: Freed) -> Option<u64> {
        let Held::Holds(held) = self.tasks[at] else {
            return None;
        };
        self.tasks[at] = Held::Ended;
        let freed = held.floor.bytes - held.floor.outputs;
        self.give_back(held.extra + held.temporary);
        if held.floor.takes_turns() {
            self.turns += freed;
        } else {
            self.free += freed;
        }
        Some(held.floor.bytes + held.extra + held.most_temporary)
    }

    pub fn memory(&self) -> Memory {
        self.memory
    }

    fn reserved(&self) -> u64 {
        self.memory.budget - self.free - self.left_over()
    }
}

#[cfg(test)]
pub(super) mod tests;
