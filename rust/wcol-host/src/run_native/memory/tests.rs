use std::collections::HashSet;
use std::mem::{discriminant, Discriminant};

use super::*;
use wcol_aggregate::Reducer;
use wcol_data::catalog::{CatalogColumn, ColumnKind, PhysicalType};
use wcol_exec::program::types::{AggExpr, AggKind};
use wcol_exec::tasks::reduce::program::{HashReducerProgram, SpillTarget};

use super::super::spill::tests::grown;

/// As a task that has ended and dropped its session has.
pub fn freed() -> Freed {
    Freed(())
}

/// `bytes` that the host takes none of.
pub fn budget(bytes: u64) -> Budget {
    Budget { bytes, host: 0 }
}

fn floor(bytes: u64, outputs: u64) -> Floor {
    Floor {
        bytes,
        outputs,
        run: 0,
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
    assert!(Pool::new(budget(100), floors()).is_ok());
    assert!(matches!(
        Pool::new(budget(99), floors()),
        Err(NativeError::OverBudget {
            floors: 100,
            budget: 99
        })
    ));
    // The host's own structures are reserved with them.
    assert!(matches!(
        Pool::new(
            Budget {
                bytes: 100,
                host: 1
            },
            floors()
        ),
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
    // An eighth of the budget, 110, is left to grow in, and 710 for the scans' 1,100 bytes.
    let mut pool = Pool::new(budget(880), rows_graph()).unwrap();
    assert_eq!(pool.memory().floors, 770);
    assert_eq!(pool.open(0), Some(Room::Reserved));
    assert_eq!(pool.open(1), Some(Room::Freed));
    assert_eq!(pool.open(1), Some(Room::Reserved), "it opened already");
    assert!(pool.open(2).is_none());
    // The third's floor would fit, with no room for either to grow.
    assert!(pool.open(3).is_none());
    assert!(!pool.grant(0, plan(111, 0)));
    // What a scan frees goes to those waiting, the second once both others end.
    pool.ended(1, freed());
    assert!(pool.open(3).is_some());
    assert!(pool.open(2).is_none());
    assert!(!pool.grant(0, plan(111, 0)));
    pool.ended(3, freed());
    assert!(pool.open(2).is_some());
    // None waits now, so the room left over is for growths: 110 and 210.
    assert!(!pool.grant(0, plan(321, 0)));
    assert!(pool.grant(0, plan(320, 0)));
    assert_eq!(pool.memory().peak, 880);
}

#[test]
fn scans_of_rows_that_fit_together_are_all_reserved() {
    let mut pool = Pool::new(budget(1_400), rows_graph()).unwrap();
    assert_eq!(pool.memory().floors, 1_160);
    assert!((0..4).all(|at| pool.open(at) == Some(Room::Reserved)));
    assert!(pool.grant(0, plan(240, 0)));
}

/// The eighth to grow in is free whatever the tasks past the scans reserve, as where many roots
/// write a file each: scans that would fit beside them, and leave nothing, take turns.
#[test]
fn room_to_grow_is_kept_beside_large_roots() {
    let graph = [vec![floor(500, 0)], rows_graph().split_off(1)].concat();
    let mut pool = Pool::new(budget(1_600), graph).unwrap();
    assert!(pool.open(1).is_some() && pool.open(2).is_some());
    assert!(pool.open(3).is_none());
    assert!(!pool.grant(0, plan(201, 0)));
    assert!(pool.grant(0, plan(200, 0)));
}

#[test]
fn a_scan_opens_beside_another_where_one_could_still_grow() {
    let scan = Floor {
        scan: Some(TURNS),
        ..floor(100, 0)
    };
    // 350 for turns, and 50 more to grow in.
    let mut pool = Pool::new(budget(400), vec![scan; 5]).unwrap();
    // None has asked, so the third leaves room for half a floor: 50 and 50.
    assert!((0..3).all(|at| pool.open(at).is_some()));
    assert!(pool.open(3).is_none());
    pool.ended(1, freed());
    assert_eq!(pool.grow(0, plan(60, 50)), Ok(Some(Grant::Granted)));
    pool.grown(0, grown());
    pool.ended(0, freed());
    // One asked for 110, which the fourth leaves room for and the fifth, with 100, does not.
    assert!(pool.open(3).is_some());
    assert!(pool.open(4).is_none());
    pool.ended(2, freed());
    assert!(pool.open(4).is_some());
}

/// A task whose floor is not reserved yet, or is given back, is given no more, and gives nothing
/// back: for it to ask is a scheduler bug.
#[test]
fn only_a_task_that_holds_its_floor_grows_or_ends() {
    let mut pool = Pool::new(budget(880), rows_graph()).unwrap();
    let before = pool.key();
    let holds_none = |pool: &mut Pool| {
        let bug = "a task grows while its floor is not held";
        assert_eq!(pool.grow(1, plan(1, 0)), Err(bug.into()));
        assert!(!pool.grant(1, plan(1, 0)));
        pool.grown(1, grown());
        assert_eq!(pool.ended(1, freed()), None);
    };
    holds_none(&mut pool);
    assert!(pool.key() == before);
    assert_eq!(pool.open(1), Some(Room::Freed));
    assert_eq!(pool.grow(1, plan(1, 0)), Ok(Some(Grant::Granted)));
    assert_eq!(pool.ended(1, freed()), Some(401));
    let after = pool.key();
    holds_none(&mut pool);
    assert_eq!(pool.open(1), None, "it has ended");
    assert!(pool.key() == after);
}

/// A scan of rows alone waits for what another holds, and is refused only when told that no
/// task runs. Any other task is refused at once.
#[test]
fn a_growth_of_a_scan_of_rows_waits_for_room() {
    // The least that holds every scan at once, and 166 to grow in.
    let mut pool = Pool::new(budget(1_326), rows_graph()).unwrap();
    assert_eq!(pool.grow(1, plan(92, 50)), Ok(Some(Grant::Granted)));
    assert_eq!(pool.grow(2, plan(40, 20)), Ok(None));
    assert_eq!(pool.grow(3, plan(90, 0)), Ok(None));
    assert_eq!(pool.grow(0, plan(40, 0)), Ok(Some(Grant::Refused)));
    assert!(pool.granted().is_empty());
    // The first has moved what it held, which leaves 74, and then ends.
    pool.grown(1, grown());
    assert_eq!(pool.granted(), [2]);
    pool.ended(1, freed());
    assert_eq!(pool.granted(), [3]);
    assert_eq!(pool.grow(3, plan(1_000, 0)), Ok(None));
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
    let mut pool = Pool::new(budget(160), vec![floor(20, 0), scan, scan, scan]).unwrap();
    // The join asks for more than the 20 free.
    assert_eq!(pool.grow(0, rows), Ok(Some(Grant::Refused)));
    assert_eq!(pool.grow(1, plan(15, 0)), Ok(Some(Grant::Granted)));
    assert_eq!(pool.grow(2, plan(15, 0)), Ok(None));
    assert_eq!(pool.grow(3, plan(200, 0)), Ok(None));
    assert!(pool.granted().is_empty());
    pool.ended(1, freed());
    assert_eq!(pool.granted(), [2]);
    // The last asks for more than the others ever give back.
    pool.ended(2, freed());
    assert!(pool.granted().is_empty());
    assert_eq!(pool.refuse_waiting(), [3]);
}

/// A scan's growth may have what the room for turns has left, and gives it back. The root's
/// may not, and no scan opens while a growth waits.
#[test]
fn a_scan_grows_into_the_room_no_other_opened_in() {
    let mut pool = Pool::new(budget(880), rows_graph()).unwrap();
    assert!(pool.open(1).is_some());
    assert_eq!(pool.grow(0, plan(111, 0)), Ok(Some(Grant::Refused)));
    // 110 are free, and of the 310 left for turns it has 60.
    assert_eq!(pool.grow(1, plan(50, 120)), Ok(Some(Grant::Granted)));
    assert!(pool.open(3).is_none());
    pool.grown(1, grown());
    pool.ended(1, freed());
    assert!(pool.open(3).is_some());
    assert_eq!(pool.grow(3, plan(390, 0)), Ok(Some(Grant::Granted)));
    assert_eq!(pool.ended(3, freed()), Some(690));
    assert!(pool.open(2).is_some());
    assert_eq!(pool.memory().peak, 880);

    // 503 left for turns once the first opens, and 137 free.
    let mut pool = Pool::new(budget(1_100), rows_graph()).unwrap();
    assert!(pool.open(1).is_some());
    assert_eq!(pool.grow(1, plan(641, 0)), Ok(None));
    assert!(pool.open(3).is_none());
    assert_eq!(pool.refuse_waiting(), [1]);
}

/// Once the last scan has opened, no scan needs the room for turns: what a growth had of it goes
/// back to what any task may grow into.
#[test]
fn what_a_growth_borrowed_is_any_tasks_once_every_scan_has_opened() {
    // 903 for turns and 137 free, and then 103 for turns.
    let mut pool = Pool::new(budget(1_100), rows_graph()).unwrap();
    assert!(pool.open(1).is_some() && pool.open(2).is_some());
    // The first scan has 3 of the room for turns. The second leaves 350 there, 300 of which
    // the last takes.
    assert_eq!(pool.grow(1, plan(0, 140)), Ok(Some(Grant::Granted)));
    pool.ended(2, freed());
    assert!(pool.open(3).is_some());
    pool.grown(1, grown());
    assert_eq!(pool.grow(0, plan(291, 0)), Ok(Some(Grant::Refused)));
    assert_eq!(pool.grow(0, plan(290, 0)), Ok(Some(Grant::Granted)));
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
    let mut pool = Pool::new(budget(200), vec![floor(20, 0), scan(10), scan(10)]).unwrap();
    assert!(!pool.grant(0, rows(81)));
    assert!(pool.grant(0, rows(80)));
    assert!(!pool.grant(0, rows(1)));
    assert!(pool.grant(1, plan(15, 0)));
    // A scan's floor and growth come back, and only the other's part is kept.
    pool.ended(1, freed());
    assert!(!pool.grant(0, rows(51)));
    assert!(pool.grant(0, rows(50)));
    assert!(pool.grant(0, plan(10, 0)));

    let mut pool = Pool::new(budget(200), vec![floor(20, 0), scan(90), scan(90)]).unwrap();
    assert!(!pool.grant(0, rows(51)));
    assert!(pool.grant(0, rows(50)));
}

/// Two tasks that spill have asked for all there is before the third asks at all: a run's room
/// is left for it, which it may use for its rows or for what cannot spill, and no more.
#[test]
fn a_task_that_spills_has_room_for_a_run_whatever_its_neighbours_took() {
    let spilling = Floor {
        run: 10,
        ..floor(20, 0)
    };
    let rows = |extra| GrowPlan {
        or_spill_rows: true,
        ..plan(extra, 0)
    };
    let mut pool = Pool::new(budget(180), vec![spilling; 3]).unwrap();
    assert!(pool.grant(0, rows(50)));
    // 70 are free, 10 of them for each of the others' runs, and then for the last's.
    assert!(!pool.grant(0, rows(51)));
    assert!(!pool.grant(1, rows(61)));
    assert!(pool.grant(1, rows(60)));
    assert!(!pool.grant(0, rows(1)));
    assert!(pool.grant(2, rows(6)));
    assert!(pool.grant(2, plan(4, 0)));
    // One that ends needs no run, and frees what it had.
    pool.ended(2, freed());
    assert!(pool.grant(0, rows(30)));

    // Of little room, a quarter is kept for the runs: 4 for each of three.
    let mut pool = Pool::new(budget(108), vec![spilling; 3]).unwrap();
    assert!(!pool.grant(0, rows(41)));
    assert!(pool.grant(0, rows(40)));
    assert!(pool.grant(1, rows(4)));
    assert!(pool.grant(2, rows(4)));
}

/// The least a graph of rows runs in: its largest scan beside its root and the output slots
/// of every scan that ended. Its scans run one by one.
#[test]
fn scans_of_rows_are_refused_only_if_one_does_not_fit_alone() {
    let mut pool = Pool::new(budget(560), rows_graph()).unwrap();
    for scan in 1..4 {
        assert!(pool.open(scan).is_some(), "{scan}");
        pool.ended(scan, freed());
    }
    assert!(matches!(
        Pool::new(budget(559), rows_graph()),
        Err(NativeError::OverBudget {
            floors: 560,
            budget: 559
        })
    ));
}

#[test]
fn a_growth_is_granted_whole_or_refused() {
    let mut pool = Pool::new(budget(100), vec![floor(70, 0)]).unwrap();
    assert_eq!(pool.grow(0, plan(20, 11)), Ok(Some(Grant::Refused)));
    assert_eq!(pool.grow(0, plan(20, 10)), Ok(Some(Grant::Granted)));
    assert_eq!(pool.grow(0, plan(1, 0)), Ok(Some(Grant::Refused)));
    let memory = pool.memory();
    assert_eq!((memory.grants, memory.refusals), (1, 2));
    assert_eq!((memory.granted_bytes, memory.peak), (20, 100));
}

#[test]
fn temporary_bytes_go_back_once_grown_and_extra_ones_when_the_task_ends() {
    let mut pool = Pool::new(budget(100), vec![floor(50, 0), floor(30, 10), floor(0, 0)]).unwrap();
    assert!(pool.grant(0, plan(10, 10)));
    assert!(!pool.grant(0, plan(1, 0)));
    pool.grown(0, grown());
    assert!(pool.grant(0, plan(5, 5)));
    pool.grown(0, grown());
    // 50 + 15 + 30 reserved: 5 left.
    assert!(!pool.grant(0, plan(6, 0)));
    // The second task's floor comes back, but for its output slots.
    assert_eq!(pool.ended(1, freed()), Some(30));
    assert!(pool.grant(0, plan(25, 0)));
    assert!(!pool.grant(0, plan(1, 0)));
    // It held its floor, 40 granted, and at most 10 temporary bytes at once.
    assert_eq!(pool.ended(0, freed()), Some(100));
    assert!(pool.grant(2, plan(90, 0)));
    assert_eq!(pool.memory().peak, 100);
}

/// What the pool holds for a task between its calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(in super::super) enum Standing {
    Waits,
    Holds {
        /// Its growth waits for room, or is granted and its temporary bytes held.
        growth: bool,
        temporary: bool,
        /// It has grown, or is granted a growth: its extra bytes held.
        extra: bool,
    },
    Ended,
}

impl Standing {
    /// Every one the pool may hold for a task, of the 10 that can be written: a growth waits or is
    /// granted, its temporary bytes with its extra ones.
    pub(in super::super) fn legal() -> HashSet<Standing> {
        let holds = |[growth, temporary, extra]: [bool; 3]| Standing::Holds {
            growth,
            temporary,
            extra,
        };
        let (no, yes) = (false, true);
        HashSet::from([
            Standing::Waits,
            holds([no, no, no]),
            holds([yes, no, no]),
            holds([no, yes, yes]),
            holds([no, no, yes]),
            holds([yes, no, yes]),
            Standing::Ended,
        ])
    }
}

/// All of a pool that its answers depend on.
#[derive(PartialEq, Eq, Hash)]
pub(in super::super) struct PoolKey {
    /// `free`, `turns`, `lent` and `scan_asked`.
    bytes: [u64; 4],
    growths: Vec<usize>,
    /// Each task's state, and the extra and temporary bytes of one that holds its floor.
    tasks: Vec<(Discriminant<Held>, [u64; 2])>,
}

impl Pool {
    pub(in super::super) fn key(&self) -> PoolKey {
        let bytes = |held: &Held| match held {
            Held::Holds(held) => [held.extra, held.temporary],
            Held::Waits(_) | Held::Ended => [0; 2],
        };
        PoolKey {
            bytes: [self.free, self.turns, self.lent, self.scan_asked],
            growths: self.growths.iter().map(|&(at, _)| at).collect(),
            tasks: (self.tasks.iter())
                .map(|held| (discriminant(held), bytes(held)))
                .collect(),
        }
    }

    pub(in super::super) fn standing(&self, at: usize) -> Standing {
        let growth = self.growths.iter().any(|&(of, _)| of == at);
        let standing = match self.tasks[at] {
            Held::Waits(_) => Standing::Waits,
            Held::Ended => Standing::Ended,
            Held::Holds(held) => {
                return Standing::Holds {
                    growth,
                    temporary: held.temporary > 0,
                    extra: held.extra > 0,
                }
            }
        };
        assert!(!growth, "a growth of {at} waits, which {standing:?}");
        standing
    }
}

/// A reducer of COUNT(*) and SUM(Price) by `group_by`, of ClickBench's column types: a text
/// URL, an INT32 region, an INT64 user and a DOUBLE price.
pub fn reducer(group_by: u32, target: SpillTarget) -> HashReducerProgram {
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
            column("URL", ColumnKind::Text, PhysicalType::ByteArray),
            column("RegionID", ColumnKind::Number, PhysicalType::Int32),
            column("UserID", ColumnKind::Number, PhysicalType::Int64),
            column("Price", ColumnKind::Number, PhysicalType::Double),
        ],
        group_by: vec![group_by],
        aggregates: vec![agg(AggKind::CountStar, None), agg(AggKind::Sum, Some(3))],
        skip: 0,
        fetch: None,
        cut: wcol_aggregate::Cut::None,
        ties: Vec::new(),
        having: None,
        spill: (target, 0),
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
    let (bytes, host, reducers, workers) = (9_400, 100, 4, 2);
    let scan = floor(1_500, 500);
    let floors = [vec![scan], vec![floor(600, 0); reducers]].concat();
    let sum = floors.iter().map(|floor| floor.bytes).sum();
    // Each growth doubles the table, its old buffer the move's temporary bytes: the last
    // growth's extra reaches the share, and its move is the largest.
    let growths = [plan(200, 100), plan(400, 200), plan(600, 300)];
    let moves = workers * growths[2].temporary_bytes;
    let share = share(reserved(bytes, sum, host), moves, reducers as u64).unwrap();
    let extra: u64 = growths.iter().map(|plan| plan.extra_bytes).sum();
    assert_eq!(extra, share);
    let mut pool = Pool::new(Budget { bytes, host }, floors).unwrap();
    // Each worker grows one reducer at a time: two moves held at once, the last two while
    // the other reducers are at their share.
    for growth in growths {
        for pair in [[1, 2], [3, 4]] {
            for reducer in pair {
                assert!(pool.grant(reducer, growth), "{reducer}: {growth:?}");
            }
            pair.into_iter()
                .for_each(|reducer| pool.grown(reducer, grown()));
        }
    }
    assert_eq!(pool.memory().refusals, 0);
    assert_eq!(pool.memory().peak, bytes);
    // The room the moves held is free again, less than these merge blocks.
    assert!(!pool.grant(1, plan(700, 0)));
    pool.ended(0, freed());
    assert!(pool.grant(1, plan(700, 0)));
}

#[test]
fn the_peak_counts_temporary_bytes_held_while_growing() {
    let mut pool = Pool::new(budget(1_000), vec![floor(100, 0)]).unwrap();
    assert!(pool.grant(0, plan(100, 50)));
    pool.grown(0, grown());
    assert!(pool.grant(0, plan(200, 100)));
    pool.grown(0, grown());
    let memory = pool.memory();
    assert_eq!((memory.peak, memory.granted_bytes), (500, 300));
}
