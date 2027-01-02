//! What a run reserves from its budget before any task opens (`docs/native-host.md`,
//! section 6): each task's floor, as its kind sums it, and the host's own structures, with each
//! table sized to its share ([`reserve`]). The pool that holds what is reserved, and grants the
//! rest, is [`memory`].

use wcol_data::error::{ErrorClass, WcolError};
use wcol_exec::program::lookup::Lookup;
use wcol_exec::stream_pool::PoolPorts;
use wcol_exec::tasks::reduce::frame_bytes;
use wcol_exec::tasks::reduce::program::{HashReducerProgram, SpillTarget};
use wcol_exec::tasks::{finalise, join, reduce, scan};
use wcol_plan::plan::execution_graph::{ExecutionTask, TaskProgram};

use super::io::Io;
use super::memory::{self, Budget, Floor, Pool, ScanFloor, Turns, Unsizable};
use super::task::Program;
use super::wiring::{Sizes, TaskPorts};
use super::{Executor, NativeError};

/// What the host holds for a task besides its program, at most: its slot, run state,
/// completion and claim queues, spill file and share of the I/O submission queue. About
/// 1 KiB measured.
const TASK_HOST_BYTES: u64 = 2 << 10;
/// What an edge's two bounded channels and their ends take, at most. About 1.5 KiB measured.
const EDGE_HOST_BYTES: u64 = 2 << 10;
/// What a task's session holds itself besides what its kind counts, at most: its decoded
/// program's header, its pool's state, its counters. About 4 KiB measured.
const SESSION_BYTES: usize = 8 << 10;
/// What a session holds for each of its ports besides the port's slot, at most. About 32
/// bytes measured.
const PORT_BYTES: usize = 64;

/// The places in an executor's I/O submission queue: none on one thread, which runs its I/O
/// as it is submitted.
fn io_places(executor: Executor) -> usize {
    match executor {
        Executor::Single(_) => 0,
        Executor::Threads(threads) => threads.places(),
    }
}

/// The growths an executor's tasks may move at once: one a worker, as a growth's old buffer is
/// held only within the step that grows, on the worker that runs it.
fn movers(executor: Executor) -> u64 {
    executor.workers() as u64
}

/// Each task's program, its table sized to its share of `budget`
/// ([`memory::size_tables`]), and the pool left once the host's own structures for them and their
/// floors are reserved from `budget`. The host holds both channels of `edges` edges, and
/// `executor`'s I/O submission queue.
///
/// Every table's share comes from the planned floors (section 6): a table's floor counts its
/// opening size, not its share. Each sized table's floor and growth fit its planned floor and
/// its share ([`reduce::share_target`]), so the sized floors fit the budget, and the pool holds
/// every table grown to its share at once, with one move a worker beside them.
///
/// A graph may have over a hundred reducers alike, and none of its tasks opens before this ends:
/// what is worked out from a task's program is worked out once for those alike ([`alike`]).
pub(super) fn reserve(
    tasks: &[ExecutionTask],
    ports: &[TaskPorts],
    edges: usize,
    executor: Executor,
    budget: u64,
) -> Result<(Vec<Program>, Pool), NativeError> {
    let turns = turns(tasks.iter().map(|task| &task.program));
    let alike = alike(tasks, ports);
    let floor_of = |at: usize, program: &TaskProgram| {
        task_floor(program, ports[at].sizes, turns).map_err(|error| opened(tasks, at, error))
    };
    let planned_floors = once(&alike, |at| floor_of(at, &tasks[at].program))?;
    // The first of those alike made: the others are as long.
    let mut made: Vec<Option<Program>> = (tasks.iter().zip(&alike))
        .map(|(task, alike)| (!alike).then(|| Program::of(&task.program)))
        .collect();
    let lengths = once(&alike, |at| Ok(made[at].as_ref().map_or(0, Program::bytes)))?;
    let host = host_bytes(lengths.iter().copied(), edges, io_places(executor)) + set_bytes(tasks);
    let reserved = memory::Reserved {
        budget,
        floors: planned(&planned_floors),
        host,
    };
    let sized = sized_tables(tasks, ports, &alike, reserved, movers(executor))?;
    // Only a sized table's program changes, so only its floor is counted, and it is encoded, again.
    let mut floors = planned_floors;
    let mut last: Option<TaskProgram> = None;
    let mut programs: Vec<Program> = Vec::with_capacity(tasks.len());
    for (at, task) in tasks.iter().enumerate() {
        let Some(table) = sized[at] else {
            programs.push((made[at].take()).unwrap_or_else(|| Program::of(&task.program)));
            continue;
        };
        let program = match last.take() {
            Some(program) if alike[at] => {
                floors[at] = floors[at - 1];
                of_partition(program, &task.program)
            }
            _ => {
                let program = with_target(&task.program, table.target);
                floors[at] = floor_of(at, &program)?;
                program
            }
        };
        programs.push(Program::of(&program));
        last = Some(program);
    }
    // A sized program encodes as long as its planned one: only its spill target changes.
    debug_assert!(programs.iter().map(Program::bytes).eq(lengths));
    let bytes = budget;
    Ok((programs, Pool::new(Budget { bytes, host }, floors)?))
}

/// [`reserve`], to run the graph: where only the room its merges hold for groups sorted under a
/// limit puts the floors over `budget`, they hold what it has left, and the rest comes by grants.
/// The limit is often a cap on an answer's rows, which few answers fill.
pub(super) fn reserve_to_run(
    tasks: &[ExecutionTask],
    ports: &[TaskPorts],
    edges: usize,
    executor: Executor,
    budget: u64,
) -> Result<(Vec<Program>, Pool), NativeError> {
    match reserve(tasks, ports, edges, executor, budget) {
        Err(NativeError::OverBudget { floors, budget }) => {
            let over = floors.saturating_sub(budget);
            let tasks = with_less_sort_room(tasks, ports, over)?;
            reserve(&tasks, ports, edges, executor, budget)
        }
        reserved => reserved,
    }
}

/// `tasks`, their merges' floors `over` bytes less in all, or as much less as their sorts' room
/// is ([`finalise::sort_room`]).
fn with_less_sort_room(
    tasks: &[ExecutionTask],
    ports: &[TaskPorts],
    mut over: u64,
) -> Result<Vec<ExecutionTask>, NativeError> {
    let mut tasks = tasks.to_vec();
    for at in 0..tasks.len() {
        let TaskProgram::Finaliser(program) = &tasks[at].program else {
            continue;
        };
        let room = finalise::sort_room(program, ports[at].sizes.budget_share)
            .map_err(|error| opened(&tasks, at, error.into()))?;
        let less = room.min(over);
        // A merge into Parquet has none to give: its program stays as planned.
        if less == 0 {
            continue;
        }
        over -= less;
        if let TaskProgram::Finaliser(program) = &mut tasks[at].program {
            if let finalise::FinaliseInput::Merge(merge) = &mut program.input {
                merge.sort_room = finalise::SortRoom::Bytes(room - less);
            }
        }
    }
    Ok(tasks)
}

/// Whether each task is as the one before it but for its partition, which no floor or table's
/// size depends on: a graph's reducers alike stand together.
fn alike(tasks: &[ExecutionTask], ports: &[TaskPorts]) -> Vec<bool> {
    let same = |at: usize| {
        let (last, task) = (&tasks[at - 1].program, &tasks[at].program);
        ports[at - 1].sizes == ports[at].sizes
            && match (last, task) {
                (TaskProgram::Reducer(last), TaskProgram::Reducer(reducer)) => {
                    but_partition(last) == but_partition(reducer)
                }
                _ => last == task,
            }
    };
    (0..tasks.len()).map(|at| at > 0 && same(at)).collect()
}

/// All of `reducer` but its partition.
fn but_partition(reducer: &HashReducerProgram) -> impl PartialEq + use<'_> {
    let HashReducerProgram {
        producer_count,
        catalog,
        group_by,
        aggregates,
        skip,
        fetch,
        cut,
        ties,
        having,
        spill: (target, _partition),
        emit_aggregates,
    } = reducer;
    let read = (producer_count, catalog, group_by, aggregates);
    let kept = (skip, fetch, cut, ties, having);
    (read, kept, target, emit_aggregates)
}

/// `program`, sized for a task alike, for the partition of `task`'s.
fn of_partition(mut program: TaskProgram, task: &TaskProgram) -> TaskProgram {
    if let (TaskProgram::Reducer(program), TaskProgram::Reducer(task)) = (&mut program, task) {
        program.spill.1 = task.spill.1;
    }
    program
}

/// `of` each task's place, worked out once for those `alike` ([`alike`]).
fn once<T: Clone>(
    alike: &[bool],
    mut of: impl FnMut(usize) -> Result<T, NativeError>,
) -> Result<Vec<T>, NativeError> {
    let mut all: Vec<T> = Vec::with_capacity(alike.len());
    for (at, &alike) in alike.iter().enumerate() {
        let value = match all.last() {
            Some(last) if alike => last.clone(),
            _ => of(at)?,
        };
        all.push(value);
    }
    Ok(all)
}

/// The task at `at` of `tasks` cannot open, for `error`.
fn opened(tasks: &[ExecutionTask], at: usize, error: WcolError) -> NativeError {
    NativeError::Open {
        task: tasks[at].id,
        error,
    }
}

/// A table's config that cannot be made or sized, as the reducer's own.
fn config_error(error: reduce::ConfigError) -> WcolError {
    reduce::Unsupported::Config(error).into()
}

/// The planned floors' sum.
fn planned(floors: &[Floor]) -> u64 {
    floors
        .iter()
        .fold(0u64, |sum, floor| sum.saturating_add(floor.bytes))
}

/// Each task's table as planned, if it has one ([`table_config`]), sized to its share of what
/// the budget leaves past what is `reserved` ([`memory::size_tables`]).
fn sized_tables(
    tasks: &[ExecutionTask],
    ports: &[TaskPorts],
    alike: &[bool],
    reserved: memory::Reserved,
    movers: u64,
) -> Result<Vec<Option<reduce::SharedTable>>, NativeError> {
    let tables = once(alike, |at| {
        table_config(&tasks[at].program, ports[at].sizes).map_err(|error| opened(tasks, at, error))
    })?;
    let memory::Reserved {
        budget,
        floors,
        host,
    } = reserved;
    memory::size_tables(&tables, reserved, movers).map_err(|why| match why {
        Unsizable::OverBudget => NativeError::OverBudget {
            floors: floors.saturating_add(host),
            budget,
        },
        Unsizable::Table { at, error } => opened(tasks, at, config_error(error)),
    })
}

/// Whether the scans of a graph of `programs` may take turns for memory ([`Pool::open`]): where
/// every task moves rows and groups none.
fn turns<'a>(mut programs: impl Iterator<Item = &'a TaskProgram>) -> Turns {
    match programs.all(only_rows) {
        true => Turns::Allowed,
        false => Turns::Never,
    }
}

/// Whether `program`'s task moves rows and groups none: a scan, or a finaliser of rows.
fn only_rows(program: &TaskProgram) -> bool {
    match program {
        TaskProgram::Scan(_) => true,
        TaskProgram::Finaliser(finaliser) => {
            matches!(finaliser.input, finalise::FinaliseInput::Rows(_))
        }
        TaskProgram::Reducer(_) | TaskProgram::Join(_) => false,
    }
}

/// What sets apart the floor of a scan of `bytes`, in a graph whose scans take `turns` or not:
/// it may ask for a part of its floor again past it.
fn scan_floor(bytes: u64, turns: Turns) -> ScanFloor {
    ScanFloor {
        asks: bytes / memory::SCAN_ASKS,
        turns,
    }
}

/// The config of the table `program`'s task holds, which the host sizes to a share: a
/// reducer's, or a merging finaliser's; `None` for any other task.
fn table_config(program: &TaskProgram, sizes: Sizes) -> Result<Option<reduce::Config>, WcolError> {
    match program {
        TaskProgram::Reducer(reducer) => reduce::config(
            reducer,
            sizes.budget_share,
            frame_bytes(sizes.ports.slots.output),
        )
        .map(Some)
        .map_err(WcolError::from),
        TaskProgram::Finaliser(finaliser) => match &finaliser.input {
            finalise::FinaliseInput::Merge(merge) => {
                finalise::config(finaliser.producer_count, merge, sizes.budget_share)
                    .map(Some)
                    .map_err(WcolError::from)
            }
            finalise::FinaliseInput::Stream(_) | finalise::FinaliseInput::Rows(_) => Ok(None),
        },
        TaskProgram::Scan(_) | TaskProgram::Join(_) => Ok(None),
    }
}

/// `program` with its table's spill target `target`, a program [`table_config`] gives a table.
fn with_target(program: &TaskProgram, target: u64) -> TaskProgram {
    match program {
        TaskProgram::Reducer(reducer) => TaskProgram::Reducer(HashReducerProgram {
            spill: (SpillTarget::Bytes(target), reducer.spill.1),
            ..reducer.clone()
        }),
        TaskProgram::Finaliser(finaliser) => {
            let mut finaliser = finaliser.clone();
            if let finalise::FinaliseInput::Merge(merge) = &mut finaliser.input {
                merge.spill_target = SpillTarget::Bytes(target);
            }
            TaskProgram::Finaliser(finaliser)
        }
        TaskProgram::Scan(_) | TaskProgram::Join(_) => program.clone(),
    }
}

/// What the host holds itself (section 6): each task's program, `programs` the bytes of each, and
/// scheduling state, each edge's channels, and the I/O pool's submission queue, a job a place. Every
/// buffer they carry is a task's, counted in its floor: the I/O pool holds no buffer of its own,
/// only the scans' read buffers and the reducers' blocks lent to its jobs.
fn host_bytes(programs: impl Iterator<Item = usize>, edges: usize, places: usize) -> u64 {
    let (count, encoded) = programs.fold((0u64, 0u64), |(count, bytes), program| {
        (count + 1, bytes + program as u64)
    });
    let queue = places * size_of::<(usize, Io)>();
    encoded + count * TASK_HOST_BYTES + edges as u64 * EDGE_HOST_BYTES + queue as u64
}

/// What the sets hold that `tasks`' scans and joins test for, and the tables they look rows up in: each once,
/// as those that share one share its words, or the table. So the integers that scans tell others of,
/// a graph's the same ones.
fn set_bytes(tasks: &[ExecutionTask]) -> u64 {
    let tested = tasks.iter().flat_map(|task| match &task.program {
        TaskProgram::Scan(scan) => scan.sets(),
        TaskProgram::Join(join) => join.sets(),
        TaskProgram::Reducer(_) | TaskProgram::Finaliser(_) => Vec::new(),
    });
    let mut sets: Vec<_> = tested.collect();
    sets.sort_unstable_by_key(|set| set.words.as_ptr());
    sets.dedup_by_key(|set| set.words.as_ptr());
    let sets = sets.iter().map(|set| set.bytes() as u64).sum::<u64>();

    let computed = tasks.iter().flat_map(|task| match &task.program {
        TaskProgram::Scan(scan) => &scan.computed[..],
        TaskProgram::Join(join) => &join.computed[..],
        TaskProgram::Reducer(_) | TaskProgram::Finaliser(_) => &[],
    });
    let mut lookups: Vec<_> = computed.filter_map(|column| column.expr.lookup()).collect();
    lookups.sort_unstable_by_key(|lookup| std::ptr::from_ref::<Lookup>(lookup));
    lookups.dedup_by_key(|lookup| std::ptr::from_ref::<Lookup>(lookup));
    let told = tasks.iter().find_map(|task| match &task.program {
        TaskProgram::Scan(scan) => scan.tells(),
        _ => None,
    });
    let told = told.map_or(0, |told| told.integers.bytes() as u64);
    let lookups = lookups.iter().map(|lookup| lookup.bytes() as u64);
    sets + told + lookups.sum::<u64>()
}

/// A task's floor, the part of it in its output slots, and a scan's own part, its graph's
/// scans taking `turns` or not.
fn task_floor(program: &TaskProgram, sizes: Sizes, turns: Turns) -> Result<Floor, WcolError> {
    let bytes = floor(program, sizes)? as u64;
    let PoolPorts { outputs, slots, .. } = sizes.ports;
    Ok(Floor {
        bytes,
        outputs: u64::from(outputs).saturating_mul(slots.output as u64),
        run: match program {
            TaskProgram::Finaliser(program) => finalise::run_bytes(program) as u64,
            TaskProgram::Join(_) => join::RUN_BYTES as u64,
            TaskProgram::Scan(_) | TaskProgram::Reducer(_) => 0,
        },
        scan: match program {
            TaskProgram::Scan(_) => Some(scan_floor(bytes, turns)),
            TaskProgram::Reducer(_) | TaskProgram::Finaliser(_) | TaskProgram::Join(_) => None,
        },
    })
}

/// A task's floor, its slots included, as its kind sums it: a reducer's opens its table small
/// and asks for each growth (section 6). Each also holds its session's own structures. A task
/// that cannot be sized fails with its kind's message and class, as it would opening.
fn floor(program: &TaskProgram, sizes: Sizes) -> Result<usize, WcolError> {
    let Sizes {
        ports: PoolPorts {
            inputs,
            outputs,
            slots,
        },
        budget_share,
        run_parts,
    } = sizes;
    let (inputs, outputs) = (inputs as usize, outputs as usize);
    let session = (inputs + outputs) * PORT_BYTES + SESSION_BYTES;
    let kind = match program {
        TaskProgram::Scan(program) => {
            scan::task::task_bytes(program, slots, outputs).map_err(WcolError::from)
        }
        TaskProgram::Reducer(program) => {
            reduce::config(program, budget_share, frame_bytes(slots.output))
                .map_err(WcolError::from)
                .and_then(|config| {
                    reduce::task_bytes(&config, slots, run_parts).map_err(config_error)
                })
        }
        TaskProgram::Finaliser(program) => {
            finalise::task_bytes(program, budget_share, slots, run_parts).map_err(WcolError::from)
        }
        TaskProgram::Join(program) => {
            join::task_bytes(program, slots, outputs).map_err(WcolError::from)
        }
    }?;
    kind.checked_add(session).ok_or(WcolError::new(
        ErrorClass::Refused,
        "the task's floor is larger than memory",
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use wcol_exec::program::native::NativeHost;
    use wcol_exec::tasks::scan::program::told::{Integers, Told};
    use wcol_exec::tasks::scan::program::{Keep, RowSend, Rows, ScanOutput};
    use wcol_exec::transport::port_budget::Slots;
    use wcol_plan::plan::execution_graph::SlotId;
    use wcol_predicate::{Bits, Literal, Predicate};

    use super::super::tests::scan_of_a_chunk;
    use super::*;

    fn finaliser(input: finalise::FinaliseInput) -> TaskProgram {
        TaskProgram::Finaliser(finalise::FinaliseProgram {
            producer_count: 1,
            input,
            tail: Default::default(),
        })
    }

    fn task(id: u32, program: TaskProgram) -> ExecutionTask {
        ExecutionTask {
            id,
            slot: SlotId::Node(id),
            program,
            request_count: 0,
            fetched_bytes: 0,
            work: None,
        }
    }

    /// A set is held once however many scans test for it, and another is another though it has the
    /// same integers.
    #[test]
    fn a_set_that_scans_share_is_counted_once() {
        let [shared, own] = [(); 2].map(|()| Bits::of([1, 900].into_iter(), 128).unwrap());
        let scan = |id, set: &Bits| {
            let mut program = scan_of_a_chunk(4);
            let TaskProgram::Scan(scan) = &mut program else {
                panic!("a scan");
            };
            scan.filter = vec![Predicate::In {
                column: 0,
                values: vec![Literal::Ints(set.clone())],
                negated: false,
            }];
            task(id, program)
        };
        let tasks = [scan(0, &shared), scan(1, &own), scan(2, &shared)];
        assert_eq!(set_bytes(&tasks[..1]), 120);
        assert_eq!(set_bytes(&tasks), 240);
    }

    /// The integers that scans tell others of are counted once, as they are added to and as they are
    /// tested for, however many scans do either.
    #[test]
    fn the_integers_that_scans_tell_of_are_counted_once() {
        let integers = Arc::new(Integers::within(0, 640));
        let tells = |id| {
            let mut program = scan_of_a_chunk(4);
            let TaskProgram::Scan(scan) = &mut program else {
                panic!("a scan");
            };
            scan.output = ScanOutput::Rows(Rows {
                columns: vec![0],
                keep: Keep::All,
                send: RowSend::Hash {
                    keys: vec![0],
                    partitions: 2,
                    tells: Some(Told {
                        column: 0,
                        integers: Arc::clone(&integers),
                        host: NativeHost::HERE.unwrap(),
                    }),
                },
            });
            task(id, program)
        };
        let tasks = [0, 1].map(tells);
        assert_eq!(set_bytes(&tasks), 2 * 80);
    }

    /// A task whose floor cannot be summed fails the run with the class its kind gives the
    /// failure, not a bug's: a scan the scanner refuses is refused, and a host is told so.
    #[test]
    fn a_floor_that_cannot_be_summed_keeps_its_class() {
        let sizes = |output| {
            Sizes::new(PoolPorts {
                inputs: 0,
                outputs: 1,
                slots: Slots { input: 0, output },
            })
        };
        // One chunk that ends past the 128 TiB of a file the scanner reads.
        let refused = floor(&scan_of_a_chunk(1 << 47), sizes(32 << 10)).unwrap_err();
        let error = NativeError::Open {
            task: 4,
            error: refused,
        };
        assert_eq!(error.class(), wcol_data::error::ErrorClass::Refused);
        assert_eq!(
            error.to_string(),
            "task 4 did not open: the scan task cannot open: scanner: column 0 of row group 0 \
             ends past 128 TiB of its file"
        );
        // A reducer's and a finaliser's are what they are at run time.
        let config = reduce::Unsupported::Config(reduce::ConfigError::TooLarge);
        let past_memory = config_error(reduce::ConfigError::TooLarge);
        assert_eq!(past_memory, config.into());
        assert_eq!(past_memory.class(), ErrorClass::Refused);
        let stream = finaliser(finalise::FinaliseInput::Stream(Default::default()));
        let summed = floor(&stream, sizes(usize::MAX - SESSION_BYTES)).unwrap_err();
        assert_eq!(summed.class(), ErrorClass::Refused);
        assert_eq!(summed.as_str(), "the task's floor is larger than memory");
    }

    /// A graph's scans take turns only when every task moves rows: one task that groups, and
    /// none does.
    #[test]
    fn scans_take_turns_only_in_a_graph_of_rows_alone() {
        let rows = finaliser(finalise::FinaliseInput::Rows(finalise::RowsInput::PLAIN));
        let groups = finaliser(finalise::FinaliseInput::Stream(Default::default()));
        assert_eq!(turns([&rows, &rows].into_iter()), Turns::Allowed);
        assert_eq!(turns([&rows, &groups].into_iter()), Turns::Never);
        assert_eq!(turns([&groups].into_iter()), Turns::Never);
    }

    /// Reducers that differ in their partition alone are alike, and are worked out once; one of
    /// another program or other ports is not, nor is one that stands apart from its like.
    #[test]
    fn only_neighbours_that_differ_in_their_partition_alone_are_alike() {
        let reducer = |partition, skip| {
            let program = TaskProgram::Reducer(HashReducerProgram {
                producer_count: 1,
                catalog: Vec::new(),
                group_by: Vec::new(),
                aggregates: Vec::new(),
                skip,
                fetch: None,
                cut: wcol_aggregate::Cut::None,
                ties: Vec::new(),
                having: None,
                spill: (SpillTarget::HostShare, partition),
                emit_aggregates: None,
            });
            ExecutionTask {
                id: partition,
                slot: SlotId::Node(partition),
                program,
                request_count: 0,
                fetched_bytes: 0,
                work: None,
            }
        };
        let tasks = [(0, 0), (1, 0), (2, 0), (3, 7), (4, 7), (5, 0)]
            .map(|(partition, skip)| reducer(partition, skip));
        let (one, two) = (TaskPorts::new(1, 1, 0), TaskPorts::new(2, 1, 0));
        let like = alike(&tasks, &[one, one, two, two, two, two]);
        assert_eq!(like, [false, true, false, false, true, false]);
        let mut worked_out = Vec::new();
        let first = once(&like, |at| {
            worked_out.push(at);
            Ok(at)
        });
        assert_eq!(first.unwrap(), [0, 0, 2, 3, 3, 5]);
        assert_eq!(worked_out, [0, 2, 3, 5]);
    }

    /// A scan may ask for a part of its floor past it, whether or not it takes turns.
    #[test]
    fn a_scan_asks_for_a_part_of_its_floor() {
        for turns in [Turns::Never, Turns::Allowed] {
            let floor = scan_floor(8 * memory::SCAN_ASKS, turns);
            assert_eq!(floor, ScanFloor { asks: 8, turns });
        }
    }
}
