//! What a run reserves from its budget before any task opens (`docs/native-host.md`,
//! section 6): each task's floor, as its kind sums it, and the host's own structures, with each
//! table sized to its share ([`reserve`]). The pool that holds what is reserved, and grants the
//! rest, is [`memory`].

use wcol_exec::tasks::reduce::frame_bytes;
use wcol_exec::tasks::reduce::program::SpillTarget;
use wcol_exec::tasks::{finalise, join, reduce, scan};
use wcol_exec::transport::port_budget::Slots;
use wcol_plan::plan::execution_graph::{ExecutionTask, TaskProgram};

use super::io::Io;
use super::memory::{self, Floor, Pool, ScanFloor, Turns, Unsizable};
use super::wiring::{TaskPorts, Wiring};
use super::{Executor, NativeError, BUDGET_SHARE, RUN_PARTS};

/// What the host holds for a task besides its program, at most: its slot, run state,
/// completion and claim queues, spill directory and share of the I/O submission queue. About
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
        Executor::Threads(threads) => threads.io_places.max(1),
    }
}

/// The growths an executor's tasks may move at once: one a worker, as a growth's old buffer is
/// held only within the step that grows, on the worker that runs it.
fn movers(executor: Executor) -> u64 {
    match executor {
        Executor::Single(_) => 1,
        Executor::Threads(threads) => threads.workers.max(1) as u64,
    }
}

/// Each task's encoded program, its table sized to its share of `budget`
/// ([`memory::size_tables`]), and the pool left once the host's own structures for them and their
/// floors are reserved from `budget`. The host holds both channels of `edges` edges, and
/// `executor`'s I/O submission queue.
///
/// Every table's share comes from the planned floors (section 6): a table's floor counts its
/// opening size, not its share. Each sized table's floor and growth fit its planned floor and
/// its share ([`reduce::share_target`]), so the sized floors fit the budget, and the pool holds
/// every table grown to its share at once, with one move a worker beside them.
pub(super) fn reserve(
    tasks: &[ExecutionTask],
    wiring: &Wiring,
    edges: usize,
    executor: Executor,
    budget: u64,
) -> Result<(Vec<Vec<u8>>, Pool), NativeError> {
    let turns = turns(tasks.iter().map(|task| &task.program));
    let floor_of = |at: usize, program: &TaskProgram| {
        task_floor(program, &wiring.tasks[at], wiring.slots[at], turns)
            .map_err(|error| opened(tasks, at, error))
    };
    let mut floors = tasks
        .iter()
        .enumerate()
        .map(|(at, task)| floor_of(at, &task.program))
        .collect::<Result<Vec<_>, _>>()?;
    let mut programs: Vec<Vec<u8>> = tasks.iter().map(|task| task.program.encode()).collect();
    // A sized program encodes as long as its planned one: only its spill target changes.
    let host = host_bytes(
        programs.iter().map(Vec::capacity),
        edges,
        io_places(executor),
    );
    let reserved = memory::Reserved {
        budget,
        floors: planned(&floors),
        host,
    };
    let sized = sized_tables(tasks, wiring, reserved, movers(executor))?;
    // Only a sized table's program changes: its floor is counted, and it is encoded, again.
    for (at, table) in sized.iter().enumerate() {
        let Some(table) = table else {
            continue;
        };
        let program = with_target(&tasks[at].program, table.target);
        floors[at] = floor_of(at, &program)?;
        let encoded = program.encode();
        debug_assert_eq!(encoded.capacity(), programs[at].capacity());
        programs[at] = encoded;
    }
    Ok((programs, Pool::new(budget, host, floors)?))
}

/// The task at `at` of `tasks` cannot open, for `error`.
fn opened(tasks: &[ExecutionTask], at: usize, error: String) -> NativeError {
    NativeError::Open {
        task: tasks[at].id,
        error: error.into(),
    }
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
    wiring: &Wiring,
    reserved: memory::Reserved,
    movers: u64,
) -> Result<Vec<Option<reduce::SharedTable>>, NativeError> {
    let tables = tasks
        .iter()
        .enumerate()
        .map(|(at, task)| {
            table_config(&task.program, wiring.slots[at]).map_err(|error| opened(tasks, at, error))
        })
        .collect::<Result<Vec<_>, _>>()?;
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
        Unsizable::Table { at, error } => opened(tasks, at, format!("{error:?}")),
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
            matches!(finaliser.input, finalise::FinaliseInput::Rows)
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
/// reducer's that spills, or a merging finaliser's; `None` for any other task.
fn table_config(program: &TaskProgram, slots: Slots) -> Result<Option<reduce::Config>, String> {
    match program {
        TaskProgram::Reducer(reducer) if reducer.spill.is_some() => {
            reduce::config(reducer, BUDGET_SHARE, frame_bytes(slots.output))
                .map(Some)
                .map_err(|e| format!("{e:?}"))
        }
        TaskProgram::Finaliser(finaliser) => match finaliser.input {
            finalise::FinaliseInput::Merge { spill_target, .. } => {
                finalise::config(finaliser, spill_target, BUDGET_SHARE)
                    .map(Some)
                    .map_err(|e| format!("{e:?}"))
            }
            finalise::FinaliseInput::Stream | finalise::FinaliseInput::Rows => Ok(None),
        },
        TaskProgram::Reducer(_) | TaskProgram::Scan(_) | TaskProgram::Join(_) => Ok(None),
    }
}

/// `program` with its table's spill target `target`, a program [`table_config`] gives a table.
fn with_target(program: &TaskProgram, target: u64) -> TaskProgram {
    match program {
        TaskProgram::Reducer(reducer) => {
            TaskProgram::Reducer(reduce::program::HashReducerProgram {
                spill: reducer
                    .spill
                    .map(|(_, partition)| (SpillTarget::Bytes(target), partition)),
                ..reducer.clone()
            })
        }
        TaskProgram::Finaliser(finaliser) => match finaliser.input {
            finalise::FinaliseInput::Merge {
                partition, having, ..
            } => TaskProgram::Finaliser(finalise::FinaliseProgram {
                input: finalise::FinaliseInput::Merge {
                    spill_target: SpillTarget::Bytes(target),
                    partition,
                    having,
                },
                ..finaliser.clone()
            }),
            finalise::FinaliseInput::Stream | finalise::FinaliseInput::Rows => program.clone(),
        },
        TaskProgram::Scan(_) | TaskProgram::Join(_) => program.clone(),
    }
}

/// What the host holds itself (section 6): each task's encoded program, `programs` the bytes of
/// each, and scheduling state, each edge's channels, and the I/O pool's submission queue, a job
/// a place. Every buffer they carry is a task's, counted in its floor: the I/O pool holds no buffer
/// of its own, only the scans' read buffers and the reducers' blocks lent to its jobs.
fn host_bytes(programs: impl Iterator<Item = usize>, edges: usize, places: usize) -> u64 {
    let (count, encoded) = programs.fold((0u64, 0u64), |(count, bytes), program| {
        (count + 1, bytes + program as u64)
    });
    let queue = places * size_of::<(usize, Io)>();
    encoded + count * TASK_HOST_BYTES + edges as u64 * EDGE_HOST_BYTES + queue as u64
}

/// A task's floor, the part of it in its output slots, and a scan's own part, its graph's
/// scans taking `turns` or not.
fn task_floor(
    program: &TaskProgram,
    ports: &TaskPorts,
    slots: Slots,
    turns: Turns,
) -> Result<Floor, String> {
    let bytes = floor(program, ports, slots)? as u64;
    Ok(Floor {
        bytes,
        outputs: (ports.outputs as u64).saturating_mul(slots.output as u64),
        scan: match program {
            TaskProgram::Scan(_) => Some(scan_floor(bytes, turns)),
            TaskProgram::Reducer(_) | TaskProgram::Finaliser(_) | TaskProgram::Join(_) => None,
        },
    })
}

/// A task's floor, its slots included, as its kind sums it: a reducer's opens its table small
/// and asks for each growth (section 6). Each also holds its session's own structures.
fn floor(program: &TaskProgram, ports: &TaskPorts, slots: Slots) -> Result<usize, String> {
    let session = (ports.inputs as usize + ports.outputs as usize) * PORT_BYTES + SESSION_BYTES;
    let kind = match program {
        TaskProgram::Scan(program) => {
            scan::task::task_bytes(program, slots, ports.outputs as usize)
                .map_err(|e| e.to_string())
        }
        TaskProgram::Reducer(program) => {
            reduce::config(program, BUDGET_SHARE, frame_bytes(slots.output))
                .map_err(|e| format!("{e:?}"))
                .and_then(|config| {
                    reduce::task_bytes(&config, slots, RUN_PARTS).map_err(|e| format!("{e:?}"))
                })
        }
        TaskProgram::Finaliser(program) => {
            finalise::task_bytes(program, BUDGET_SHARE, slots, RUN_PARTS)
                .map_err(|e| format!("{e:?}"))
        }
        TaskProgram::Join(program) => {
            join::task_bytes(program, slots, ports.outputs as usize).map_err(|e| e.to_string())
        }
    }?;
    kind.checked_add(session)
        .ok_or_else(|| "the task's floor is larger than memory".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn finaliser(input: finalise::FinaliseInput) -> TaskProgram {
        TaskProgram::Finaliser(finalise::FinaliseProgram {
            producer_count: 1,
            input,
            catalog: Vec::new(),
            group_by: Vec::new(),
            aggregates: Vec::new(),
            computed: Vec::new(),
            steps: Vec::new(),
        })
    }

    /// A graph's scans take turns only when every task moves rows: one task that groups, and
    /// none does.
    #[test]
    fn scans_take_turns_only_in_a_graph_of_rows_alone() {
        let rows = finaliser(finalise::FinaliseInput::Rows);
        let groups = finaliser(finalise::FinaliseInput::Stream);
        assert_eq!(turns([&rows, &rows].into_iter()), Turns::Allowed);
        assert_eq!(turns([&rows, &groups].into_iter()), Turns::Never);
        assert_eq!(turns([&groups].into_iter()), Turns::Never);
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
