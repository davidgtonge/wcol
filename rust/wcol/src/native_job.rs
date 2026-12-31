//! For WCOL's own crates, and hidden from the docs: programs ask a [`query`](crate::query).
//!
//! A job of rows on the native host (`docs/native-host.md` stage 3): its hints ask for a native
//! plan, so edges between slots move between threads; its graphs run through `run_native`, each
//! step's before the next is planned from its rows or the table it wrote ([`StepTables`]); and
//! its answer is the JSON a caller gets. The bench and the `wcol` command share it. A job
//! whose answer is Parquet files runs its steps here too, and its last graph in
//! [`export`](crate::export).

use std::fs::File;
use std::io::{self, Write};
use std::sync::atomic::AtomicBool;
use std::time::{SystemTime, UNIX_EPOCH};

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, TooLarge, WcolError, WcolResult};
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS;
use wcol_plan::plan::execution_graph::result_json;
use wcol_plan::plan::execution_graph::RootOutputKind;
use wcol_plan::plan::job::{
    Dialect, Job, JobRequest, JobTime, NamedObject, PlannerHints, TableLocation,
};
use wcol_plan::plan::job_plan::{
    plan_next, plan_next_within, JobPlan, JsonGraph, ParquetGraph, PlanRequest, Stage,
};
use wcol_plan::plan::{ExecutionGraph, ExecutionPlan, TaskProgram};

use crate::footer::footer_bytes;
pub use crate::footer::{footer, table_file};
use wcol_host::file_at::{storage_failed, temp_file, write_next};
use wcol_host::run_native::{
    check_budget, room_to_grow, run_until_stopped, Executor, NativeError, NativeRun, SinkOutput,
    Source,
};

/// The stop of a run that nothing ends early.
pub(crate) static NEVER: AtomicBool = AtomicBool::new(false);

/// What a job's graphs, its steps' and its last, run over, on and within.
#[derive(Clone, Copy)]
pub struct Runner<'a> {
    pub sources: &'a [Source<'a>],
    pub executor: Executor,
    /// The bytes each graph runs within, `u64::MAX` for no limit: one whose tasks' floors leave
    /// too little of them is planned again with fewer tasks ([`fewer`]), or refused before it opens.
    pub memory: u64,
    /// The most bytes of rows that a graph leaves in memory, outside those: more are refused
    /// ([`TooLarge`]).
    pub answer: u64,
    /// Once it is set, from any thread, a job ends with an error.
    pub stop: &'a AtomicBool,
}

impl<'a> Runner<'a> {
    /// Without limits, and which nothing stops.
    pub fn new(sources: &'a [Source<'a>], executor: Executor) -> Self {
        Self {
            sources,
            executor,
            memory: u64::MAX,
            answer: u64::MAX,
            stop: &NEVER,
        }
    }

    /// The floors of `job`'s graph beside its memory: none without a limit, nor of a graph with
    /// another fault, which a run of it says.
    pub(crate) fn check(&self, job: &JobPlan) -> Option<Checked> {
        if self.memory == u64::MAX {
            return None;
        }
        let floors = match check_budget(job.exec(), self.executor, self.memory) {
            Ok(floors) | Err(NativeError::OverBudget { floors, .. }) => floors,
            Err(_) => return None,
        };
        Some(Checked {
            tasks: widest_stage(job.exec()),
            floors,
            memory: self.memory,
        })
    }

    /// Run `exec`, a graph of a job whose steps wrote `tables`, each sink writing to `sink` of its
    /// task's id.
    pub(crate) fn run<W: Write + Send>(
        &self,
        exec: &ExecutionPlan,
        tables: &StepTables,
        sink: impl FnMut(u32) -> WcolResult<W>,
    ) -> Result<NativeRun<W>, NativeError> {
        let written = tables.files.iter().map(Source::File);
        let sources: Vec<Source> = self.sources.iter().copied().chain(written).collect();
        run_until_stopped(exec, &sources, self.executor, self.memory, self.stop, sink)
    }

    /// Run `exec`, a step's graph or the one a JSON job ends with, each task's run beside its kind.
    pub fn run_graph(
        &self,
        exec: &ExecutionPlan,
        tables: &mut StepTables,
    ) -> WcolResult<Result<GraphRun, TooLarge>> {
        let ExecutionPlan::Graph(graph) = exec else {
            return Err("a footer answer has no graph".into());
        };
        let mut outs = tables.outs(exec, self.answer)?;
        let run = match self.run(exec, tables, |task| Ok(outs(task))) {
            // An [`Out`] has no other error of its own.
            Err(NativeError::Sink(_)) => return Ok(Err(TooLarge(self.answer))),
            ran => ran?,
        };
        Ok(Ok(GraphRun {
            kinds: (graph.tasks.iter())
                .map(|task| task_kind(&task.program))
                .collect(),
            most_tasks: None,
            run,
        }))
    }
}

/// One graph's run: each task's kind, in plan order, beside what `run_native` measured. A JSON
/// job's root writes into memory, as its answer is decoded whole; a table step's tasks write
/// their files.
pub struct GraphRun {
    pub kinds: Vec<&'static str>,
    /// The most tasks a stage of it but its scans was planned with, where more had no room to open.
    pub most_tasks: Option<u32>,
    pub run: NativeRun<Out>,
}

impl GraphRun {
    /// Take the rows that the graph's one sink, its root, printed. The sink goes with them, so that
    /// the run is not taken for one that printed none.
    fn take_root(&mut self) -> WcolResult<Vec<u8>> {
        match (self.run.sinks.pop(), self.run.sinks.as_slice()) {
            (
                Some(SinkOutput {
                    out: Out::Rows { rows, .. },
                    ..
                }),
                [],
            ) => Ok(rows),
            _ => Err("a graph whose sinks are not its root's rows alone".into()),
        }
    }
}

/// Where a sink writes: rows into memory, `most` bytes of them, for the host to read, or a table
/// step's Parquet into its file. That there are more rows ([`TooLarge`]) is the one error of its
/// own: a file's are the system's.
pub enum Out {
    Rows { rows: Vec<u8>, most: u64 },
    Table(File),
}

impl Write for Out {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Rows { rows, most } => {
                if (rows.len() + buf.len()) as u64 > *most {
                    return Err(io::Error::other(WcolError::from(TooLarge(*most))));
                }
                rows.write(buf)
            }
            Self::Table(file) => write_next(file, buf).map(|()| buf.len()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Rows { .. } => Ok(()),
            Self::Table(file) => file.flush(),
        }
    }
}

/// The tables a job's steps wrote, one temporary file for each object, in the order written:
/// the job's graphs read them after its own sources. They go when the job ends ([`temp_file`]).
#[derive(Default)]
pub struct StepTables {
    files: Vec<File>,
}

impl StepTables {
    /// Where each sink of `exec` writes, by task id: for a table step a new file each, kept
    /// here, else memory, up to `most` bytes.
    fn outs(&mut self, exec: &ExecutionPlan, most: u64) -> WcolResult<impl FnMut(u32) -> Out> {
        let mut files = Vec::new();
        if let Some(graph) = table_graph(exec) {
            for task in graph.sinks() {
                let failed = |err| storage_failed("a step's file", err);
                let file = temp_file().map_err(failed)?;
                files.push((task.id, file.try_clone().map_err(failed)?));
                self.files.push(file);
            }
        }
        Ok(
            move |task| match files.iter().position(|(id, _)| *id == task) {
                Some(at) => Out::Table(files.swap_remove(at).1),
                None => Out::Rows {
                    rows: Vec::new(),
                    most,
                },
            },
        )
    }

    /// The files from `from` on, as the planner reads a table step's: their count, then each
    /// one's size and footer.
    fn footers(&self, from: usize) -> WcolResult<Vec<u8>> {
        let files = &self.files[from..];
        let mut out = (files.len() as u32).to_le_bytes().to_vec();
        for file in files {
            let (size, footer) = footer_bytes(file)?;
            out.extend(size.to_le_bytes());
            out.extend((footer.len() as u32).to_le_bytes());
            out.extend(footer);
        }
        Ok(out)
    }
}

/// `exec`, a step's, if it writes a table: a graph that writes Parquet.
fn table_graph(exec: &ExecutionPlan) -> Option<&ExecutionGraph> {
    match exec {
        ExecutionPlan::Graph(graph) if graph.root_output() == Ok(RootOutputKind::Parquet) => {
            Some(graph)
        }
        ExecutionPlan::Graph(_) | ExecutionPlan::Footer(_) => None,
    }
}

/// A job's answer, as the JSON a caller gets, and the graphs run for it in order: none for an
/// answer from the footer, its steps' before its last. The rows their roots printed are taken
/// from them.
pub struct JobRun {
    pub json: String,
    /// The answer's columns.
    pub columns: Vec<ResultColumn>,
    pub graphs: Vec<GraphRun>,
}

/// A table of a native job: its name, how many files it has, and its columns read as other
/// types. A job's files are listed table by table, in the tables' order.
pub struct NativeTable<'a> {
    pub name: &'a str,
    pub files: usize,
    pub types: Vec<(String, Logical)>,
}

impl<'a> NativeTable<'a> {
    /// Table `name` of one file, its columns as the file types them.
    pub fn one(name: &'a str) -> Self {
        Self {
            name,
            files: 1,
            types: Vec::new(),
        }
    }

    /// The table as a job names it.
    pub(crate) fn source(&self) -> NamedObject {
        NamedObject {
            table: self.name.into(),
            location: TableLocation::Host { files: self.files },
            types: self.types.clone(),
        }
    }
}

/// The job of `sql`'s rows, at most `row_cap` of them, over `tables`, whose names
/// [`check_table_names`](wcol_plan::plan::job::check_table_names) allows. A host that runs each
/// graph within a budget hints it ([`PlannerHints::native`]), so that the graphs' floors are
/// planned to fit. It is of no time yet ([`clock`]).
pub fn json_job(tables: &[NativeTable<'_>], sql: &str, row_cap: u32, hints: PlannerHints) -> Job {
    Job {
        request: JobRequest::Json {
            idempotency_key: None,
            sources: tables.iter().map(NativeTable::source).collect(),
            sql: sql.into(),
            row_cap,
        },
        dialect: Dialect::default(),
        home: Vec::new(),
        now: None,
        hints,
    }
}

/// The time now, for the job a host accepts now: none of a clock set to before the year 1 or
/// after 9999.
pub fn clock() -> Option<JobTime> {
    let now = SystemTime::now();
    let micros = match now.duration_since(UNIX_EPOCH) {
        Ok(since) => i64::try_from(since.as_micros()).ok()?,
        Err(before) => -i64::try_from(before.duration().as_micros()).ok()?,
    };
    JobTime::of_micros(micros)
}

/// Scans for a run on `threads` workers when none are asked for: one a worker, at most the
/// host's input streams a node ([`MAX_STREAM_INPUT_PORTS`]), at least one. Workers above it run
/// the reducers and finalisers.
pub fn default_scans(threads: usize) -> u32 {
    threads.clamp(1, MAX_STREAM_INPUT_PORTS) as u32
}

/// What one more graph is worth where every file is on this machine, in rows sent to a join
/// ([`PlannerHints::graph_rows`]): a few milliseconds. A host with a file elsewhere says nothing: a
/// graph waits for several requests in turn, and with each 100 ms away, steps that spared a join
/// 5 million rows took longer than those would have.
pub const LOCAL_GRAPH_ROWS: u64 = 100_000;

/// A scan of remote files mostly waits for their server, so each worker has several to run. On four
/// cores, with the server 10 ms away, four took 16 to 32% off four of five queries of ten million
/// rows. Eight were 2 to 11% slower than four there, and took 18 to 27% off three of five queries
/// of a server 100 ms away.
const REMOTE_SCANS_PER_WORKER: usize = 4;
/// The least memory for each scan of remote files past one a worker: a page must fit in a scan's
/// share, and ClickBench's URLs have pages of 21 MB.
const REMOTE_SCAN_BYTES: u64 = 64 << 20;

/// As [`default_scans`], of files that are elsewhere, for a run within `memory` bytes.
pub fn remote_scans(threads: usize, memory: u64) -> u32 {
    let most = default_scans(threads.saturating_mul(REMOTE_SCANS_PER_WORKER));
    let fit = u32::try_from(memory / REMOTE_SCAN_BYTES).unwrap_or(u32::MAX);
    most.min(fit).max(default_scans(threads))
}

/// Plan `request`'s job.
pub fn plan(request: &PlanRequest) -> WcolResult<JobPlan> {
    plan_next(request, &[])
}

/// Run `job`, which `request` planned, and print its last graph's rows. A failure keeps its class
/// ([`wcol_host::run_native::NativeError::class`]).
pub fn run_job(on: &Runner, request: &PlanRequest, job: &JobPlan) -> WcolResult<JobRun> {
    Ok(run_job_on(on, request, job, |exec, tables| {
        on.run_graph(exec, tables)
    })??)
}

/// Run `job`, which `request` planned, each of its graphs through `run_graph`, which runs it as `on`
/// does, given the tables its steps wrote so far, and print its last one's rows. Only those are its answer: a step's that
/// are too large are an error.
pub fn run_job_on(
    on: &Runner,
    request: &PlanRequest,
    job: &JobPlan,
    mut run_graph: impl FnMut(&ExecutionPlan, &mut StepTables) -> WcolResult<Result<GraphRun, TooLarge>>,
) -> WcolResult<Result<JobRun, TooLarge>> {
    let Steps {
        mut tables,
        mut graphs,
        last,
        most_tasks,
    } = run_steps(
        job,
        |steps, most_tasks| plan_next_within(request, steps, most_tasks),
        |job| on.check(job),
        &mut run_graph,
    )?;
    let JsonGraph {
        exec,
        columns,
        row_cap,
        ..
    } = last_graph(last.as_ref().unwrap_or(job))?;
    let json = match exec {
        ExecutionPlan::Footer(rows) => rows_json(columns, rows, *row_cap)?,
        ExecutionPlan::Graph(_) => {
            let mut graph = match run_graph(exec, &mut tables)? {
                Ok(graph) => graph,
                Err(too_large) => return Ok(Err(too_large)),
            };
            graph.most_tasks = most_tasks;
            let json = result_json(exec, columns, graph.take_root()?, *row_cap)?;
            graphs.push(graph);
            json
        }
    };
    Ok(Ok(JobRun {
        json,
        columns: columns.to_vec(),
        graphs,
    }))
}

/// `job` as the last graph of a JSON job, whose root gives the answer.
pub(crate) fn last_graph(job: &JobPlan) -> WcolResult<&JsonGraph> {
    match job {
        JobPlan::Json(Stage::Last, graph) => Ok(graph),
        _ => Err("not a JSON job".into()),
    }
}

/// What a job's steps left: the tables they wrote, their graphs, and the job's last graph, `None`
/// where that is the one it was planned with.
pub(crate) struct Steps {
    pub tables: StepTables,
    pub graphs: Vec<GraphRun>,
    pub last: Option<JobPlan>,
    /// The last graph's [`GraphRun::most_tasks`].
    pub most_tasks: Option<u32>,
}

/// Run `job`'s steps, each through `run_graph`, and `plan` after each the job's next graph from
/// the rows they printed and the tables they wrote, until the job's last is planned. Each graph,
/// the last too, is one that `check` finds room for, if one of fewer tasks has it ([`fewer`]).
pub(crate) fn run_steps(
    job: &JobPlan,
    plan: impl Fn(&[&[u8]], Option<u32>) -> WcolResult<JobPlan>,
    check: impl Fn(&JobPlan) -> Option<Checked>,
    mut run_graph: impl FnMut(&ExecutionPlan, &mut StepTables) -> WcolResult<Result<GraphRun, TooLarge>>,
) -> WcolResult<Steps> {
    let mut tables = StepTables::default();
    let mut graphs = Vec::new();
    let mut steps: Vec<Vec<u8>> = Vec::new();
    let mut next = None;
    loop {
        let ran: Vec<&[u8]> = steps.iter().map(Vec::as_slice).collect();
        let planned = next.as_ref().unwrap_or(job);
        let most_tasks = match fewer(planned, &ran, |most| plan(&ran, Some(most)), &check)? {
            Some((smaller, most)) => {
                next = Some(smaller);
                Some(most.max(1))
            }
            None => None,
        };
        let (JobPlan::Json(Stage::Step, JsonGraph { exec, .. })
        | JobPlan::Parquet(Stage::Step, ParquetGraph { exec, .. })) = next.as_ref().unwrap_or(job)
        else {
            return Ok(Steps {
                tables,
                graphs,
                last: next,
                most_tasks,
            });
        };
        let kept = tables.files.len();
        let mut graph = run_graph(exec, &mut tables)?
            .map_err(|too_large| WcolError::from(too_large).context("a subquery"))?;
        graph.most_tasks = most_tasks;
        steps.push(if table_graph(exec).is_some() {
            tables.footers(kept)?
        } else {
            graph.take_root()?
        });
        graphs.push(graph);
        let ran: Vec<&[u8]> = steps.iter().map(Vec::as_slice).collect();
        next = Some(plan(&ran, None)?);
    }
}

/// Where `check` finds that `planned`, the graph after `steps`, has too little room, the same graph
/// as `plan` makes it with fewer tasks, and at last, where its floors do not fit, without the sets
/// its joins imply, which steps gave: the first with room, or the last tried where none has it, and
/// the most tasks it was given. That last still runs if only the room of a sort under a limit is
/// over, and is refused as it was here if not. `None` where `planned` has room, or is all there is.
fn fewer(
    planned: &JobPlan,
    steps: &[&[u8]],
    plan: impl Fn(u32) -> WcolResult<JobPlan>,
    check: impl Fn(&JobPlan) -> Option<Checked>,
) -> WcolResult<Option<(JobPlan, u32)>> {
    // A job's first graph of one task a stage beside its scans cannot shrink, so whether it fits
    // changes nothing here. The check is worth leaving out: it is work of note beside a small
    // query's own.
    let may_test_sets = !steps.is_empty();
    let can_shrink = may_test_sets || widest_stage(planned.exec()) > 1;
    let mut last: Option<(JobPlan, u32)> = None;
    let mut before = None;
    let mut checked = can_shrink.then(|| check(planned)).flatten();
    while let Some(now) = checked.filter(|graph| !graph.has_room()) {
        let most = match fewer_tasks(now, before) {
            Some(most) => most,
            None if now.fits() => return Ok(last),
            None if may_test_sets && last.as_ref().is_none_or(|&(_, most)| most != 0) => 0,
            None => return Ok(last),
        };
        let smaller = match plan(most) {
            Ok(smaller) => smaller,
            // Some queries need more tasks than that.
            Err(why) if why.class() == ErrorClass::Refused => return Ok(last),
            Err(why) => return Err(why),
        };
        checked = check(&smaller);
        // One that fits runs, unless fewer tasks need less.
        if now.fits() && checked.is_some_and(|graph| graph.floors >= now.floors) {
            return Ok(last);
        }
        last = Some((smaller, most));
        before = Some(now);
    }
    Ok(last)
}

/// A graph's floors beside the memory it runs within, and the tasks of its widest stage.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Checked {
    tasks: u32,
    floors: u64,
    memory: u64,
}

impl Checked {
    /// Whether it may run: its floors are what it finds memory for first.
    pub(crate) fn fits(self) -> bool {
        self.floors <= self.memory
    }

    /// Whether it fits, and has room for a task to grow past its floor, as one does for a page of
    /// long texts, which has nowhere to spill ([`room_to_grow`]). One task a stage is all there is.
    fn has_room(self) -> bool {
        let needs = match self.tasks {
            0 | 1 => 0,
            _ => room_to_grow(self.memory),
        };
        self.floors.saturating_add(needs) <= self.memory
    }
}

/// The most tasks to plan a stage with after `graph`, which has too little room: half as many.
/// `None` where it has one, or where having fewer than `before` made the floors no lower, so that
/// it ends.
fn fewer_tasks(graph: Checked, before: Option<Checked>) -> Option<u32> {
    let is_lower = before.is_none_or(|before| graph.floors < before.floors);
    (is_lower && graph.tasks > 1).then_some(graph.tasks / 2)
}

/// The most tasks of one kind that `exec` has, but for its scans.
fn widest_stage(exec: &ExecutionPlan) -> u32 {
    let ExecutionPlan::Graph(graph) = exec else {
        return 0;
    };
    let mut kinds = [0; 3];
    for task in &graph.tasks {
        match task.program {
            TaskProgram::Scan(_) => {}
            TaskProgram::Reducer(_) => kinds[0] += 1,
            TaskProgram::Finaliser(_) => kinds[1] += 1,
            TaskProgram::Join(_) => kinds[2] += 1,
        }
    }
    kinds.into_iter().max().unwrap_or(0)
}

pub fn task_kind(program: &TaskProgram) -> &'static str {
    match program {
        TaskProgram::Scan(_) => "scan",
        TaskProgram::Reducer(_) => "reducer",
        TaskProgram::Finaliser(_) => "finaliser",
        TaskProgram::Join(_) => "join",
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::path::Path;
    use std::sync::Arc;

    use wcol_host::run_native::{Order, Threads};
    use wcol_plan::plan::TableFile;

    use super::*;
    use crate::query::{Limits, Query, Table, Tables};

    /// Half as many tasks each time, while that lowers what they need.
    #[test]
    fn a_refused_graph_is_planned_with_fewer_tasks_while_that_helps() {
        let refused = |tasks, floors| Checked {
            tasks,
            floors,
            memory: 0,
        };
        assert_eq!(fewer_tasks(refused(32, 900), None), Some(16));
        assert_eq!(
            fewer_tasks(refused(16, 500), Some(refused(32, 900))),
            Some(8)
        );
        assert_eq!(fewer_tasks(refused(3, 90), None), Some(1));
        // One task is the fewest.
        assert_eq!(fewer_tasks(refused(1, 80), Some(refused(3, 90))), None);
        // The job fixes how many, or the scans' floors are what is over.
        assert_eq!(fewer_tasks(refused(8, 900), Some(refused(8, 900))), None);
        assert_eq!(fewer_tasks(refused(0, 900), None), None);
    }

    /// The widest graph with an eighth of the memory left past its floors, and never one of more
    /// tasks for less memory. One task a stage needs its floors alone.
    #[test]
    fn a_graph_of_several_tasks_leaves_room_to_grow() {
        // Halved from 8 tasks a stage, each with a floor of 60 beside the others' 40.
        let tasks = |memory: u64| {
            let graph = |tasks: u32| Checked {
                tasks,
                floors: 40 + 60 * u64::from(tasks),
                memory,
            };
            let mut before = None;
            let mut now = graph(8);
            while !now.has_room() {
                let fewer = graph(fewer_tasks(now, before)?);
                before = Some(now);
                now = fewer;
            }
            Some(now.tasks)
        };
        assert_eq!(tasks(99), None);
        assert_eq!(tasks(100), Some(1));
        // The floors of two are 160, which 181 holds without an eighth beside them.
        assert_eq!([160, 181, 182].map(tasks), [1, 1, 2].map(Some));
        // Of four 280, and of eight 520.
        assert_eq!([280, 318, 319].map(tasks), [2, 2, 4].map(Some));
        assert_eq!([520, 593, 594].map(tasks), [4, 4, 8].map(Some));
        assert!((100..700).map(tasks).is_sorted());
    }

    /// A graph that fits is checked once, and one that cannot shrink never: small queries are those.
    #[test]
    fn only_a_graph_that_can_shrink_is_checked() {
        let hits =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
        let tables = Arc::new(Tables::open(vec![Table::new("hits", vec![hits])]).unwrap());
        let checks = |sql: &str| {
            let query = Query::new(Arc::clone(&tables), sql, Limits::new(4, 1 << 30));
            let first = query.planned(Threads::new(4)).unwrap().first.unwrap();
            let checks = Cell::new(0);
            let check = |_: &JobPlan| {
                checks.set(checks.get() + 1);
                None
            };
            let again = fewer(&first, &[], |_| panic!("{sql} is planned again"), check).unwrap();
            assert!(again.is_none());
            checks.get()
        };
        assert_eq!(
            checks("SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0"),
            0
        );
        assert_eq!(
            checks("SELECT RegionID, COUNT(*) FROM hits GROUP BY RegionID"),
            0
        );
        assert_eq!(
            checks("SELECT WatchID, COUNT(*) FROM hits GROUP BY WatchID"),
            1
        );
    }

    /// The step that finds a set groups its values, so that each counts once towards the most a
    /// set may have, but not a key's, which are each another already: those it can stop reading.
    #[test]
    fn a_sets_step_groups_no_values_of_a_key() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let hits = File::open(root.join("data/hits_subset_500k.parquet")).unwrap();
        let groups = |file: &str, column: &str| {
            let small = root.join("tests/fixtures/features").join(file);
            let small = File::open(small).unwrap();
            let tables = [NativeTable::one("hits"), NativeTable::one("small")];
            let sql = format!(
                "SELECT COUNT(*) FROM hits JOIN small ON hits.WatchID = small.{column} \
                 WHERE small.{column} <> 3"
            );
            let hints = PlannerHints {
                graph_rows: Some(LOCAL_GRAPH_ROWS),
                ..PlannerHints::native(None)
            };
            let request = PlanRequest {
                max_nodes: 4,
                batch_rows: 1024,
                job: json_job(&tables, &sql, 10, hints),
                files: [&hits, &small]
                    .map(|file| TableFile::Parquet(footer(file).unwrap()))
                    .into(),
                iceberg: Vec::new(),
                append: None,
                statistics: Vec::new(),
                min_bytes_per_node: None,
                hash_reducers: None,
            };
            let JobPlan::Json(Stage::Step, step) = plan(&request).unwrap() else {
                panic!("no step finds the set of {column}");
            };
            let ExecutionPlan::Graph(graph) = step.exec else {
                panic!("the footer gives the set of {column}");
            };
            graph.tasks.iter().any(|task| match &task.program {
                TaskProgram::Scan(scan) => !scan.output.combines().is_empty(),
                _ => false,
            })
        };
        assert!(!groups("decimals.parquet", "id"));
        // 22 counters in 200 rows, and ids drawn at random, which many rows may share.
        assert!(groups("codec_snappy.parquet", "CounterID"));
        assert!(groups("codec_snappy.parquet", "UserID"));
    }

    /// After a step, whose values its scans may hold, a graph refused with one task a stage is
    /// planned once more, for no set that a join implies.
    #[test]
    fn a_refused_graph_gives_up_its_implied_sets_last() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let [hits, tiny] = [
            "data/hits_subset_500k.parquet",
            "tests/fixtures/features/tiny.parquet",
        ]
        .map(|file| File::open(root.join(file)).unwrap());
        let tables = [NativeTable::one("hits"), NativeTable::one("tiny")];
        let sql = "SELECT COUNT(*) FROM hits JOIN tiny ON RegionID = id WHERE n = 70";
        let hints = PlannerHints {
            graph_rows: Some(LOCAL_GRAPH_ROWS),
            ..PlannerHints::native(None)
        };
        let request = PlanRequest {
            max_nodes: 4,
            batch_rows: 1024,
            job: json_job(&tables, sql, 10, hints),
            files: [&hits, &tiny]
                .map(|file| TableFile::Parquet(footer(file).unwrap()))
                .into(),
            iceberg: Vec::new(),
            append: None,
            statistics: Vec::new(),
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        let sources = [Source::File(&hits), Source::File(&tiny)];
        let on = Runner::new(&sources, Order::Tiers.into());
        let JobPlan::Json(Stage::Step, step) = plan(&request).unwrap() else {
            panic!("no step finds the set");
        };
        let ran = on.run_graph(&step.exec, &mut StepTables::default());
        let given = ran.unwrap().ok().unwrap().take_root().unwrap();
        let steps = [given.as_slice()];
        let tested = plan_next(&request, &steps).unwrap();
        let least = plan_next_within(&request, &steps, Some(0)).unwrap();
        assert_ne!(least.exec(), tested.exec());

        // Room for the graph without the set alone.
        let within = |job: &JobPlan, memory| {
            Some(Checked {
                tasks: widest_stage(job.exec()),
                floors: 1 + u64::from(job.exec() != least.exec()),
                memory,
            })
        };
        let check = |job: &JobPlan| within(job, 1);
        let plan = |most| plan_next_within(&request, &steps, Some(most));
        let (found, most) = fewer(&tested, &steps, plan, check).unwrap().unwrap();
        assert_eq!((found.exec(), most), (least.exec(), 0));

        // Where none fits, the least still goes to run.
        let nothing = |job: &JobPlan| within(job, 0);
        let (found, most) = fewer(&tested, &steps, plan, nothing).unwrap().unwrap();
        assert_eq!((found.exec(), most), (least.exec(), 0));

        // One whose floors fit, but leave no room, stays where fewer tasks need as much.
        let full = |_: &JobPlan| {
            Some(Checked {
                tasks: 8,
                floors: 100,
                memory: 100,
            })
        };
        assert!(fewer(&tested, &steps, plan, full).unwrap().is_none());
    }

    #[test]
    fn remote_files_get_more_scans_where_the_memory_holds_them() {
        assert_eq!(remote_scans(4, 4 << 30), 16);
        assert_eq!(remote_scans(4, 512 << 20), 8);
        // Never fewer than files here get, nor more than a node has inputs.
        assert_eq!(remote_scans(4, 1), 4);
        assert_eq!(remote_scans(1, 96 << 20), 1);
        assert_eq!(remote_scans(192, u64::MAX), 128);
    }
}
