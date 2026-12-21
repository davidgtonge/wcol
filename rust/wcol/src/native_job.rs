//! A JSON job on the native host (`docs/native-host.md` stage 3): its body asks for a native
//! plan, so edges between slots move between threads; its graphs run through `run_native`, or
//! across processes through `run_procs`, each step's before the next is planned from its rows
//! or the table it wrote ([`StepTables`]); and its answer is the JSON a caller gets. The bench and the `native_run` and `native_procs` commands share
//! it, and a host that answers many jobs keeps its files' parsed footers in a [`FooterCache`].

use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::{self, Write};
use std::mem::size_of_val;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use serde_json::{json, Map, Value};
use wcol_data::error::WcolResult;
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_exec::transport::stream_pool::MAX_STREAM_INPUT_PORTS;
use wcol_parquet::{plan_footer, Plan};
use wcol_plan::plan::execution_graph::result_json;
use wcol_plan::plan::execution_graph::RootOutputKind;
use wcol_plan::plan::job_plan::{plan_next, JobPlan, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, TaskProgram};

use crate::run_native::{run_native, Executor, NativeRun, SinkOutput, Source};
use crate::run_procs::ProcsRun;

/// One graph's run: each task's kind, in plan order, beside what `run_native` measured. A JSON
/// job's root writes into memory, as its answer is decoded whole; a table step's tasks write
/// their files.
pub struct GraphRun {
    pub kinds: Vec<&'static str>,
    pub run: NativeRun<Out>,
}

/// Where a sink writes: rows into memory, for the host to read, or a table step's Parquet into
/// its file.
pub enum Out {
    Rows(Vec<u8>),
    Table(File),
}

impl Write for Out {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Rows(rows) => rows.write(buf),
            Self::Table(file) => file.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Rows(_) => Ok(()),
            Self::Table(file) => file.flush(),
        }
    }
}

/// The tables a job's steps wrote, one temporary file for each object, in the order written:
/// the job's graphs read them after its own sources. Their directory goes when the job ends,
/// failed or not.
pub struct StepTables {
    dir: PathBuf,
    files: Vec<File>,
}

impl StepTables {
    fn new() -> Self {
        // Names differ between the jobs of a process, which tests run at once.
        static JOBS: AtomicU64 = AtomicU64::new(0);
        let job = JOBS.fetch_add(1, Ordering::Relaxed);
        let name = format!("wcol-native-steps-{}-{job}", std::process::id());
        Self {
            dir: std::env::temp_dir().join(name),
            files: Vec::new(),
        }
    }

    /// The tables' files as sources, after the job's own.
    fn sources(&self) -> impl Iterator<Item = Source<'_>> {
        self.files.iter().map(Source::File)
    }

    /// Where each sink of `exec` writes, by task id: for a table step a new file each, kept
    /// here, else memory.
    fn outs(&mut self, exec: &ExecutionPlan) -> WcolResult<impl FnMut(u32) -> Out> {
        let mut files = Vec::new();
        if writes_table(exec) {
            let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
                unreachable!("a table step is a graph");
            };
            fs::create_dir_all(&self.dir).map_err(|err| err.to_string())?;
            let sinks = tasks
                .iter()
                .filter(|task| edges.iter().all(|edge| edge.from != task.id));
            for task in sinks {
                let path = self.dir.join(format!("{}.parquet", self.files.len()));
                let mut options = File::options();
                options.create_new(true).read(true).append(true);
                let file = options.open(&path).map_err(|err| err.to_string())?;
                files.push((task.id, file.try_clone().map_err(|err| err.to_string())?));
                self.files.push(file);
            }
        }
        Ok(
            move |task| match files.iter().position(|(id, _)| *id == task) {
                Some(at) => Out::Table(files.swap_remove(at).1),
                None => Out::Rows(Vec::new()),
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

impl Drop for StepTables {
    /// Best effort, and none made for a job of no table: the job's own error, if it failed, is
    /// the one to report.
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// Whether `exec` is a table step's graph: one that writes Parquet in a JSON job.
pub fn writes_table(exec: &ExecutionPlan) -> bool {
    let parquet = RootOutputKind::Parquet;
    matches!(exec, ExecutionPlan::Graph { root_output, .. } if *root_output == parquet)
}

/// A job's answer, as the JSON a caller gets, and the graphs run for it in order: none for an
/// answer from the footer, its steps' before its last.
pub struct JobRun<G = GraphRun> {
    pub json: String,
    pub graphs: Vec<G>,
}

/// A graph's run, on one process or across several: what a JSON job reads its answer from.
pub trait RanGraph {
    /// The rows a graph's one sink, its root, printed.
    fn root(&self) -> WcolResult<&[u8]>;
}

impl RanGraph for GraphRun {
    fn root(&self) -> WcolResult<&[u8]> {
        match self.run.sinks.as_slice() {
            [SinkOutput {
                out: Out::Rows(rows),
                ..
            }] => Ok(rows),
            sinks => Err(format!("{} sinks where the root's rows are one", sinks.len()).into()),
        }
    }
}

impl RanGraph for ProcsRun {
    fn root(&self) -> WcolResult<&[u8]> {
        match self.sinks.as_slice() {
            [root] => Ok(&root.out),
            sinks => Err(format!("{} sinks where the root is one", sinks.len()).into()),
        }
    }
}

/// The body of a JSON job of `sql` over one Parquet `table`, of at most `row_cap` rows, planned
/// for the native host, with planner `hints` (`hashReducers`, `targetGroupBytes`, ...). A host
/// that runs each graph within `memory` bytes (none: no limit) plans its graphs' floors to fit
/// it (`memoryBytes`), and sizes its reducers' tables to it when it opens each graph.
pub fn json_body(
    table: &str,
    sql: &str,
    row_cap: u32,
    memory: Option<u64>,
    hints: &Map<String, Value>,
) -> String {
    let mut body = hints.clone();
    body.extend(memory.map(|bytes| ("memoryBytes".into(), json!(bytes))));
    body.extend([
        ("host".into(), json!("native")),
        (
            "sources".into(),
            json!({ table: {"key": format!("http://x/{table}.parquet")} }),
        ),
        ("sql".into(), json!(sql)),
        (
            "output".into(),
            json!({"format": "json", "rowCap": row_cap}),
        ),
    ]);
    Value::Object(body).to_string()
}

/// A Parquet file's footer, read from its tail and parsed: its length and magic, then the
/// footer itself.
pub fn footer(file: &File) -> Result<Arc<Plan>, String> {
    let (n, bytes) = footer_bytes(file)?;
    let plan = plan_footer(&bytes, n).map_err(|err| format!("{err:?}"))?;
    Ok(Arc::new(plan))
}

/// A Parquet file's size and footer bytes, read from its tail.
fn footer_bytes(file: &File) -> Result<(u64, Vec<u8>), String> {
    let read =
        |buf: &mut [u8], offset: u64| file.read_exact_at(buf, offset).map_err(|e| e.to_string());
    let n = file.metadata().map_err(|err| err.to_string())?.len();
    let mut tail = [0u8; 8];
    if n < 12 {
        return Err("not a Parquet file".into());
    }
    read(&mut tail, n - 8)?;
    if &tail[4..] != b"PAR1" {
        return Err("not a Parquet file".into());
    }
    let len = u32::from_le_bytes(tail[..4].try_into().expect("4 bytes"));
    let start = n
        .checked_sub(8 + u64::from(len))
        .ok_or("footer longer than the file")?;
    let mut bytes = vec![0; len as usize];
    read(&mut bytes, start)?;
    Ok((n, bytes))
}

/// The bytes of parsed footers a long-lived host keeps: full hits' 2.4 MB footer, of 23,730
/// column chunks, parses to 3.3 MiB, so this holds 19 such files, or thousands of small ones.
pub const FOOTER_CACHE_BYTES: u64 = 64 << 20;

/// The parsed footers a long-lived host keeps between its jobs, so that a warm job neither
/// reads nor parses its files' footers; planning, which depends on the query, still runs for
/// each. The host session owns it and hands it to each job. A host resource: derived from the
/// files alone, it holds nothing of any job.
///
/// Each footer is kept for one version of its file (`FileKey`), so a changed file misses and
/// is read again, and its newer footer replaces the older. At most `max_bytes` of parsed
/// footers are held, by `plan_bytes`: past that the oldest go first, and a footer larger than
/// all of it is not kept.
pub struct FooterCache {
    max_bytes: u64,
    kept: VecDeque<(FileKey, u64, Arc<Plan>)>,
}

/// A file's version as its open handle sees it. A write changes its size or modification time,
/// and its change time even when the modification time is set back; a file renamed over the
/// path is another inode. The path is not part of it: the handle is what the scans read.
#[derive(Clone, Copy, PartialEq, Eq)]
struct FileKey {
    device: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl FileKey {
    fn of(file: &File) -> Result<Self, String> {
        let m = file.metadata().map_err(|err| err.to_string())?;
        Ok(Self {
            device: m.dev(),
            inode: m.ino(),
            size: m.size(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        })
    }
}

impl FooterCache {
    pub fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes,
            kept: VecDeque::new(),
        }
    }

    /// `file`'s footer: the one kept for its current version, else read, parsed and kept. The
    /// version is taken before the read: a file that changes while its footer is read leaves
    /// the newer footer under the older version, which no later lookup can match.
    pub fn footer(&mut self, file: &File) -> Result<Arc<Plan>, String> {
        let key = FileKey::of(file)?;
        if let Some(plan) = self.get(key) {
            return Ok(plan);
        }
        let plan = footer(file)?;
        self.keep(key, &plan);
        Ok(plan)
    }

    fn get(&self, key: FileKey) -> Option<Arc<Plan>> {
        let (_, _, plan) = self.kept.iter().find(|(kept, ..)| *kept == key)?;
        Some(Arc::clone(plan))
    }

    /// Keep `plan` as `key`'s footer, in place of its file's older one, dropping the oldest
    /// others until it fits.
    fn keep(&mut self, key: FileKey, plan: &Arc<Plan>) {
        let file = (key.device, key.inode);
        self.kept
            .retain(|(kept, ..)| (kept.device, kept.inode) != file);
        let bytes = plan_bytes(plan);
        if bytes > self.max_bytes {
            return;
        }
        while self.kept.iter().map(|(_, held, _)| held).sum::<u64>() + bytes > self.max_bytes {
            self.kept.pop_front();
        }
        self.kept.push_back((key, bytes, Arc::clone(plan)));
    }
}

/// The heap a parsed footer holds, near enough to bound the cache by: its column chunks, row
/// groups, leaves and each leaf's statistic bounds.
fn plan_bytes(plan: &Plan) -> u64 {
    let bounds = |bounds: &[Option<Vec<u8>>]| -> usize {
        let bytes: usize = bounds.iter().flatten().map(Vec::len).sum();
        size_of_val(bounds) + bytes
    };
    let names: usize = plan.leaves.iter().map(|leaf| leaf.name.len()).sum();
    let bytes = size_of_val(plan.chunks.as_slice())
        + size_of_val(plan.row_groups.as_slice())
        + size_of_val(plan.leaves.as_slice())
        + names
        + bounds(&plan.min_bytes)
        + bounds(&plan.max_bytes);
    bytes as u64
}

/// Scans for a run on `threads` workers when none are asked for: one a worker, at most the
/// host's input streams a node ([`MAX_STREAM_INPUT_PORTS`]), at least one. Workers above it run
/// the reducers and finalisers.
pub fn default_scans(threads: usize) -> u32 {
    threads.clamp(1, MAX_STREAM_INPUT_PORTS) as u32
}

/// Plan `request`'s job.
pub fn plan(request: &PlanRequest<'_>) -> WcolResult<JobPlan> {
    plan_next(request, &[])
}

/// Run `job`, which `request` planned, over `sources` on `executor`, each graph within `budget`
/// (none: no limit), and refused before it opens if its tasks' floors exceed it. A failure
/// keeps its class ([`crate::run_native::NativeError::class`]).
pub fn run_job(
    sources: &[Source],
    request: &PlanRequest<'_>,
    job: &JobPlan,
    executor: Executor,
    budget: Option<u64>,
) -> WcolResult<JobRun> {
    run_job_on(request, job, |exec, tables| {
        run_graph(sources, exec, executor, budget, tables)
    })
}

/// Run `job`, which `request` planned, each of its graphs through `run_graph`, given the tables
/// its steps wrote so far: each step, and the graph [`plan_next`] plans from the rows it
/// printed or the table it wrote, until the job's last.
pub fn run_job_on<G: RanGraph>(
    request: &PlanRequest<'_>,
    job: &JobPlan,
    mut run_graph: impl FnMut(&ExecutionPlan, &mut StepTables) -> WcolResult<G>,
) -> WcolResult<JobRun<G>> {
    let mut tables = StepTables::new();
    let mut graphs = Vec::new();
    let mut steps: Vec<Vec<u8>> = Vec::new();
    let mut next = None;
    loop {
        match next.as_ref().unwrap_or(job) {
            JobPlan::StepJson { exec, .. } => {
                let kept = tables.files.len();
                let graph = run_graph(exec, &mut tables)?;
                steps.push(if writes_table(exec) {
                    tables.footers(kept)?
                } else {
                    graph.root()?.to_vec()
                });
                graphs.push(graph);
            }
            JobPlan::Json {
                exec: ExecutionPlan::Footer(rows),
                columns,
                row_cap,
                ..
            } => {
                let json = rows_json(columns, rows, *row_cap)?;
                return Ok(JobRun { json, graphs });
            }
            JobPlan::Json {
                exec,
                columns,
                row_cap,
                ..
            } => {
                let graph = run_graph(exec, &mut tables)?;
                let json = result_json(exec, columns, graph.root()?, *row_cap)?;
                graphs.push(graph);
                return Ok(JobRun { json, graphs });
            }
            JobPlan::Parquet { .. } | JobPlan::StepParquet { .. } | JobPlan::CreateModel { .. } => {
                return Err("not a JSON job".into())
            }
        }
        let ran: Vec<&[u8]> = steps.iter().map(Vec::as_slice).collect();
        next = Some(plan_next(request, &ran)?);
    }
}

fn run_graph(
    sources: &[Source],
    exec: &ExecutionPlan,
    executor: Executor,
    budget: Option<u64>,
    tables: &mut StepTables,
) -> WcolResult<GraphRun> {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Err("a footer answer has no graph".into());
    };
    let budget = budget.unwrap_or(u64::MAX);
    let outs = tables.outs(exec)?;
    let sources: Vec<Source> = sources.iter().copied().chain(tables.sources()).collect();
    let run = run_native(exec, &sources, executor, budget, outs)?;
    Ok(GraphRun {
        kinds: tasks.iter().map(|task| task_kind(&task.program)).collect(),
        run,
    })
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
    use std::fs::{self, File, OpenOptions};
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::Arc;

    use super::{plan_bytes, FooterCache, FOOTER_CACHE_BYTES};

    fn fixture(name: &str) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures")
            .join(name)
    }

    /// A copy of fixture `name` at a path of the test's own, which it may change.
    fn copy(name: &str, test: &str) -> PathBuf {
        let id = std::process::id();
        let path = std::env::temp_dir().join(format!("wcol-footer-cache-{id}-{test}.parquet"));
        fs::copy(fixture(name), &path).unwrap();
        path
    }

    fn footer(cache: &mut FooterCache, path: &PathBuf) -> Arc<wcol_parquet::Plan> {
        cache.footer(&File::open(path).unwrap()).unwrap()
    }

    #[test]
    fn a_warm_lookup_shares_the_footer_kept_for_the_file() {
        let path = copy("flat.parquet", "warm");
        let mut cache = FooterCache::new(FOOTER_CACHE_BYTES);
        let first = footer(&mut cache, &path);
        assert!(Arc::ptr_eq(&first, &footer(&mut cache, &path)));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_file_written_again_misses_even_at_its_old_size_and_time() {
        let path = copy("flat.parquet", "written");
        let mut cache = FooterCache::new(FOOTER_CACHE_BYTES);
        let first = footer(&mut cache, &path);
        let bytes = fs::read(&path).unwrap();
        let modified = fs::metadata(&path).unwrap().modified().unwrap();
        let mut file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all(&bytes).unwrap();
        file.set_modified(modified).unwrap();
        let now = fs::metadata(&path).unwrap();
        assert_eq!(
            (now.len(), now.modified().unwrap()),
            (bytes.len() as u64, modified)
        );
        let again = footer(&mut cache, &path);
        assert!(!Arc::ptr_eq(&first, &again));
        assert_eq!(
            cache.kept.len(),
            1,
            "a file's newer footer replaces its older one"
        );
        // Another file's bytes at the same path: its footer, not the one kept before.
        fs::write(
            &path,
            fs::read(fixture("legacy_encodings.parquet")).unwrap(),
        )
        .unwrap();
        assert_ne!(footer(&mut cache, &path).leaves, first.leaves);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn the_oldest_footers_go_first_and_none_is_kept_past_the_cap() {
        let (a, b) = (
            copy("flat.parquet", "a"),
            copy("legacy_encodings.parquet", "b"),
        );
        let mut none = FooterCache::new(0);
        let first = footer(&mut none, &a);
        assert!(!Arc::ptr_eq(&first, &footer(&mut none, &a)));
        // Room for either footer alone, not both.
        let sizes = [&a, &b].map(|path| plan_bytes(&footer(&mut none, path)));
        let mut one = FooterCache::new(sizes[0].max(sizes[1]));
        let first = footer(&mut one, &a);
        let second = footer(&mut one, &b);
        assert!(Arc::ptr_eq(&second, &footer(&mut one, &b)));
        assert!(!Arc::ptr_eq(&first, &footer(&mut one, &a)));
        fs::remove_file(a).unwrap();
        fs::remove_file(b).unwrap();
    }
}
