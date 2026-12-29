//! Runs that end early: stopped, or failed by a read, a sink, a panic or a thread.

use super::*;

/// A graph that cannot run fails rather than hanging. Here one scan of a hash job is gone, so
/// each reducer, which reads every scan, cannot open with the ports the graph gives it.
#[test]
fn run_native_fails_a_graph_missing_a_producer() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"hashReducers":2}}"#
    );
    let JobPlan::Json(Stage::Last, JsonGraph { mut exec, .. }) = spread_job(&body, &file, 3) else {
        panic!("expected json");
    };
    let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = &mut exec else {
        panic!("expected a graph");
    };
    let gone = tasks.iter().find(|task| task.work.is_some()).unwrap().id;
    tasks.retain(|task| task.id != gone);
    edges.retain(|edge| edge.from != gone);
    let reducers: Vec<u32> = tasks
        .iter()
        .filter(|task| is_reducer(task))
        .map(|task| task.id)
        .collect();
    assert_eq!(reducers.len(), 2);
    for order in executors() {
        match run_native(&exec, &[Source::Memory(&file)], order, u64::MAX, |_| {
            Vec::new()
        }) {
            Err(NativeError::Open { task, error }) => {
                assert!(reducers.contains(&task), "{order:?}: task {task}");
                assert!(error.as_str().contains("input ports"), "{order:?}: {error}");
            }
            other => panic!("{order:?}: {other:?}"),
        }
    }
}

/// A run whose reads fail while others are in flight fails with the read's error, rather than
/// hanging, and drops no buffer an I/O thread still fills: a threaded run's scope joins every
/// thread before a task goes. Here the source is cut short, so reads past its end fail.
#[test]
fn a_run_fails_with_reads_in_flight() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c, SUM(p) AS s FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        json_job(&file, sql, 3, r#","hashReducers":2"#)
    else {
        panic!("expected json");
    };
    let cut = &file[..file.len() / 2];
    for executor in executors() {
        match run_native(&exec, &[Source::Memory(cut)], executor, u64::MAX, |_| {
            Vec::new()
        }) {
            Err(NativeError::Task { error, .. }) => {
                assert!(
                    error.as_str().contains("out of range"),
                    "{executor:?}: {error}"
                );
                assert_eq!(error.class(), ErrorClass::BadInput, "{executor:?}: {error}");
            }
            other => panic!("{executor:?}: {other:?}"),
        }
    }
}

/// Rows past the runner's limit are told apart from a failure, a read's here, which has no limit as
/// it could pass one first.
#[test]
fn rows_past_their_limit_are_no_failure() {
    let file = fixture();
    let request = request(&json_body("SELECT d FROM t", ""), &[&file], 3, BATCH_ROWS).unwrap();
    let job = plan_next(&request, &[]).unwrap();
    let run = |source: &[u8], answer, executor| {
        let sources = [Source::Memory(source)];
        let on = Runner {
            answer,
            ..Runner::new(&sources, executor)
        };
        let ran = run_job_on(&on, &request, &job, |exec, tables| {
            on.run_graph(exec, tables)
        });
        ran.map(|ran| ran.map(drop))
    };
    for executor in executors() {
        assert_eq!(run(&file, u64::MAX, executor), Ok(Ok(())), "{executor:?}");
        let past = Ok(Err(TooLarge(100)));
        assert_eq!(run(&file, 100, executor), past, "{executor:?}");
        let cut = run(&file[..file.len() / 2], u64::MAX, executor).unwrap_err();
        assert_eq!(cut.class(), ErrorClass::BadInput, "{executor:?}: {cut}");
    }
}

/// A sink that its caller cannot make fails the run with the caller's own error, before a task
/// reads.
#[test]
fn a_sink_that_cannot_be_made_fails_its_run() {
    use std::sync::atomic::AtomicBool;
    use wcol_host::run_native::run_until_stopped;
    let file = fixture();
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        json_job(&file, "SELECT COUNT(DISTINCT p) AS u FROM t", 3, "")
    else {
        panic!("expected json");
    };
    let full = || WcolError::new(ErrorClass::Retryable, "no room for a file");
    for executor in executors() {
        let stop = AtomicBool::new(false);
        let sources = [Source::Memory(&[])];
        let sink = |_| Err::<Vec<u8>, _>(full());
        let ran = run_until_stopped(&exec, &sources, executor, u64::MAX, &stop, sink);
        let failed = ran.map(drop).expect_err("a run with no sink");
        assert_eq!(WcolError::from(failed), full(), "{executor:?}");
    }
}

/// A sink whose caller stops the run as a step writes to it, or as its task ends and flushes it.
struct StopsAt<'a> {
    flush: bool,
    stop: &'a std::sync::atomic::AtomicBool,
}

impl std::io::Write for StopsAt<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if !self.flush {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

/// A stop before any task has run, or while one runs, cancels the run. One that comes as the
/// last task is freed finds nothing left to stop, and the answer stands. The sink's task is the
/// last to be freed on one thread; on more, one that fed it may still be ending its last pass,
/// and the stop then cancels the run.
#[test]
fn a_stop_cancels_a_run_until_its_last_task_has_finished() {
    use std::sync::atomic::AtomicBool;
    use wcol_host::run_native::run_until_stopped;
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c, SUM(p) AS s FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        json_job(&file, sql, 3, r#","hashReducers":2"#)
    else {
        panic!("expected json");
    };
    let sources = [Source::Memory(&file)];
    for executor in executors() {
        let side_by_side = matches!(executor, Executor::Threads(threads) if threads.workers > 1);
        for (stopped, flush, cancels, answers) in [
            (true, true, true, false),
            (false, false, true, false),
            (false, true, side_by_side, true),
        ] {
            let stop = AtomicBool::new(stopped);
            let sink = |_| Ok(StopsAt { flush, stop: &stop });
            let ran = run_until_stopped(&exec, &sources, executor, u64::MAX, &stop, sink);
            let case = format!("{executor:?}, stopped: {stopped}, at the flush: {flush}");
            match ran.map(drop) {
                Err(NativeError::Cancelled) => assert!(cancels, "{case}"),
                other => assert!(answers && other.is_ok(), "{case}: {other:?}"),
            }
        }
    }
}

/// A sink on a full disk, which fails its first write, or, `buffered`, only the flush.
#[derive(Clone, Copy, Debug)]
struct FullDisk {
    buffered: bool,
}

impl std::io::Write for FullDisk {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.buffered {
            Ok(bytes.len())
        } else {
            Err(std::io::ErrorKind::StorageFull.into())
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::ErrorKind::StorageFull.into())
    }
}

/// Storage that fails is not the engine's bug: a run whose sink cannot take its output fails as
/// one another attempt may finish, and says why.
#[test]
fn a_sink_on_a_full_disk_fails_a_run_that_may_be_retried() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = json_job(&file, sql, 3, "") else {
        panic!("expected json");
    };
    for executor in executors() {
        for buffered in [false, true] {
            let sink = |_| FullDisk { buffered };
            match run_native(&exec, &[Source::Memory(&file)], executor, u64::MAX, sink) {
                Err(NativeError::Task { error, .. }) => {
                    assert_eq!(
                        error.class(),
                        ErrorClass::Retryable,
                        "{executor:?}: {error}"
                    );
                    assert_eq!(error.as_str(), "sink: no storage space");
                }
                other => panic!("{executor:?}: {other:?}"),
            }
        }
    }
}

/// A sink that fails for a reason of its caller's, as a reader in another language may: at its
/// first write, or, `buffered`, only the flush.
#[derive(Clone)]
struct FailsWith {
    buffered: bool,
    why: WcolError,
}

impl std::io::Write for FailsWith {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match self.buffered {
            true => Ok(bytes.len()),
            false => Err(std::io::Error::other(self.why.clone())),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::Error::other(self.why.clone()))
    }
}

/// What a sink says of its own failure leaves the run as it went in: its class, by which a program
/// decides whether to try again, its source and its words.
#[test]
fn a_sinks_own_error_leaves_the_run_whole() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = json_job(&file, sql, 3, "") else {
        panic!("expected json");
    };
    let classes = [ErrorClass::Refused, ErrorClass::BadInput, ErrorClass::Bug];
    for executor in executors() {
        for (buffered, class) in [false, true]
            .into_iter()
            .flat_map(|b| classes.map(|c| (b, c)))
        {
            let why = WcolError::new(class, "no more of these").of_source(2);
            let failing = FailsWith { buffered, why };
            let sink = |_| failing.clone();
            let ran = run_native(&exec, &[Source::Memory(&file)], executor, u64::MAX, sink);
            let failed = ran.map(drop).expect_err("a sink that fails");
            assert_eq!(WcolError::from(failed), failing.why, "{executor:?}");
        }
    }
}

/// A sink that panics as a step writes to it, or as its task ends and flushes it.
#[derive(Clone, Copy, Debug)]
enum PanicsAt {
    Write,
    Flush,
}

impl std::io::Write for PanicsAt {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match self {
            PanicsAt::Write => panic!("the write gave way"),
            PanicsAt::Flush => Ok(bytes.len()),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            PanicsAt::Write => Ok(()),
            PanicsAt::Flush => panic!("the flush gave way"),
        }
    }
}

/// A run into `sink` fails with `message`, as any task's error does, rather than leaving the
/// other threads waiting on a task that never ends.
fn assert_a_panic_fails_the_run(sink: PanicsAt, message: &str) {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c, SUM(p) AS s FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        json_job(&file, sql, 3, r#","hashReducers":2"#)
    else {
        panic!("expected json");
    };
    for threads in thread_counts() {
        match run_native(&exec, &[Source::Memory(&file)], threads, u64::MAX, |_| sink) {
            Err(NativeError::Task { error, .. }) => {
                assert_eq!(error.as_str(), message, "{threads:?}");
                // WCOL's fault, for which the command exits with 4.
                assert_eq!(error.class(), ErrorClass::Bug, "{threads:?}");
            }
            other => panic!("{threads:?}: {other:?}"),
        }
    }
}

/// A panic in a task's step.
#[test]
fn a_panic_on_a_worker_fails_the_run_with_its_message() {
    assert_a_panic_fails_the_run(PanicsAt::Write, "panicked: the write gave way");
}

/// A panic as a worker ends its task, after its last step.
#[test]
fn a_panic_as_a_task_ends_fails_the_run_with_its_message() {
    assert_a_panic_fails_the_run(PanicsAt::Flush, "panicked: the flush gave way");
}

/// A thread the OS refuses fails the run, rather than leaving those already started waiting for
/// ever: a worker as the run starts, or an I/O thread a worker needs later. Each run is in a
/// child process whose address space has room for some of its threads' stacks, never all: Linux
/// holds a process to that limit, macOS does not.
#[cfg(target_os = "linux")]
#[test]
fn a_thread_the_os_refuses_fails_the_run() {
    const WORKERS: &str = "WCOL_TEST_WORKERS";
    const SCANS: usize = 4;
    if let Ok(workers) = std::env::var(WORKERS) {
        let file = hits_subset();
        let sql = "SELECT COUNT(*) AS c FROM t WHERE AdvEngineID <> 0";
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
            json_job(&file, sql, SCANS as u32, "")
        else {
            panic!("expected json");
        };
        assert_eq!(scan_programs_in(&exec), SCANS);
        // Each scan's first read is still out when the next scan's needs a thread.
        let mut threads = Threads::new(workers.parse().unwrap());
        threads.io_jitter = Some((7, std::time::Duration::from_millis(200)));
        let sources = [Source::Memory(&file)];
        match run_native(&exec, &sources, threads, u64::MAX, |_| Vec::new()) {
            Err(NativeError::Host(why)) => assert!(why.starts_with("start a thread: "), "{why}"),
            other => panic!("{other:?}"),
        }
        return;
    }
    // The test's own thread takes a stack, so of 4 GiB: at 2.5 GiB a stack the run's first thread
    // is refused, at 1 GiB a later one, once others wait. A run's first worker is the calling
    // thread, so with one worker only an I/O thread can be refused; with one a task, a worker is.
    for (stack, workers) in [(5 << 29, 1), (5 << 29, 8), (1 << 30, 1), (1 << 30, 8)] {
        // 4 GiB in KiB. A run that hangs is stopped.
        let limited = "ulimit -v 4194304 && exec timeout 60 \"$0\" --exact \"$1\"";
        let child = std::process::Command::new("sh")
            .args(["-c", limited])
            .arg(std::env::current_exe().unwrap())
            .arg("failures::a_thread_the_os_refuses_fails_the_run")
            .env(WORKERS, workers.to_string())
            .env("RUST_MIN_STACK", (stack as u64).to_string())
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&child.stdout);
        let case = format!("stacks of {stack}, {workers} workers");
        assert!(child.status.success(), "{case}: {}: {said}", child.status);
        // A name that is no test's runs none, and succeeds.
        assert!(said.contains("1 passed"), "{case}: {said}");
    }
}
