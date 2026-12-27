//! Exports that get no name: it is taken, the process is ending, or the run fails. None leaves
//! anything behind.

use std::sync::atomic::{AtomicBool, Ordering};

use wcol_host::run_native::NativeError;

use super::*;

/// Nothing is replaced, whatever has the name, and nothing is left where the export could not
/// begin.
#[test]
fn a_name_taken_is_refused() {
    let folder = Folder::new("taken");
    let source = folder.join("source.parquet");
    fs::copy(fixture_path(RANGES), &source).unwrap();
    let before = fs::read(&source).unwrap();
    let refused = |target: Target| {
        let options = Options::default();
        let exported = export(
            &source,
            "SELECT * FROM t",
            target,
            &options,
            threads(),
            BUDGET,
        );
        exported.unwrap_err().to_string()
    };
    // The file it reads too.
    assert!(refused(Target::File(source.clone())).contains("exists"));
    assert!(refused(Target::Folder(source.join(""))).contains("exists"));
    let empty = folder.join("empty");
    fs::create_dir(&empty).unwrap();
    assert!(refused(Target::Folder(empty.clone())).contains("exists"));
    assert!(refused(Target::File(empty.clone())).contains("exists"));
    #[cfg(unix)]
    {
        let link = folder.join("link");
        std::os::unix::fs::symlink(folder.join("nowhere"), &link).unwrap();
        assert!(refused(Target::File(link.clone())).contains("exists"));
        fs::remove_file(link).unwrap();
    }
    let error = refused(Target::File(folder.join("missing").join("out.parquet")));
    assert!(error.contains("does not exist"), "{error}");
    assert_eq!(fs::read(&source).unwrap(), before);
    assert_eq!(folder.names(), ["empty", "source.parquet"]);
}

/// Export to `out.parquet` in a new folder `name`, `meanwhile` done once the export has begun:
/// the folder, and why the export failed.
fn export_after(name: &str, meanwhile: impl FnOnce(&Path, &Progress)) -> (Folder, WcolError) {
    let folder = Folder::new(name);
    let path = folder.join("out.parquet");
    let source = File::open(fixture_path(RANGES)).unwrap();
    let target = Target::File(path.clone());
    let sql = "SELECT * FROM t";
    let hints = PlannerHints::native(None);
    let options = Options::default();
    let job = parquet_job(&[NativeTable::one("t")], sql, &target, &options, hints);
    let request = PlanRequest {
        max_nodes: 3,
        batch_rows: 1024,
        job,
        files: vec![TableFile::Parquet(footer(&source).unwrap())],
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let job = plan(&request).unwrap();
    let progress = Progress::default();
    let to = Unfinished::begin(target, &progress).unwrap();
    meanwhile(&path, &progress);
    let sources = [Source::File(&source)];
    let on = Runner::new(&sources, threads());
    let why = run_export(&on, &request, &job, to).unwrap_err();
    (folder, why)
}

/// A name taken while the export runs keeps what took it.
#[test]
fn a_name_taken_meanwhile_is_kept() {
    let taken = |path: &Path, _: &Progress| fs::write(path, "another's").unwrap();
    let (folder, _) = export_after("raced", taken);
    assert_eq!(fs::read(folder.join("out.parquet")).unwrap(), b"another's");
    assert_eq!(folder.names(), ["out.parquet"]);
}

/// A thread that ends the process removes an unfinished export's folder, which on Windows takes
/// a while: the export gets no name meanwhile, and no other begins.
#[test]
fn an_export_gets_no_name_once_the_process_is_ending() {
    let ending = WcolError::new(ErrorClass::Retryable, "the process is ending");
    let hidden = |_: &Path, progress: &Progress| {
        assert!(matches!(progress.end(), Work::Unfinished(folder) if folder.is_dir()));
    };
    let (folder, why) = export_after("ending", hidden);
    assert_eq!(why, ending);
    assert!(folder.names().is_empty());

    let progress = Progress::default();
    assert_eq!(progress.end(), Work::Running);
    let begun = Unfinished::begin(Target::File(folder.join("out.parquet")), &progress);
    assert_eq!(begun.err(), Some(ending));
    assert!(folder.names().is_empty());
}

/// An export that fails as it runs leaves nothing: here, pages of the source are not what they
/// were, and it has written some rows by then.
#[test]
fn a_failed_export_leaves_nothing() {
    let folder = Folder::new("failed");
    let source = folder.join("source.parquet");
    let mut bytes = fs::read(fixture_path(RANGES)).unwrap();
    let plan = footer(&File::open(fixture_path(RANGES)).unwrap()).unwrap();
    let last = plan.chunks.last().unwrap().pages.start as usize;
    bytes[last..last + 64].fill(0xff);
    fs::write(&source, bytes).unwrap();
    let by = Options {
        partition_by: vec!["s".into()],
        ..Options::default()
    };
    for executor in executors() {
        for (target, options) in [
            (Target::File(folder.join("out.parquet")), Options::default()),
            (Target::Folder(folder.join("out")), Options::default()),
            (Target::Folder(folder.join("out")), by.clone()),
        ] {
            export(
                &source,
                "SELECT * FROM t",
                target,
                &options,
                executor,
                BUDGET,
            )
            .unwrap_err();
            assert_eq!(folder.names(), ["source.parquet"]);
        }
    }
}

/// An export that is stopped while its tasks write their parts leaves nothing.
#[test]
fn a_stopped_export_leaves_nothing() {
    let folder = Folder::new("cancelled");
    let source = hits_subset_path();
    let file = File::open(&source).unwrap();
    // Whether a part has rows in it by now.
    let is_written = |hidden: &Path| {
        let parts = files(hidden);
        parts
            .iter()
            .any(|part| fs::metadata(part).unwrap().len() > 0)
    };
    for target in [
        Target::File(folder.join("out.parquet")),
        Target::Folder(folder.join("out")),
    ] {
        let sql = "SELECT * FROM t";
        let request =
            export_request(&source, &file, sql, &target, &Options::default(), BUDGET).unwrap();
        let job = plan(&request).unwrap();
        let to = Unfinished::begin(target, &Progress::default()).unwrap();
        let hidden = folder.join(&folder.names()[0]);
        let sources = [Source::File(&file)];
        let stop = AtomicBool::new(false);
        let on = Runner {
            stop: &stop,
            ..Runner::new(&sources, threads())
        };
        let ran = std::thread::scope(|scope| {
            let ran = scope.spawn(|| run_export(&on, &request, &job, to));
            while !ran.is_finished() && !is_written(&hidden) {
                std::thread::yield_now();
            }
            stop.store(true, Ordering::Relaxed);
            ran.join().unwrap()
        });
        assert_eq!(ran.unwrap_err(), NativeError::Cancelled.into());
        assert!(folder.names().is_empty());
    }
}
