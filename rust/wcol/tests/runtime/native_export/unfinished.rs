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

/// Export to `out.parquet`, as the `target` it is, in a new folder `name`, `meanwhile` done once the
/// export has begun: the folder, and why the export failed.
fn export_after(
    name: &str,
    target: impl FnOnce(PathBuf) -> Target,
    meanwhile: impl FnOnce(&Path, &Progress),
) -> (Folder, WcolError) {
    let folder = Folder::new(name);
    let path = folder.join("out.parquet");
    let source = File::open(fixture_path(RANGES)).unwrap();
    let target = target(path.clone());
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
        statistics: Vec::new(),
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

/// A name taken while the export runs keeps what took it, and is refused as one taken before.
#[test]
fn a_name_taken_meanwhile_is_kept() {
    let file = |path: &Path| fs::write(path, "another's").unwrap();
    let full = |path: &Path| {
        fs::create_dir(path).unwrap();
        file(&path.join("a"));
    };
    let empty = |path: &Path| fs::create_dir(path).unwrap();
    let kinds = [
        ("file", &file as &dyn Fn(&Path)),
        ("folder", &full),
        ("empty", &empty),
    ];
    let targets: [fn(PathBuf) -> Target; 2] = [Target::File, Target::Folder];
    for (at, target) in targets.into_iter().enumerate() {
        for (kind, take) in kinds {
            let raced = format!("raced-{at}-{kind}");
            let (folder, why) = export_after(&raced, target, |path, _| take(path));
            let path = folder.join("out.parquet");
            let exists = "exists, and an export replaces nothing";
            let exists = format!("{}: {exists}", path.display());
            assert_eq!(why, WcolError::new(ErrorClass::BadInput, exists), "{raced}");
            match kind {
                "file" => assert_eq!(fs::read(path).unwrap(), b"another's", "{raced}"),
                "folder" => assert_eq!(names(&path), ["a"], "{raced}"),
                _ => assert!(names(&path).is_empty(), "{raced}"),
            }
            assert_eq!(folder.names(), ["out.parquet"], "{raced}");
        }
    }
}

/// Where nothing has the name, and the system does not give it, the export may be tried again.
#[cfg(unix)]
#[test]
fn a_name_the_system_does_not_give_is_its_failure() {
    use std::os::unix::fs::PermissionsExt;
    // SAFETY: it only asks who the user is.
    if unsafe { libc::geteuid() } == 0 {
        return; // Who may do all of it.
    }
    let allow = |folder: &Path, mode| {
        fs::set_permissions(folder, fs::Permissions::from_mode(mode)).unwrap();
    };
    for target in [Target::File, Target::Folder] {
        let shut = |path: &Path, _: &Progress| allow(path.parent().unwrap(), 0o555);
        let (folder, why) = export_after("shut", target, shut);
        allow(&folder.0, 0o755);
        assert_eq!(why.class(), ErrorClass::Retryable, "{why}");
        assert!(why.as_str().contains("out.parquet: "), "{why}");
    }
}

/// A thread that ends the process removes an unfinished export's folder, which on Windows takes
/// a while: the export gets no name meanwhile, and no other begins.
#[test]
fn an_export_gets_no_name_once_the_process_is_ending() {
    let ending = WcolError::new(ErrorClass::Retryable, "the process is ending");
    let hidden = |_: &Path, progress: &Progress| {
        let mut there = false;
        assert!(progress.end(|folder| there = folder.is_dir()));
        assert!(there);
    };
    let (folder, why) = export_after("ending", Target::File, hidden);
    assert_eq!(why, ending);
    // What ends the process removes that, and here did not.
    assert_eq!(folder.names().len(), 1);

    let progress = Progress::default();
    assert!(progress.end(|_| panic!("no export has begun")));
    let begun = Unfinished::begin(Target::File(folder.join("out.parquet")), &progress);
    assert_eq!(begun.err(), Some(ending));
    assert_eq!(folder.names().len(), 1);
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

/// An export that was killed leaves its hidden folder, and a later run may have its process id, as
/// in a container: that takes another name, and leaves the folder as it is.
#[test]
fn what_a_killed_export_left_is_kept_and_in_no_ones_way() {
    let folder = Folder::new("killed");
    let left = format!(".out.parquet.wcol-{}", std::process::id());
    fs::create_dir(folder.join(&left)).unwrap();
    let part = folder.join(&left).join("part-00000.parquet");
    fs::write(&part, "another's").unwrap();
    let target = || Target::File(folder.join("out.parquet"));

    let begun = Unfinished::begin(target(), &Progress::default()).unwrap();
    assert_eq!(folder.names().len(), 2);
    drop(begun);
    assert_eq!(folder.names(), std::slice::from_ref(&left));

    let (sql, options) = ("SELECT * FROM t", Options::default());
    let source = fixture_path(RANGES);
    export(&source, sql, target(), &options, threads(), BUDGET).unwrap();
    assert_eq!(folder.names(), [left.clone(), "out.parquet".into()]);
    assert_eq!(fs::read(part).unwrap(), b"another's");

    // Where every run is killed they do not fill the disk: one more is refused, and says why.
    fs::remove_file(folder.join("out.parquet")).unwrap();
    for number in 1..10 {
        fs::create_dir(folder.join(&format!("{left}-{number}"))).unwrap();
    }
    let begun = Unfinished::begin(target(), &Progress::default());
    let refused = begun.err().unwrap();
    assert_eq!(refused.class(), ErrorClass::BadInput);
    let first = folder.join(&left).display().to_string();
    assert!(refused.to_string().contains(&first), "{refused}");
    assert_eq!(folder.names().len(), 10);
}

/// Two threads may end the process, one out of time and one told by a signal: the second waits
/// until the first has removed the folder, as it would else end the process with half of it there.
#[test]
fn a_second_end_waits_until_the_folder_is_removed() {
    let folder = Folder::new("two-ends");
    let progress = Progress::default();
    let begun = Unfinished::begin(Target::Folder(folder.join("out")), &progress).unwrap();
    let (removing, begins) = sync_channel(1);
    let first = progress.clone();
    let first = thread::spawn(move || {
        first.end(|hidden| {
            removing.send(()).unwrap();
            thread::sleep(Duration::from_millis(100));
            fs::remove_dir(hidden).unwrap();
        })
    });
    begins.recv().unwrap();
    assert!(progress.end(|_| panic!("its folder is the first's to remove")));
    assert!(folder.names().is_empty());
    assert!(first.join().unwrap());

    // Its name may be another run's by now.
    let another = folder.join(&format!(".out.wcol-{}", std::process::id()));
    fs::create_dir(&another).unwrap();
    drop(begun);
    assert!(another.is_dir());
}
