//! The `wcol` command's `--output`: what it says, and what it leaves when a signal or its time
//! limit ends it.

use super::*;

/// The limit is on the work: once an answer is printed or an export has its name, a message that
/// waits for its reader does not make it a failure.
#[test]
fn a_command_that_is_done_is_not_out_of_time() {
    let folder = Folder::new("done");
    let source = fixture_path(RANGES);
    let query = [source.to_str().unwrap(), "SELECT COUNT(*) AS n FROM hits"];
    for output in [&[][..], &["--output", "out.parquet"]] {
        let (mut read, full) = std::io::pipe().unwrap();
        let mut fill = full.try_clone().unwrap();
        // One write of more than a pipe holds, which waits for the reader to go.
        let filling = std::thread::spawn(move || fill.write_all(&[0; 1 << 20]));
        // That it has begun: no other write then finds room before it ends.
        read.read_exact(&mut [0]).unwrap();
        let args = [&query[..], &["--timeout", "1"], output].concat();
        let mut command = wcol(&args);
        let command = command.current_dir(&folder.0).stderr(full);
        let mut child = command.stdout(Stdio::null()).spawn().unwrap();
        std::thread::sleep(Duration::from_secs(3));
        assert_eq!(child.try_wait().unwrap(), None, "{output:?}: it waits");
        drop(read);
        assert!(filling.join().unwrap().is_err());
        assert_eq!(child.wait().unwrap().code(), Some(0), "{output:?}");
    }
    assert_eq!(folder.names(), ["out.parquet"]);
}

fn wcol(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wcol"));
    command.args(args);
    command
}

fn said(output: &Output) -> (&str, &str) {
    let text = |bytes| std::str::from_utf8(bytes).unwrap();
    (text(&output.stdout), text(&output.stderr))
}

/// The command says what it wrote beside its time, and prints nothing.
#[test]
fn the_command_writes_and_says_what() {
    let folder = Folder::new("command");
    let source = fixture_path(RANGES);
    let source = source.to_str().unwrap();
    let run = |sql: &str, options: &[&str]| {
        let args = [&[source, sql, "--table", "t"], options].concat();
        wcol(&args).current_dir(&folder.0).output().unwrap()
    };
    let output = run("SELECT * FROM t", &["--output", "out.parquet"]);
    let (stdout, stderr) = said(&output);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(stdout, "");
    let bytes = fs::metadata(folder.join("out.parquet")).unwrap().len();
    let wrote = format!(", 6144 rows, {bytes} bytes, 1 file\n");
    assert!(stderr.ends_with(&wrote), "{stderr}");

    let output = run(
        "SELECT s, n % 3 AS third FROM t",
        &["--output", "by", "--partition-by", "third"],
    );
    let (stdout, stderr) = said(&output);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(stdout, "");
    assert_eq!(names(&folder.join("by")), ["third=0", "third=1", "third=2"]);

    for (options, why) in [
        (&["--output", "out.parquet"][..], "exists"),
        (&["--output", "no/out.parquet"], "does not exist"),
        (&["--partition-by", "s"], "--output"),
        (
            &["--output", "one.parquet", "--target-file-bytes", "9"],
            "folder",
        ),
    ] {
        let output = run("SELECT * FROM t", options);
        let (stdout, stderr) = said(&output);
        assert!(!output.status.success(), "{options:?}");
        assert_eq!(stdout, "");
        assert!(stderr.contains(why), "{options:?}: {stderr}");
    }
    assert_eq!(folder.names(), ["by", "out.parquet"]);
}

/// The signals that stop the command.
#[cfg(unix)]
const STOPS: [libc::c_int; 3] = [libc::SIGINT, libc::SIGTERM, libc::SIGHUP];

/// The command, stopped by each of [`STOPS`] even where these tests run with one ignored, as SIGHUP
/// is under `nohup`: a child inherits that.
#[cfg(unix)]
fn stoppable(args: &[&str]) -> Command {
    use std::os::unix::process::CommandExt;
    let mut command = wcol(args);
    let to_default = || {
        for signal in STOPS {
            // SAFETY: it sets no handler.
            if unsafe { libc::signal(signal, libc::SIG_DFL) } == libc::SIG_ERR {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(())
    };
    // SAFETY: between the fork and the command it calls only `signal`, which may be called there.
    unsafe { command.pre_exec(to_default) };
    command
}

/// Send `child` a `signal`, and give its end. One that goes on for a minute is killed, and fails
/// its test.
#[cfg(unix)]
fn stopped(mut child: std::process::Child, signal: libc::c_int) -> Output {
    use std::time::Instant;
    // SAFETY: the child is not waited for yet, so its id is its own.
    unsafe { libc::kill(child.id() as libc::pid_t, signal) };
    let sent = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if sent.elapsed() > Duration::from_secs(60) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("signal {signal} did not stop it");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    child.wait_with_output().unwrap()
}

/// A signal ends the command and what it wrote: one file with its parts, or a folder. The source
/// claims billions of rows, so that no export of it ends before its signal.
#[cfg(unix)]
#[test]
fn a_stopped_command_leaves_nothing() {
    use std::os::unix::process::ExitStatusExt;
    let folder = Folder::new("stopped");
    let source = fixture_path("rows/billions_of_rows.parquet");
    let source = source.to_str().unwrap();
    let sql = "SELECT v, v % 7 AS b FROM t";
    for options in [
        &["--output", "out.parquet"][..],
        &["--output", "out/"],
        &["--output", "out", "--partition-by", "b"],
        &["--output", "out/", "--timeout", "600"],
    ] {
        for signal in STOPS {
            let args = [&[source, sql, "--table", "t"], options].concat();
            let mut child = stoppable(&args).current_dir(&folder.0).spawn().unwrap();
            while folder.names().is_empty() {
                assert!(child.try_wait().unwrap().is_none(), "it ended too soon");
            }
            let ended = stopped(child, signal).status;
            assert_eq!(ended.signal(), Some(signal), "{options:?}: {ended}");
            assert!(
                folder.names().is_empty(),
                "{options:?}: {:?}",
                folder.names()
            );
        }
    }
}

/// So does one stopped as its tasks make files, which they no longer can: it says nothing of
/// that, and the signal is still its end.
#[cfg(unix)]
#[test]
fn a_command_stopped_as_it_makes_files_says_nothing() {
    use std::os::unix::process::ExitStatusExt;
    use std::process::Stdio;
    let folder = Folder::new("stopped-making-files");
    let source = folder.join("source.parquet");
    fs::write(&source, many_rows()).unwrap();
    // 4096 folders, each made as its rows come.
    let sql = "SELECT a, a - a % 1024 AS p FROM t";
    let args = [source.to_str().unwrap(), sql, "--table", "t"];
    let args = [&args[..], &["--output", "out", "--partition-by", "p"]].concat();
    for signal in STOPS {
        let mut child = stoppable(&args);
        child.current_dir(&folder.0).stderr(Stdio::piped());
        let mut child = child.spawn().unwrap();
        let makes_files = || match &folder.names()[..] {
            [hidden, _source] => !names(&folder.join(hidden)).is_empty(),
            _ => false,
        };
        while !makes_files() {
            assert!(child.try_wait().unwrap().is_none(), "it ended too soon");
        }
        let ended = stopped(child, signal);
        assert_eq!(said(&ended), ("", ""));
        assert_eq!(ended.status.signal(), Some(signal), "{}", ended.status);
        assert_eq!(folder.names(), ["source.parquet"]);
    }
}

/// So does its time limit.
#[test]
fn a_command_out_of_time_leaves_nothing() {
    let folder = Folder::new("out-of-time");
    let source = fixture_path("rows/billions_of_rows.parquet");
    let source = source.to_str().unwrap();
    for to in ["out.parquet", "out/"] {
        let args = [source, "SELECT v FROM t", "--table", "t", "--threads", "2"];
        let args = [&args[..], &["--output", to, "--timeout", "1"]].concat();
        let output = wcol(&args).current_dir(&folder.0).output().unwrap();
        assert_eq!(output.status.code(), Some(2));
        let why = "the query took longer than --timeout 1\n";
        assert_eq!(said(&output), ("", why));
        assert!(folder.names().is_empty(), "{:?}", folder.names());
    }
}

/// Under `nohup`, a closed terminal ends neither the command nor what it writes.
#[cfg(unix)]
#[test]
fn an_ignored_signal_stops_nothing() {
    use std::process::Stdio;
    let folder = Folder::new("ignored");
    let source = folder.join("source.parquet");
    fs::write(&source, many_rows()).unwrap();
    let mut child = Command::new("nohup")
        .arg(env!("CARGO_BIN_EXE_wcol"))
        .args([source.to_str().unwrap(), "SELECT a FROM t", "--table", "t"])
        .args(["--output", "out.parquet"])
        .current_dir(&folder.0)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    while folder.names().len() == 1 {
        assert!(child.try_wait().unwrap().is_none(), "it ended too soon");
    }
    // SAFETY: the child is not waited for yet, so its id is its own.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGHUP) };
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", said(&output).1);
    assert_eq!(folder.names(), ["out.parquet", "source.parquet"]);
    let sums = "SELECT COUNT(*) AS c, SUM(a) AS s FROM t";
    assert_eq!(
        read_back(&folder.join("out.parquet"), sums),
        read_back(&source, sums)
    );
}

/// A Parquet file of four million rows, which take a while to export.
#[cfg(unix)]
fn many_rows() -> Vec<u8> {
    use wcol_data::{OwnedColumn, OwnedWcolBatch};
    use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};
    const ROWS: i64 = 1 << 16;
    let column = ParquetSinkColumn {
        name: "a".into(),
        optional: false,
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        field_id: None,
    };
    let config = ParquetEncodeConfig {
        max_row_group_rows: ROWS as usize,
        max_row_groups: 64,
        ..ParquetEncodeConfig::default()
    };
    let mut encode = ParquetEncode::open_typed(vec![column], config).unwrap();
    let mut file = Vec::new();
    for at in 0..64 {
        let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(
            0,
            (at * ROWS..(at + 1) * ROWS).collect(),
            vec![1; ROWS as usize],
        )])
        .unwrap();
        encode.push_rows(&batch).unwrap();
        encode.take_output(&mut file);
    }
    encode.finish_file().unwrap();
    encode.take_output(&mut file);
    file
}
