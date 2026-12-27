//! The `wcol` command, run as a process.

use std::io::Write;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

/// 673 bytes that claim 28 billion rows: 14 row groups that share one run of 2 billion equal
/// dictionary ids.
const BILLIONS_OF_ROWS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/rows/billions_of_rows.parquet"
);

fn wcol(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_wcol"))
        .args(args)
        .output()
        .expect("the command runs")
}

fn timed(sql: &str, timeout: &str) -> Output {
    timed_command(sql, timeout)
        .output()
        .expect("the command runs")
}

fn timed_command(sql: &str, timeout: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wcol"));
    command.args([BILLIONS_OF_ROWS, sql, "--timeout", timeout]);
    command.args(["--threads", "2", "--memory", "268435456"]);
    command
}

#[test]
fn help_and_version_are_answers_and_not_errors() {
    for (flag, starts) in [("--help", "usage: wcol "), ("--version", "wcol ")] {
        let ran = wcol(&[flag]);
        assert!(ran.status.success(), "{flag}");
        assert!(ran.stderr.is_empty(), "{flag}");
        let printed = String::from_utf8_lossy(&ran.stdout);
        assert!(printed.starts_with(starts), "{printed}");
    }
    let nothing_asked = wcol(&[]);
    assert_eq!(nothing_asked.status.code(), Some(1));
    assert!(nothing_asked.stdout.is_empty());
}

#[test]
fn a_query_past_its_time_limit_ends_with_an_error() {
    let started = Instant::now();
    let ran = timed("SELECT SUM(v) FROM hits WHERE v + 1 > 0", "1");
    assert_eq!(ran.status.code(), Some(2));
    assert!(ran.stdout.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&ran.stderr),
        "the query took longer than --timeout 1\n"
    );
    let took = started.elapsed();
    assert!(took >= Duration::from_secs(1), "ended early, at {took:?}");
}

/// Nothing that is said on standard error is waited for, nor missed where nobody reads it.
#[test]
fn a_command_ends_as_it_should_whoever_reads_its_messages() {
    let billions = "SELECT SUM(v) FROM hits WHERE v + 1 > 0";
    let count = "SELECT COUNT(*) FROM hits";
    for (sql, timeout, code) in [
        (billions, "1", 2),
        (count, "600", 0),
        ("SELECT nope FROM hits", "600", 1),
    ] {
        let (_, closed) = std::io::pipe().unwrap();
        let ran = timed_command(sql, timeout).stderr(closed).output();
        assert_eq!(ran.unwrap().status.code(), Some(code), "{sql}");
    }

    let (read, full) = std::io::pipe().unwrap();
    let mut fill = full.try_clone().unwrap();
    // It waits, once the pipe is full, for the reader to go.
    let filling = std::thread::spawn(move || while fill.write_all(&[0; 4096]).is_ok() {});
    let ran = timed_command(billions, "1").stderr(full).output();
    drop(read);
    filling.join().unwrap();
    assert_eq!(ran.unwrap().status.code(), Some(2));
}

/// As `wcol … | head -0` is.
#[test]
fn a_command_whose_answer_nobody_reads_says_nothing() {
    for args in [
        &[BILLIONS_OF_ROWS, "SELECT COUNT(*) FROM hits"][..],
        &["--help"],
    ] {
        let (_, closed) = std::io::pipe().unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_wcol"));
        let command = command.args(args).stdout(closed).stderr(Stdio::piped());
        let ran = command.spawn().unwrap().wait_with_output().unwrap();
        assert_eq!(ran.status.code(), Some(3), "{args:?}");
        assert_eq!(String::from_utf8_lossy(&ran.stderr), "", "{args:?}");
    }
}

#[test]
fn a_folder_is_no_file_to_read() {
    let folder = env!("CARGO_MANIFEST_DIR");
    let ran = wcol(&[folder, "SELECT COUNT(*) FROM hits"]);
    assert_eq!(ran.status.code(), Some(1));
    let why = format!("{folder}: is a directory\n");
    assert_eq!(String::from_utf8_lossy(&ran.stderr), why);
}

#[test]
fn a_query_within_its_time_limit_answers() {
    let ran = timed("SELECT COUNT(*) FROM hits", "600");
    assert!(ran.status.success());
    let answer = String::from_utf8_lossy(&ran.stdout);
    assert!(answer.contains("28000000000"), "{answer}");
}

#[test]
fn a_time_limit_is_a_positive_number_of_seconds() {
    for wrong in ["0", "soon", "-1"] {
        let ran = timed("SELECT COUNT(*) FROM hits", wrong);
        assert_eq!(ran.status.code(), Some(1), "{wrong}");
        assert!(ran.stdout.is_empty(), "{wrong}");
    }
}

/// A script tells the classes of failure apart by the exit code (`docs/command.md`, "Errors").
#[test]
fn the_exit_code_says_whose_the_failure_is() {
    let unknown = wcol(&[BILLIONS_OF_ROWS, "SELECT nope FROM hits"]);
    assert_eq!(unknown.status.code(), Some(1));
    let why = String::from_utf8_lossy(&unknown.stderr);
    assert_eq!(why, "unknown column \"nope\"\n");

    let sql = "SELECT SUM(v) FROM hits WHERE v + 1 > 0";
    let no_room = wcol(&[BILLIONS_OF_ROWS, sql, "--threads", "2", "--memory", "1"]);
    assert_eq!(no_room.status.code(), Some(2));
    let why = String::from_utf8_lossy(&no_room.stderr);
    assert!(why.ends_with("over the host's budget of 1\n"), "{why}");

    // Text no SQL is is the query's fault; SQL that WCOL may only not read is WCOL's limit.
    let no_sql = wcol(&[BILLIONS_OF_ROWS, "SELECT v FROM hits WHERE v = 'x"]);
    assert_eq!(no_sql.status.code(), Some(1));
    let why = String::from_utf8_lossy(&no_sql.stderr);
    assert_eq!(why, "invalid sql: unterminated string literal at 29\n");
    let unread = wcol(&[BILLIONS_OF_ROWS, "SELECT [v] FROM hits"]);
    assert_eq!(unread.status.code(), Some(2));
    let why = String::from_utf8_lossy(&unread.stderr);
    let unsupported = "sql is not supported by the planner: unexpected character at 7\n";
    assert_eq!(why, unsupported);

    for failed in [unknown, no_room, no_sql, unread] {
        assert!(failed.stdout.is_empty());
    }
}

/// What `ran` said of a failure that has `code`: on standard error, and with no answer.
#[cfg(unix)]
fn failed(ran: Output, code: i32) -> String {
    let why = String::from_utf8(ran.stderr).expect("a message is UTF-8, whatever it names");
    assert_eq!(ran.status.code(), Some(code), "{why}");
    assert!(ran.stdout.is_empty());
    why
}

/// A path may be any bytes on Unix. Nothing else that the command is given may.
#[cfg(unix)]
#[test]
fn an_argument_that_is_not_utf8_is_a_files_name_or_refused() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let run = |args: &[&[u8]]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wcol"));
        command.args(args.iter().map(|arg| OsStr::from_bytes(arg)));
        command.output().expect("the command runs")
    };
    let (sql, rows) = (b"SELECT COUNT(*) FROM hits", BILLIONS_OF_ROWS.as_bytes());
    let missing = [
        &[&b"/none/\xff.parquet"[..], sql][..],
        &[b"--source", b"hits=/none/\xff.parquet", sql],
    ];
    for args in missing {
        let why = failed(run(args), 1);
        assert!(why.starts_with("/none/\u{fffd}.parquet: "), "{why}");
    }
    let why = failed(run(&[rows, sql, b"--output", b"/none/\xff.parquet"]), 1);
    let no_folder = "/none/\u{fffd}.parquet: the folder it goes in does not exist\n";
    assert_eq!(why, no_folder);
    for args in [
        &[rows, b"SELECT '\xff'"][..],
        &[rows, sql, b"--table", b"SELECT '\xff'"],
        &[rows, sql, b"--types", b"SELECT '\xff'"],
    ] {
        assert_eq!(failed(run(args), 1), "not UTF-8: SELECT '\u{fffd}'\n");
    }
    assert_eq!(
        failed(run(&[rows, sql, b"--threads", b"\xff"]), 1),
        "--threads needs a number\n"
    );
}

/// macOS has no such file: its file systems take only names of text.
#[cfg(target_os = "linux")]
#[test]
fn a_file_whose_name_is_not_utf8_is_read_and_written() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let folder = Folder::new("bytes");
    let [read, written] = [&b"read\xff.parquet"[..], b"written\xff.parquet"].map(OsStr::from_bytes);
    std::fs::copy(BILLIONS_OF_ROWS, folder.0.join(read)).unwrap();
    let run = |file: &OsStr, more: &[&OsStr]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wcol"));
        command.current_dir(&folder.0).arg(file).args(more);
        command.output().expect("the command runs")
    };
    let counted = [
        OsStr::new("SELECT COUNT(*) AS n FROM hits"),
        OsStr::new("--output"),
        written,
    ];
    let ran = run(read, &counted);
    assert!(ran.status.success(), "{ran:?}");
    let ran = run(written, &[OsStr::new("SELECT n FROM hits")]);
    let answer = String::from_utf8_lossy(&ran.stdout);
    assert!(answer.contains("28000000000"), "{ran:?}");
}

/// A new folder, removed with all it holds when dropped.
#[cfg(unix)]
struct Folder(std::path::PathBuf);

#[cfg(unix)]
impl Folder {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("wcol-command-{}-{name}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn holds(&self) -> usize {
        std::fs::read_dir(&self.0).unwrap().count()
    }
}

#[cfg(unix)]
impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The OS gives no thread a stack of 2^60 bytes, which is one it refuses to start.
#[cfg(unix)]
#[test]
fn a_thread_that_does_not_start_is_a_failure_that_may_pass() {
    let folder = Folder::new("thread");
    let run = |more: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wcol"));
        command.args([BILLIONS_OF_ROWS, "SELECT COUNT(*) FROM hits"]);
        command.args(["--threads", "0"]).args(more);
        command.env("RUST_MIN_STACK", (1u64 << 60).to_string());
        command.current_dir(&folder.0).output().unwrap()
    };
    let why = failed(run(&["--output", "out.parquet"]), 3);
    let signals = "the thread that waits for a signal did not start: ";
    assert!(why.starts_with(signals), "{why}");
    assert_eq!(folder.holds(), 0);
    let why = failed(run(&["--timeout", "600"]), 3);
    let timeout = "the thread that keeps --timeout did not start: ";
    assert!(why.starts_with(timeout), "{why}");
}

/// Too many open files may pass; a file or a folder that the user may not use will not.
#[cfg(unix)]
#[test]
fn a_file_that_does_not_open_says_whose_the_failure_is() {
    use std::fs::{set_permissions, Permissions};
    use std::os::unix::fs::PermissionsExt;
    let sql = "SELECT COUNT(*) FROM hits";
    let files = [BILLIONS_OF_ROWS; 32].join(",");
    let few_open = Command::new("sh")
        .args(["-c", "ulimit -n 16; exec \"$0\" \"$@\""])
        .args([env!("CARGO_BIN_EXE_wcol"), sql])
        .args(["--source", &format!("hits={files}")])
        .output();
    let why = failed(few_open.unwrap(), 3);
    assert!(why.contains("Too many open files"), "{why}");

    // SAFETY: it only asks who the user is.
    if unsafe { libc::geteuid() } == 0 {
        return; // Who may do all of it.
    }
    let folder = Folder::new("denied");
    let mine = folder.0.join("mine.parquet");
    std::fs::copy(BILLIONS_OF_ROWS, &mine).unwrap();
    set_permissions(&mine, Permissions::from_mode(0o000)).unwrap();
    let why = failed(wcol(&[mine.to_str().unwrap(), sql]), 1);
    assert!(why.contains("mine.parquet: Permission denied"), "{why}");
    set_permissions(&folder.0, Permissions::from_mode(0o500)).unwrap();
    let out = folder.0.join("out.parquet");
    let args = [BILLIONS_OF_ROWS, sql, "--output", out.to_str().unwrap()];
    let why = failed(wcol(&args), 1);
    set_permissions(&folder.0, Permissions::from_mode(0o700)).unwrap();
    assert!(why.contains("out.parquet: Permission denied"), "{why}");
}
