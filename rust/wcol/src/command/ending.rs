//! The command's end before its query's: by a signal, or out of time. The process ends, and leaves
//! nothing of an export that is unfinished.

#[cfg(unix)]
use std::io::{PipeReader, Read};
#[cfg(unix)]
use std::os::fd::IntoRawFd;
use std::path::PathBuf;
#[cfg(unix)]
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::mpsc::sync_channel;
use std::thread;
use std::time::Duration;

use wcol_data::error::{ErrorClass, WcolResult};

use super::{exit_code, report};
use crate::export::{Progress, Target, Unfinished, Work};
use wcol_host::file_at::storage_failed;

/// Do `work`, whose export, if it has one, tells `progress`, and which `limit` ends if it is not
/// done by then. If a thread is ending the process this waits for that: what the command then lacks
/// is no failure of its own to tell of.
pub(super) fn within<T>(
    limit: Option<Duration>,
    progress: &Progress,
    work: impl FnOnce() -> T,
) -> WcolResult<T> {
    if let Some(limit) = limit {
        end_after(limit, progress.clone())?;
    }
    let ended = work();
    while !progress.done() {
        thread::park();
    }
    Ok(ended)
}

/// Begin the export to `target`, of which nothing is left if the process is stopped, or out of
/// time ([`within`]): `export` has its folder for them from when it is there.
pub(super) fn begin(target: &Target, export: &Progress) -> WcolResult<Unfinished> {
    #[cfg(unix)]
    let stopped = hold_signals().map_err(|err| storage_failed("handling signals", err))?;
    let to = Unfinished::begin(target.clone(), export)?;
    #[cfg(unix)]
    remove_if_stopped(stopped, export.clone())?;
    Ok(to)
}

/// End the process with an error once `limit` has passed, unless the work that tells `progress` is
/// done, and remove the folder of an export that is unfinished; the system deletes a run's
/// temporary files however it ends. A thread of its own does it, rather than the run being
/// cancelled, so that the limit also holds while a file is opened, its footer read or the query
/// planned, and in a step that never returns.
#[cfg_attr(
    unix,
    expect(unsafe_code, reason = "the OS call that ends the process")
)]
fn end_after(limit: Duration, progress: Progress) -> WcolResult<()> {
    let end = move || {
        thread::sleep(limit);
        match progress.end() {
            Work::Done => return,
            work => remove_unfinished(work),
        }
        report_soon(format!(
            "the query took longer than --timeout {}",
            limit.as_secs()
        ));
        // The limit is one that a query within it would not meet: refused, as one over its
        // memory is.
        let code = exit_code(ErrorClass::Refused).into();
        // At once: `exit` has Node.js close down what its other threads still use.
        // SAFETY: it only ends the process.
        #[cfg(unix)]
        unsafe {
            libc::_exit(code)
        };
        #[cfg(not(unix))]
        std::process::exit(code);
    };
    start("keeps --timeout", end)
}

/// [`report`] `what`, for a process that is ending: it waits a second at most for it to be taken,
/// as a full pipe that nobody reads would hold it for ever.
fn report_soon(what: String) {
    let (told, taken) = sync_channel(1);
    let tell = move || {
        report(what);
        let _ = told.send(());
    };
    // Without a thread to spare it ends saying nothing.
    if thread::Builder::new().spawn(tell).is_ok() {
        let _ = taken.recv_timeout(Duration::from_secs(1));
    }
}

/// Start a thread, which `does` what its failure to start says, and which nothing waits for.
fn start(does: &str, run: impl FnOnce() + Send + 'static) -> WcolResult<()> {
    let started = thread::Builder::new().spawn(run);
    let failed = |why| storage_failed(format!("the thread that {does} did not start"), why);
    started.map(drop).map_err(failed)
}

/// Remove the folder of an export if `work` was one, unfinished, when the process began to end: its
/// tasks still write. It first gets another name, under which they make no file: one made in it as
/// it is removed would keep it there, and the export could end whole with files gone.
fn remove_unfinished(work: Work) {
    let Work::Unfinished(folder) = work else {
        return;
    };
    let mut ending = folder.clone().into_os_string();
    ending.push(".ending");
    // Windows renames no folder that has a file open: there it is removed where it is, which
    // may take more than one try, each after a pause in which a task may close its file. The
    // process ends within a second of them all.
    const TRIES: usize = 100;
    const PAUSE: Duration = Duration::from_millis(10);
    let folder = match std::fs::rename(&folder, &ending) {
        Ok(()) => PathBuf::from(ending),
        Err(_) => folder,
    };
    let removed = || std::fs::remove_dir_all(&folder).is_ok() || !folder.exists();
    let _ = retried(TRIES, PAUSE, removed);
}

/// Whether `done` says so within `tries` tries, `pause` apart: without one a try that fails as
/// the last did only spins.
fn retried(tries: usize, pause: Duration, mut done: impl FnMut() -> bool) -> bool {
    (0..tries).any(|tried| {
        if tried > 0 {
            thread::sleep(pause);
        }
        done()
    })
}

/// The pipe that [`tell`] writes to.
#[cfg(unix)]
static TOLD: AtomicI32 = AtomicI32::new(-1);

/// Handle a signal by writing its number to a pipe, which a handler may do.
#[expect(unsafe_code, reason = "a signal handler writes one byte to a pipe")]
#[cfg(unix)]
extern "C" fn tell(signal: libc::c_int) {
    let number = signal as u8;
    // SAFETY: it reads the one byte of `number`. The pipe is never closed.
    unsafe { libc::write(TOLD.load(Ordering::Acquire), (&raw const number).cast(), 1) };
}

/// Have the signals that stop the process, as Ctrl-C does, tell the pipe this returns instead:
/// what [`remove_if_stopped`] waits for. One the process ignores, as SIGHUP under `nohup`, still
/// stops nothing.
///
/// They have a handler and are not blocked for `sigwait`, because under Node.js they may come to
/// threads that this one did not start.
#[expect(unsafe_code, reason = "the OS calls that set signal handlers")]
#[cfg(unix)]
fn hold_signals() -> std::io::Result<PipeReader> {
    let (stopped, told) = std::io::pipe()?;
    TOLD.store(told.into_raw_fd(), Ordering::Release);
    for signal in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
        // SAFETY: `tell` is a handler of a signal's number, and does only what one may.
        unsafe {
            if libc::signal(signal, libc::SIG_IGN) != libc::SIG_IGN {
                libc::signal(signal, tell as *const () as libc::sighandler_t);
            }
        }
    }
    Ok(stopped)
}

/// Have the first signal that `stopped` tells of remove the folder of `export`, if unfinished, and
/// then stop the process as it would have.
#[expect(
    unsafe_code,
    reason = "the OS calls that restore a signal and raise it"
)]
#[cfg(unix)]
fn remove_if_stopped(mut stopped: PipeReader, export: Progress) -> WcolResult<()> {
    start("waits for a signal", move || {
        let mut signal = [0];
        if stopped.read_exact(&mut signal).is_err() {
            return;
        }
        remove_unfinished(export.end());
        // SAFETY: the signal, no longer handled, ends the process. Were it blocked on this
        // thread, a command that waits for its end would wait for ever: then it ends with the
        // status a shell gives for the signal.
        unsafe {
            libc::signal(signal[0].into(), libc::SIG_DFL);
            libc::raise(signal[0].into());
            libc::_exit(128 + i32::from(signal[0]));
        }
    })
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    #[test]
    fn a_try_that_fails_is_made_again_after_a_pause_and_not_past_the_last() {
        let pause = Duration::from_millis(5);
        let mut tries = 0;
        let started = Instant::now();
        let done = retried(9, pause, || {
            tries += 1;
            tries == 3
        });
        assert!(done);
        assert_eq!(tries, 3);
        assert!(started.elapsed() >= 2 * pause, "{:?}", started.elapsed());

        let mut tries = 0;
        let never = retried(4, Duration::ZERO, || {
            tries += 1;
            false
        });
        assert!(!never);
        assert_eq!(tries, 4);
    }
}
