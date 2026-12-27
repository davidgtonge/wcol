//! How a thread of Python's waits. It lets go of the GIL, so that others run, and looks for
//! signals every so often: only Python's main thread may handle one, and Ctrl-C is one.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::task::Poll;
use std::thread;
use std::time::Duration;

use pyo3::prelude::*;
use wcol_host::alloc_track;

/// How long a thread waits before it looks for a signal again.
const LOOK: Duration = Duration::from_millis(50);

/// Wait for what `come` gives, which it is to do within the time it is told, or be `Pending`. An
/// error is what a signal's handler raised.
pub fn wait<T: Send>(
    py: Python<'_>,
    mut come: impl FnMut(Duration) -> Poll<T> + Send,
) -> PyResult<T> {
    let looks = handles_signals(py)?;
    loop {
        // Also where nothing is waited for, as a signal may come while the reader is busy.
        py.check_signals()?;
        let come = py.detach(|| loop {
            match come(LOOK) {
                Poll::Ready(come) => return Some(come),
                Poll::Pending if looks => return None,
                Poll::Pending => {}
            }
        });
        if let Some(come) = come {
            return Ok(come);
        }
    }
}

/// Whether this is Python's main thread. Another has nothing to look for, and must not ask for the
/// GIL before what it waits for has come: as the process ends, Python ends a thread that asks,
/// and with it the stack that the thread of [`attend`] still reads.
fn handles_signals(py: Python<'_>) -> PyResult<bool> {
    let threading = py.import("threading")?;
    let main = threading.call_method0("main_thread")?.getattr("ident")?;
    main.eq(threading.call_method0("get_ident")?)
}

/// Wait for `work`, done on a thread of its own, or `None` if it panicked. A signal sets `stop`,
/// which must end it soon.
pub fn attend<T: Send>(
    py: Python<'_>,
    stop: &AtomicBool,
    work: impl FnOnce() -> T + Send,
) -> PyResult<Option<T>> {
    thread::scope(|scope| {
        // Nothing is sent: the thread's end closes the channel, however it ends.
        let (working, ended) = channel::<()>();
        let thread = scope.spawn(move || {
            let _working = working;
            alloc_track::init_thread();
            work()
        });
        let waited = wait(py, move |time| match ended.recv_timeout(time) {
            Err(RecvTimeoutError::Timeout) => Poll::Pending,
            _ => Poll::Ready(()),
        });
        if waited.is_err() {
            stop.store(true, Ordering::Relaxed);
        }
        let done = py.detach(|| thread.join());
        waited.map(|()| done.ok())
    })
}
