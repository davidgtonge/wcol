//! How a heavy query runs beside others without taking the cores from them.
//!
//! On Linux its threads have the lowest priority: it takes every core that nobody else wants, and
//! gives them up at once. Beside heavy queries on 6 cores, light ones then waited no longer than
//! when each heavy one had a single worker, and a heavy one alone was as fast as any. Elsewhere it
//! has a quarter of the workers, whether or not others run.

#[cfg(not(target_os = "linux"))]
pub use elsewhere::{run, workers};
#[cfg(target_os = "linux")]
pub use linux::{run, workers};

#[cfg(target_os = "linux")]
mod linux {
    use std::io;
    use std::thread;

    /// The highest `nice` value, which is the lowest priority.
    const NICEST: libc::c_int = 19;

    /// Of `all` a query may have, those of one in the background.
    pub fn workers(all: usize) -> usize {
        all
    }

    /// `work`, and every thread it starts, in the background.
    pub fn run<T: Send>(work: impl FnOnce() -> T + Send) -> io::Result<T> {
        // In a thread of its own, as one may lower its priority and not raise it again; those it
        // starts have its priority.
        thread::scope(|scope| {
            let ran = scope.spawn(|| {
                // SAFETY: it reads no memory of ours. 0 is the calling thread, not the process.
                if unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, NICEST) } != 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(work())
            });
            ran.join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
        })
    }

    #[cfg(test)]
    mod tests {
        use std::thread;

        use super::{run, NICEST};

        fn priority() -> libc::c_int {
            // SAFETY: it reads no memory of ours.
            unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) }
        }

        #[test]
        fn what_it_starts_is_in_the_background_and_its_caller_is_not() {
            let before = priority();
            let started = run(|| thread::spawn(priority).join().unwrap());
            assert_eq!(started.unwrap(), NICEST);
            assert_eq!(priority(), before);
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod elsewhere {
    use std::io;

    /// Of `all` a query may have, those of one in the background.
    pub fn workers(all: usize) -> usize {
        (all / 4).max(1)
    }

    /// `work`, whose [`workers`] are what holds it back.
    pub fn run<T>(work: impl FnOnce() -> T) -> io::Result<T> {
        Ok(work())
    }
}
