//! How a heavy query runs beside others without taking the cores from them.
//!
//! On Linux its threads keep to half the cores, at the lowest priority. Priority alone is not
//! enough: a core that runs two threads slows each for the other, whatever their priorities, and
//! cores share caches. On 6 such cores, light queries beside heavy ones took 0.74 s at the median
//! with priority alone and 0.44 s with this; a heavy one alone took 1.0 s, not 0.7. Elsewhere it
//! has a quarter of the workers.

#[cfg(not(target_os = "linux"))]
pub use elsewhere::{run, workers};
#[cfg(target_os = "linux")]
pub use linux::{run, workers};

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::BTreeMap;
    use std::mem::size_of;
    use std::{fs, io, thread};

    /// The highest `nice` value, which is the lowest priority.
    const NICEST: libc::c_int = 19;

    /// Of `all` a query may have, those of one in the background: as its part of the cores.
    pub fn workers(all: usize) -> usize {
        (all / 2).max(1)
    }

    /// `work`, and every thread it starts, in the background.
    pub fn run<T: Send>(work: impl FnOnce() -> T + Send) -> io::Result<T> {
        // In a thread of its own, as one may lower its priority and not raise it again; those it
        // starts have its priority and its cores.
        thread::scope(|scope| {
            let ran = thread::Builder::new().spawn_scoped(scope, || {
                keep_to(&later_half(&cores(&allowed()?)))?;
                // SAFETY: it reads no memory of ours. 0 is the calling thread, not the process.
                if unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, NICEST) } != 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(work())
            })?;
            ran.join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
        })
    }

    /// The processors of the later half of `cores`, none if there is but one. Neighbours are
    /// likely to share a cache, so that the earlier half has its own.
    fn later_half(cores: &[Vec<usize>]) -> Vec<usize> {
        cores[cores.len() - cores.len() / 2..].concat()
    }

    /// `processors` by the core they are of. One whose core the system does not tell is its own.
    fn cores(processors: &[usize]) -> Vec<Vec<usize>> {
        let mut cores: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for &processor in processors {
            let topology = format!("/sys/devices/system/cpu/cpu{processor}/topology");
            let siblings = fs::read_to_string(format!("{topology}/thread_siblings_list"));
            let first = siblings.ok().and_then(|siblings| first_of(&siblings));
            cores
                .entry(first.unwrap_or(processor))
                .or_default()
                .push(processor);
        }
        cores.into_values().collect()
    }

    /// The first of a list as `0,6` or `0-1`.
    fn first_of(list: &str) -> Option<usize> {
        list.trim().split([',', '-']).next()?.parse().ok()
    }

    /// The processors that the calling thread may run on.
    fn allowed() -> io::Result<Vec<usize>> {
        // SAFETY: a set is plain bits, of which none are set, and the call writes within its size.
        let (got, set) = unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            let got = libc::sched_getaffinity(0, size_of::<libc::cpu_set_t>(), &mut set);
            (got, set)
        };
        if got != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: each is within the set.
        let is_set = |&processor: &usize| unsafe { libc::CPU_ISSET(processor, &set) };
        Ok((0..libc::CPU_SETSIZE as usize).filter(is_set).collect())
    }

    /// Keep the calling thread to `processors`, unless there are none.
    fn keep_to(processors: &[usize]) -> io::Result<()> {
        if processors.is_empty() {
            return Ok(());
        }
        // SAFETY: a set is plain bits, each processor is one that [`allowed`] found in such a set,
        // and the call reads within its size.
        let kept = unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            for &processor in processors {
                libc::CPU_SET(processor, &mut set);
            }
            libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set)
        };
        match kept {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }

    #[cfg(test)]
    mod tests {
        use std::thread;

        use super::{allowed, cores, first_of, later_half, run, NICEST};

        fn priority() -> libc::c_int {
            // SAFETY: it reads no memory of ours.
            unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) }
        }

        #[test]
        fn what_it_starts_is_in_the_background_and_its_caller_is_not() {
            let now = || (priority(), allowed().unwrap());
            let before = now();
            let started = run(|| thread::spawn(now).join().unwrap()).unwrap();
            let mut half = later_half(&cores(&before.1));
            if half.is_empty() {
                half.clone_from(&before.1);
            }
            half.sort_unstable();
            assert_eq!(started, (NICEST, half));
            assert_eq!(now(), before);
        }

        #[test]
        fn half_the_cores_are_left_to_others_whole() {
            let pairs = [vec![0, 3], vec![1, 4], vec![2, 5]];
            assert_eq!(later_half(&pairs), [2, 5]);
            assert_eq!(later_half(&pairs[..2]), [1, 4]);
            assert!(later_half(&pairs[..1]).is_empty());
        }

        #[test]
        fn a_core_is_named_by_its_first_processor() {
            assert_eq!(first_of("3,9\n"), Some(3));
            assert_eq!(first_of("2-3\n"), Some(2));
            assert_eq!(first_of("\n"), None);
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
