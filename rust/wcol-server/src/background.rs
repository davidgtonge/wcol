//! How a heavy query runs beside others without taking the cores from them.
//!
//! On Linux its threads have the lowest priority, and keep to half the cores while a short query
//! runs. Priority alone is not enough: a core that runs two threads slows each for the other,
//! whatever their priorities, and cores share caches. On 6 such cores, light queries beside heavy
//! ones took 0.74 s at the median with priority alone and 0.44 s with this. While no short query
//! runs, heavy ones have all the cores. Linux takes a thread off a core it may no longer have at
//! once, whatever it is at, so that a short query need not wait for the cores. Elsewhere a heavy
//! query has a quarter of the workers.

#[cfg(not(target_os = "linux"))]
pub use elsewhere::Cores;
#[cfg(target_os = "linux")]
pub use linux::Cores;

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::{BTreeMap, BTreeSet};
    use std::mem::size_of;
    use std::sync::{Mutex, MutexGuard, PoisonError};
    use std::{fs, io, thread};

    /// The highest `nice` value, which is the lowest priority.
    const NICEST: libc::c_int = 19;
    /// The name of a server's heavy queries' threads. Each has it from the one that started it: one
    /// that was given its own would keep its cores beside a short query.
    const NAME: &str = "heavy";

    /// The processors that heavy queries have.
    pub struct Cores {
        /// Of each thread of them: one that a thread starts has its name.
        name: &'static str,
        all: Vec<usize>,
        /// Those of the later half of the cores, `all` if there is but one.
        half: Vec<usize>,
        running: Mutex<Running>,
    }

    #[derive(Default)]
    struct Running {
        short: usize,
        heavy: usize,
    }

    /// A short query that runs until this is dropped.
    pub struct Short<'a>(&'a Cores);

    /// A heavy one.
    struct Heavy<'a>(&'a Cores);

    impl Cores {
        /// Those that the calling thread may run on.
        pub fn new() -> io::Result<Self> {
            Self::named(NAME)
        }

        fn named(name: &'static str) -> io::Result<Self> {
            let all = allowed()?;
            let half = match later_half(&cores(&all)) {
                half if half.is_empty() => all.clone(),
                half => half,
            };
            Ok(Self {
                name,
                all,
                half,
                running: Mutex::default(),
            })
        }

        /// A short query begins: heavy ones have left half the cores to it when this returns.
        pub fn short(&self) -> Short<'_> {
            let mut running = self.lock();
            running.short += 1;
            if running.short == 1 && running.heavy > 0 {
                told(keep_named(self.name, &self.half));
            }
            Short(self)
        }

        /// `work`, a heavy query, and every thread it starts, in the background. It is given the
        /// workers it has, of `workers` that a short one would have: all.
        pub fn run<T: Send>(
            &self,
            workers: usize,
            work: impl FnOnce(usize) -> T + Send,
        ) -> io::Result<T> {
            // Counted here, as the lock is not for a thread of the lowest priority: a short query would
            // wait for it.
            let _heavy = self.heavy();
            // In a thread of its own, as one may lower its priority and not raise it again; those it
            // starts have its name, its priority and its cores.
            thread::scope(|scope| {
                let named = thread::Builder::new().name(self.name.into());
                let ran = named.spawn_scoped(scope, || {
                    self.leave_to_others()?;
                    Ok(work(workers))
                })?;
                ran.join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            })
        }

        /// A heavy query begins.
        fn heavy(&self) -> Heavy<'_> {
            self.lock().heavy += 1;
            Heavy(self)
        }

        /// Give the calling thread the cores and the priority of a heavy query: both under the lock, as
        /// it is found by its priority when heavy ones are moved, and that last, as it then holds the
        /// lock for no longer than it takes to let it go.
        fn leave_to_others(&self) -> io::Result<()> {
            let running = self.lock();
            told(keep(0, self.lent(&running)));
            // SAFETY: it reads no memory of ours. 0 is the calling thread, not the process.
            match unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, NICEST) } {
                0 => Ok(()),
                _ => Err(io::Error::last_os_error()),
            }
        }

        /// What heavy queries have beside those that are `running`.
        fn lent(&self, running: &Running) -> &[usize] {
            match running.short {
                0 => &self.all,
                _ => &self.half,
            }
        }

        fn lock(&self) -> MutexGuard<'_, Running> {
            self.running.lock().unwrap_or_else(PoisonError::into_inner)
        }
    }

    impl Drop for Short<'_> {
        fn drop(&mut self) {
            let mut running = self.0.lock();
            running.short -= 1;
            if running.short == 0 && running.heavy > 0 {
                told(keep_named(self.0.name, &self.0.all));
            }
        }
    }

    impl Drop for Heavy<'_> {
        fn drop(&mut self) {
            self.0.lock().heavy -= 1;
        }
    }

    /// Say on standard error if heavy queries did not get other cores, as when the container's have
    /// changed since the start and none of them is left. Queries are then slower, and none is wrong.
    fn told(moved: io::Result<()>) {
        if let Err(why) = moved {
            eprintln!("moving heavy queries to other cores: {why}");
        }
    }

    /// Keep every thread of this process called `name` to `processors`. One that starts meanwhile
    /// may have its starter's old ones, so it is looked again until none is new. Rarely one is missed:
    /// it has copied the old ones, and is not listed yet. It keeps them until heavy queries are moved
    /// again.
    fn keep_named(name: &str, processors: &[usize]) -> io::Result<()> {
        let mut kept = BTreeSet::new();
        loop {
            let before = kept.len();
            for thread in fs::read_dir("/proc/self/task")? {
                let thread = thread?;
                let Some(id) = thread.file_name().to_str().and_then(|id| id.parse().ok()) else {
                    continue;
                };
                // SAFETY: it reads no memory of ours.
                let priority = unsafe { libc::getpriority(libc::PRIO_PROCESS, id) };
                // A server has many more threads, and asking their names takes ten times as long.
                if priority != NICEST || kept.contains(&id) {
                    continue;
                }
                // One that has ended has no name, and no processors to keep to.
                let is_named = fs::read_to_string(thread.path().join("comm"))
                    .is_ok_and(|read| read.trim_end() == name);
                if is_named {
                    match keep(id.cast_signed(), processors) {
                        Err(why) if why.raw_os_error() != Some(libc::ESRCH) => return Err(why),
                        _ => kept.insert(id),
                    };
                }
            }
            if kept.len() == before {
                return Ok(());
            }
        }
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

    /// Keep thread `id`, 0 the calling one, to `processors`.
    fn keep(id: libc::pid_t, processors: &[usize]) -> io::Result<()> {
        // SAFETY: a set is plain bits, each processor is one that [`allowed`] found in such a set,
        // and the call reads within its size.
        let kept = unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            for &processor in processors {
                libc::CPU_SET(processor, &mut set);
            }
            libc::sched_setaffinity(id, size_of::<libc::cpu_set_t>(), &set)
        };
        match kept {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::mpsc::channel;
        use std::thread;

        use super::{allowed, first_of, later_half, Cores, NICEST};

        fn priority() -> libc::c_int {
            // SAFETY: it reads no memory of ours.
            unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) }
        }

        fn now() -> (libc::c_int, Vec<usize>) {
            (priority(), allowed().unwrap())
        }

        /// Of a thread that a heavy query has started, and that only waits.
        #[test]
        fn a_heavy_query_has_all_the_cores_until_a_short_one_runs() {
            let cores = Cores::named("heavy-test").unwrap();
            let sorted = |processors: &[usize]| {
                let mut sorted = processors.to_vec();
                sorted.sort_unstable();
                (NICEST, sorted)
            };
            let (all, half) = (sorted(&cores.all), sorted(&cores.half));
            let before = now();
            let (ask, asked) = channel();
            let (tell, told) = channel();
            thread::scope(|scope| {
                let heavy = || {
                    let waits = move || asked.iter().for_each(|()| tell.send(now()).unwrap());
                    thread::spawn(waits).join().unwrap();
                };
                scope.spawn(|| cores.run(1, |_| heavy()).unwrap());
                let heavy_has = || {
                    ask.send(()).unwrap();
                    told.recv().unwrap()
                };
                assert_eq!(heavy_has(), all);
                let (first, second) = (cores.short(), cores.short());
                assert_eq!(heavy_has(), half);
                drop(first);
                assert_eq!(heavy_has(), half);
                // One that comes now has no more.
                assert_eq!(cores.run(1, |_| now()).unwrap(), half);
                drop(second);
                assert_eq!(heavy_has(), all);
                assert_eq!(now(), before);
                drop(ask);
            });
        }

        /// As when a container gets other processors while the server runs.
        #[test]
        fn a_heavy_query_runs_when_its_cores_are_gone() {
            let mut cores = Cores::named("gone-test").unwrap();
            // The last that a set has room for, which no machine of ours has.
            cores.half = vec![1023];
            let _short = cores.short();
            let (priority, processors) = cores.run(1, |_| now()).unwrap();
            assert_eq!(priority, NICEST);
            assert_eq!(processors, allowed().unwrap());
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

    /// The cores that heavy queries have: their fewer workers are what holds them back.
    pub struct Cores;

    /// A short query that runs.
    pub struct Short;

    /// So that its end can be said as on Linux.
    impl Drop for Short {
        fn drop(&mut self) {}
    }

    impl Cores {
        #[expect(clippy::unnecessary_wraps, reason = "on Linux it may fail")]
        pub fn new() -> io::Result<Self> {
            Ok(Self)
        }

        pub fn short(&self) -> Short {
            Short
        }

        /// `work`, a heavy query that may have `workers`, given a quarter of them.
        #[expect(clippy::unnecessary_wraps, reason = "on Linux it may fail")]
        pub fn run<T>(&self, workers: usize, work: impl FnOnce(usize) -> T) -> io::Result<T> {
            Ok(work((workers / 4).max(1)))
        }
    }
}
