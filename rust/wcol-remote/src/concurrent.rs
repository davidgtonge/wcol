//! One function over many inputs, on a bounded number of threads.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

use wcol_data::error::WcolResult;

use crate::stop;

/// `of` each of `items`, in their order, at most `at_once` at a time. After one fails no other is
/// started, and the failure of the earliest item that failed is returned. All of them [`stop`] when
/// the calling thread's work does.
pub fn map<T: Sync, R: Send>(
    items: &[T],
    at_once: usize,
    of: impl Fn(&T) -> WcolResult<R> + Sync,
) -> WcolResult<Vec<R>> {
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let work = || {
        let mut done = Vec::new();
        while !failed.load(Ordering::Relaxed) {
            let at = next.fetch_add(1, Ordering::Relaxed);
            let Some(item) = items.get(at) else { break };
            let result = of(item);
            failed.fetch_or(result.is_err(), Ordering::Relaxed);
            done.push((at, result));
        }
        done
    };
    let flag = stop::flag();
    let mut done = thread::scope(|scope| {
        // The calling thread is one of them.
        let others: Vec<_> = (1..at_once.min(items.len()))
            .map(|_| scope.spawn(|| stop::under(flag.clone(), work)))
            .collect();
        let mut done = work();
        for other in others {
            match other.join() {
                Ok(more) => done.extend(more),
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
        done
    });
    done.sort_unstable_by_key(|(at, _)| *at);
    done.into_iter().map(|(_, result)| result).collect()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::map;

    #[test]
    fn keeps_the_order_and_the_bound() {
        let (now, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let items: Vec<u64> = (0..40).collect();
        let doubled = map(&items, 4, |item| {
            most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(item % 3));
            now.fetch_sub(1, Ordering::SeqCst);
            Ok(item * 2)
        });
        assert_eq!(doubled.unwrap(), (0..40).map(|i| i * 2).collect::<Vec<_>>());
        assert!(most.load(Ordering::SeqCst) <= 4);
        let none: &[u64] = &[];
        assert!(map(none, 4, |item| Ok(*item)).unwrap().is_empty());
    }

    #[test]
    fn stops_at_a_failure() {
        let ran = AtomicUsize::new(0);
        let failed = map(&[1, 2, 3], 1, |item| {
            ran.fetch_add(1, Ordering::SeqCst);
            if *item == 2 {
                Err("two".into())
            } else {
                Ok(())
            }
        });
        assert_eq!(failed.unwrap_err().as_str(), "two");
        assert_eq!(ran.load(Ordering::SeqCst), 2);
    }
}
