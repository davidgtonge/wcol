//! Whether an edge's producer waits for a buffer back, shared by the edge's two ends.
//!
//! The producer says it waits, then looks for a buffer once more; the consumer gives one back,
//! then sees whether the producer waits. In that order, whatever runs between, one of them sees
//! the other: the producer finds the buffer, or the consumer hears that it must wake it. In the
//! other order at either end, a buffer given between the two acts is one nobody wakes the
//! producer for. So each end passes its act to a method here, which keeps the order.
//!
//! Each end writes one thing and reads the other, and a processor may do its read first. The
//! fence between the two, at both ends, rules that out: the queue's own atomics do not. Without
//! it at either end, both reads may miss: the producer parks, and nobody wakes it.

use std::sync::atomic::{fence, AtomicBool, Ordering};
use std::sync::Arc;

#[derive(Clone, Default)]
pub(super) struct Waiting(Arc<AtomicBool>);

impl Waiting {
    /// The producer waits from now on, unless a last `look` finds a buffer: what it found. One
    /// that finds none is woken when the next buffer is given.
    pub fn unless<T, E>(
        &self,
        look: impl FnOnce() -> Result<Option<T>, E>,
    ) -> Result<Option<T>, E> {
        self.0.store(true, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        let found = look()?;
        if found.is_some() {
            self.0.store(false, Ordering::SeqCst);
        }
        Ok(found)
    }

    /// The consumer gives a buffer back: whether the producer waits for it, and needs a wake. It
    /// is told so once for each time the producer waits.
    pub fn given<E>(&self, give: impl FnOnce() -> Result<(), E>) -> Result<bool, E> {
        give()?;
        // No test shows this one gone: an M4 does not do the swap below before the write above,
        // and nothing but this fence says that a processor may not.
        fence(Ordering::SeqCst);
        Ok(self.0.swap(false, Ordering::SeqCst))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::convert::Infallible;
    use std::sync::atomic::AtomicUsize;

    use super::*;

    const NONE: Result<Option<()>, Infallible> = Ok(None);

    /// The consumer gives in full just after the producer's look found nothing: it is told to
    /// wake the producer, which will not look again.
    #[test]
    fn a_buffer_given_after_the_last_look_wakes_the_producer() {
        let waiting = Waiting::default();
        let told = Cell::new(None);
        let found = waiting.unless(|| {
            told.set(Some(waiting.given(|| Ok::<_, Infallible>(()))));
            NONE
        });
        assert_eq!((found, told.get()), (Ok(None), Some(Ok(true))));
    }

    /// The producer waits in full just before the consumer's buffer is back, so its look finds
    /// nothing: the consumer is told to wake it.
    #[test]
    fn a_producer_that_waits_just_before_a_buffer_is_given_is_woken() {
        let waiting = Waiting::default();
        let told = waiting.given(|| waiting.unless(|| NONE).map(drop));
        assert_eq!(told, Ok(true));
    }

    #[test]
    fn a_producer_that_does_not_wait_is_not_woken() {
        let waiting = Waiting::default();
        let give = || waiting.given(|| Ok::<_, Infallible>(()));
        assert_eq!(give(), Ok(false), "it has never waited");
        assert_eq!(waiting.unless(|| Ok::<_, Infallible>(Some(1))), Ok(Some(1)));
        assert_eq!(give(), Ok(false), "its last look found a buffer");
        assert_eq!(waiting.unless(|| NONE), Ok(None));
        assert_eq!((give(), give()), (Ok(true), Ok(false)), "it is woken once");
    }

    /// The two ends act at the same moment, over and over: in no round does the producer miss the
    /// buffer and the consumer miss that it waits. This holds [`Waiting::unless`]'s fence: with it
    /// gone, an M4 loses tens of rounds or more. The buffer is given with no order of its own, as
    /// the fence may count on none.
    #[test]
    #[cfg_attr(
        target_arch = "x86_64",
        ignore = "it cannot fail there: the store before the fence is a full barrier itself"
    )]
    fn ends_that_act_at_once_do_not_miss_each_other() {
        const ROUNDS: usize = 300_000;
        let waiting = Waiting::default();
        let given = AtomicUsize::new(0);
        let at = [AtomicUsize::new(0), AtomicUsize::new(0)];
        let meet = |end: usize, round| {
            at[end].store(round, Ordering::SeqCst);
            while at[1 - end].load(Ordering::SeqCst) < round {
                std::hint::spin_loop();
            }
        };
        let finds = |round| {
            meet(0, round);
            let look = || (given.load(Ordering::Relaxed) == round).then_some(());
            waiting.unless(|| Ok::<_, Infallible>(look())) != NONE
        };
        let is_told = |round| {
            meet(1, round);
            let give = || {
                given.store(round, Ordering::Relaxed);
                Ok::<_, Infallible>(())
            };
            waiting.given(give) == Ok(true)
        };
        let (found, told): (Vec<_>, Vec<_>) = std::thread::scope(|scope| {
            let producer = scope.spawn(|| (1..=ROUNDS).map(finds).collect());
            let told = (1..=ROUNDS).map(is_told).collect();
            (producer.join().unwrap(), told)
        });
        let missed = found
            .iter()
            .zip(&told)
            .filter(|&(found, told)| !found && !told);
        assert_eq!(missed.count(), 0);
    }
}
