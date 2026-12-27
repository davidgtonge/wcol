//! Whether an edge's producer waits for a buffer back, shared by the edge's two ends.
//!
//! The producer says it waits, then looks for a buffer once more; the consumer gives one back,
//! then sees whether the producer waits. In that order, whatever runs between, one of them sees
//! the other: the producer finds the buffer, or the consumer hears that it must wake it. In the
//! other order at either end, a buffer given between the two acts is one nobody wakes the
//! producer for. So each end passes its act to a method here, which keeps the order.
//!
//! Each end writes one thing and reads the other, and a processor may do its read first. The
//! fence between the two, at both ends, rules that out: the queue's own atomics do not.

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
        fence(Ordering::SeqCst);
        Ok(self.0.swap(false, Ordering::SeqCst))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::convert::Infallible;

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
}
