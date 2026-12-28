//! Which queries were heavy when they were last planned, by their texts.

use std::collections::VecDeque;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// The most texts that are remembered, in 8 KiB. The one planned longest ago goes first.
const MOST: usize = 1024;

/// A query is known to be heavy once it is planned, and one that is told to come again would be
/// planned again, in a turn that a light one could have had. By this it waits for a heavy turn first.
///
/// It is a hint: nothing but which turn a query waits for first may go by it. The hash has no key,
/// as a light query with the hash of a heavy one loses little: it waits for a heavy turn until it is
/// planned, and is then forgotten, as is one that is light since its tables changed.
#[derive(Default)]
pub struct HeavyTexts(Mutex<VecDeque<u64>>);

impl HeavyTexts {
    pub fn has(&self, sql: &str) -> bool {
        self.lock().contains(&hash(sql))
    }

    /// `sql` was planned, and is heavy.
    pub fn add(&self, sql: &str) {
        let sql = hash(sql);
        let mut texts = self.lock();
        texts.retain(|text| *text != sql);
        if texts.len() == MOST {
            texts.pop_front();
        }
        texts.push_back(sql);
    }

    /// `sql` was planned, and is light.
    pub fn remove(&self, sql: &str) {
        let sql = hash(sql);
        self.lock().retain(|text| *text != sql);
    }

    /// The texts, which every holder leaves whole.
    fn lock(&self) -> MutexGuard<'_, VecDeque<u64>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn hash(sql: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    sql.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::{HeavyTexts, MOST};

    #[test]
    fn the_text_that_was_planned_longest_ago_goes_first() {
        let texts = HeavyTexts::default();
        for at in 0..MOST {
            texts.add(&at.to_string());
        }
        texts.add("0");
        assert!(texts.has("1"), "one that comes again takes no more room");
        texts.add("another");
        assert!(texts.has("0") && !texts.has("1") && texts.has("another"));
        texts.remove("another");
        assert!(!texts.has("another"));
        assert_eq!(texts.lock().len(), MOST - 1);
    }
}
