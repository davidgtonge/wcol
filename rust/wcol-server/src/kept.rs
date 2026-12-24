//! What is small and read by every query, kept in memory between them: a table's metadata files and
//! its data files' footers. Files never change under a name, so nothing goes stale.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

use wcol_data::error::WcolResult;

/// Up to `most` bytes of values, by name. Past that the oldest go first.
pub struct Kept<V> {
    most: u64,
    state: Mutex<State<V>>,
}

struct State<V> {
    values: HashMap<String, (u64, V)>,
    oldest: VecDeque<String>,
    bytes: u64,
}

impl<V: Clone> Kept<V> {
    pub fn new(most: u64) -> Self {
        Self {
            most,
            state: Mutex::new(State {
                values: HashMap::new(),
                oldest: VecDeque::new(),
                bytes: 0,
            }),
        }
    }

    /// The value of `name`, or what `make` makes, of so many bytes. Two that ask at once may both
    /// make it.
    pub fn get(&self, name: String, make: impl FnOnce() -> WcolResult<(u64, V)>) -> WcolResult<V> {
        if let Some((_, value)) = self.lock().values.get(&name) {
            return Ok(value.clone());
        }
        let (bytes, value) = make()?;
        self.keep(name, bytes, value.clone());
        Ok(value)
    }

    fn keep(&self, name: String, bytes: u64, value: V) {
        let mut state = self.lock();
        if bytes > self.most || state.values.contains_key(&name) {
            return;
        }
        while state.bytes + bytes > self.most {
            let Some(oldest) = state.oldest.pop_front() else {
                break;
            };
            state.bytes -= state.values.remove(&oldest).map_or(0, |(bytes, _)| bytes);
        }
        state.bytes += bytes;
        state.oldest.push_back(name.clone());
        state.values.insert(name, (bytes, value));
    }

    fn lock(&self) -> MutexGuard<'_, State<V>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::Kept;

    #[test]
    fn the_oldest_leave_for_the_new() {
        let kept = Kept::new(10);
        let made = |name: &str, bytes| {
            let mut made = false;
            let make = || {
                made = true;
                Ok((bytes, ()))
            };
            kept.get(name.into(), make).unwrap();
            made
        };
        assert!(made("a", 4) && made("b", 4) && !made("a", 4));
        assert!(made("c", 4), "a leaves");
        assert!(!made("b", 4) && made("a", 4));
        assert!(made("whole", 11) && made("whole", 11), "never kept");
        assert!(!made("a", 4));
    }
}
