//! The table with the workers that wait for what it queues.

use std::ops::Deref;
use std::sync::Condvar;

use super::super::run::BadTransition;
use super::super::task::Table;

/// The scheduling table, read as it is and changed only here, so that no thread queues a task
/// and leaves the workers asleep. The table itself tells nobody: the executor on one thread has
/// nobody to tell, and a notify is a system call whether or not a thread waits.
pub(super) struct Queued<W>(Table<W>);

impl<W> Queued<W> {
    pub fn new(table: Table<W>) -> Self {
        Self(table)
    }

    /// Make `change`, then tell one of `workers` for each task it queued. It goes by the table's
    /// count ([`Table::queued`]), not by the ready queue's length: a change that takes one task
    /// and queues another leaves the length as it was.
    pub fn change<T>(&mut self, workers: &Condvar, change: impl FnOnce(&mut Table<W>) -> T) -> T {
        let before = self.0.queued();
        let changed = change(&mut self.0);
        for _ in before..self.0.queued() {
            workers.notify_one();
        }
        changed
    }

    /// Refuse the growths that wait ([`Table::refuse_growths`]), for a worker with nothing to
    /// run. It tells no other: this worker takes the first scan refused itself, which fails the
    /// run and so wakes them all, as only a scan's growth waits, and it has nowhere to spill.
    pub fn refuse_growths(&mut self) -> Result<(), BadTransition> {
        self.0.refuse_growths()
    }

    pub fn into_table(self) -> Table<W> {
        self.0
    }
}

impl<W> Deref for Queued<W> {
    type Target = Table<W>;

    fn deref(&self) -> &Table<W> {
        &self.0
    }
}
