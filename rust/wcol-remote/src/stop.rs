//! Requests that end once whoever wanted them no longer does.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// How often a wait looks whether it is still wanted.
pub const LOOK: Duration = Duration::from_millis(50);

pub type Flag = Arc<AtomicBool>;

/// How long a piece of work is wanted: its requests fail soon after that, and are not sent again.
#[derive(Clone, Debug)]
pub enum Until {
    /// To its end.
    Never,
    /// Until this is set.
    Set(Flag),
}

impl Until {
    pub fn is_over(&self) -> bool {
        self.flag().load(Ordering::Relaxed)
    }

    /// What says so, for work that takes only that.
    pub fn flag(&self) -> &AtomicBool {
        static NEVER: AtomicBool = AtomicBool::new(false);
        match self {
            Self::Never => &NEVER,
            Self::Set(flag) => flag,
        }
    }
}
