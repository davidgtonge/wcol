//! Work that ends once whoever wanted it no longer does.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// How often a wait looks whether it is still wanted.
pub const LOOK: Duration = Duration::from_millis(50);

/// What ends a piece of work, for whoever may. The work itself gets an [`Until`], and cannot.
#[derive(Debug, Default)]
pub struct Switch(Arc<AtomicBool>);

/// Whether a [`Switch`] is set.
#[derive(Clone, Debug)]
pub struct IsSet(Arc<AtomicBool>);

impl Switch {
    pub fn set(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    /// Until it is set.
    pub fn until(&self) -> Until {
        Until::Set(IsSet(Arc::clone(&self.0)))
    }
}

impl From<Arc<AtomicBool>> for Until {
    /// Until `flag` is set, by whoever shares it with the engine.
    fn from(flag: Arc<AtomicBool>) -> Self {
        Self::Set(IsSet(flag))
    }
}

/// How long a piece of work is wanted: its requests fail soon after that, and are not sent again.
#[derive(Clone, Debug)]
pub enum Until {
    /// To its end.
    Never,
    /// Until this is set: made of the flag that stops a query by [`Until::from`].
    Set(IsSet),
}

impl Until {
    pub fn is_over(&self) -> bool {
        self.flag().load(Ordering::Relaxed)
    }

    /// What says so, for the engine, which takes only that. It is there to be read.
    pub fn flag(&self) -> &AtomicBool {
        static NEVER: AtomicBool = AtomicBool::new(false);
        match self {
            Self::Never => &NEVER,
            Self::Set(IsSet(flag)) => flag,
        }
    }
}
