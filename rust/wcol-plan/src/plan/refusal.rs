//! Why WCOL cannot run a job: a plan the scan task, the reducer or the finaliser
//! (`rust/wcol-aggregate/docs/one-host.md`) cannot run fails planning.

use wcol_exec::tasks::reduce::Unsupported;
use wcol_exec::tasks::scan::task::ScanTaskError;

/// Why WCOL cannot run a job. Such a job fails planning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// A node's part of the plan that a scan task program cannot express.
    ScanShape(&'static str),
    /// A scan program the scan task cannot run yet, such as one that combines.
    ScanTask(ScanTaskError),
    /// The reducer cannot run the job's aggregate.
    Reducer(Unsupported),
    /// The finaliser cannot read the job's partials.
    Finaliser(Unsupported),
    /// A scan sends rows, not partials; the planner combines in every scan.
    ScansSendRows,
}

impl core::fmt::Display for Refusal {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("WCOL cannot run this job: ")?;
        match self {
            Self::ScanShape(why) => write!(f, "scan: {why}"),
            Self::ScanTask(why) => write!(f, "{why}"),
            Self::Reducer(why) => write!(f, "the reducer cannot run its aggregate ({why:?})"),
            Self::Finaliser(why) => {
                write!(f, "the finaliser cannot read its partials ({why:?})")
            }
            Self::ScansSendRows => f.write_str("a scan sends rows to the reducer"),
        }
    }
}
