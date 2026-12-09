//! The host that runs every job's tasks: v2 frames on every edge, the scan task, reducer v2
//! and the v2 finaliser (`rust/wcol-reducer-v2/docs/v2-host.md`). What it cannot run fails
//! planning.

use wcol_engine_v2::reducer_v2::Unsupported;
use wcol_engine_v2::scan_task::program::ScanProgramError;
use wcol_engine_v2::scan_task::task::ScanTaskError;

/// Why the v2 host cannot run a job. Such a job fails planning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum V2Refusal {
    /// A node fragment the scan task's program cannot express.
    ScanProgram(ScanProgramError),
    /// A scan program the scan task cannot run yet, such as one that combines.
    ScanTask(ScanTaskError),
    /// Reducer v2 cannot run the job's aggregate.
    Reducer(Unsupported),
    /// The v2 finaliser cannot read the job's partials.
    Finaliser(Unsupported),
    /// A scan of a v2 job sends rows, not partials; the planner combines in every v2 scan.
    ScansSendRows,
}

impl core::fmt::Display for V2Refusal {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("the v2 host cannot run this job: ")?;
        match self {
            Self::ScanProgram(why) => write!(f, "{why}"),
            Self::ScanTask(why) => write!(f, "{why}"),
            Self::Reducer(why) => write!(f, "reducer v2 cannot run its aggregate ({why:?})"),
            Self::Finaliser(why) => {
                write!(f, "the v2 finaliser cannot read its partials ({why:?})")
            }
            Self::ScansSendRows => f.write_str("a scan sends rows to reducer v2"),
        }
    }
}

/// Refuse a job that still names a host, a scanner or a reducer: every job runs on the v2 host,
/// so the hints that chose another are gone, and a job naming one learns that rather than
/// running on something it did not ask for.
pub fn refuse_host_hints(body: &serde_json::Value) -> Result<(), String> {
    match ["host", "scanner", "reducer"]
        .into_iter()
        .find(|hint| body.get(hint).is_some())
    {
        Some(hint) => Err(format!(
            "the \"{hint}\" hint is gone: every job runs on the v2 host"
        )),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(body: &str) -> Result<(), String> {
        refuse_host_hints(&serde_json::from_str(body).unwrap())
    }

    #[test]
    fn a_job_that_names_a_host_scanner_or_reducer_is_refused() {
        assert_eq!(refused(r#"{"sql":"SELECT 1"}"#), Ok(()));
        for (body, hint) in [
            (r#"{"host":"v2"}"#, "host"),
            (r#"{"host":"engine"}"#, "host"),
            (r#"{"scanner":"v2"}"#, "scanner"),
            (r#"{"reducer":"v2"}"#, "reducer"),
            (r#"{"host":null}"#, "host"),
        ] {
            let err = refused(body).unwrap_err();
            assert!(
                err.contains(&format!("\"{hint}\" hint is gone")),
                "{body}: {err}"
            );
        }
    }
}
