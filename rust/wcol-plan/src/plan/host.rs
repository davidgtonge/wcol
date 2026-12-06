//! The host that runs a job's tasks (`rust/wcol-reducer-v2/docs/v2-host.md`, stage 1).
//!
//! Chosen once, from the job's `"host"` hint, before any program is encoded. Both hosts use the
//! same graph builders, slots, edges and transports; the host decides each task's program. It
//! is not stored: it is a fact of the tasks' opcodes.

use wcol_engine_v2::reducer_v2::Unsupported;
use wcol_engine_v2::scan_task::program::ScanProgramError;
use wcol_engine_v2::scan_task::task::ScanTaskError;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Host {
    /// `GraphHost`'s operators and the engine's reducer. The default until cut-over.
    #[default]
    Engine,
    /// v2 frames on every edge: the scan task, reducer v2 and the v2 finaliser.
    V2,
}

/// Why a job that asks for the v2 host cannot run on it. Such a job fails planning: it never
/// runs on the engine's host instead.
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

/// The host a job's `"host"` hint names: `"engine"` or `"v2"`, the engine's when absent.
/// The `"reducer"` hint it replaced is refused, so no job silently changes reducer.
pub fn host_from_hints(body: &serde_json::Value) -> Result<Host, String> {
    if body.get("reducer").is_some() {
        return Err(
            "the \"reducer\" hint is gone: name the host, \"host\": \"engine\" or \"v2\"".into(),
        );
    }
    match body.get("host") {
        None => Ok(Host::Engine),
        Some(host) => match host.as_str() {
            Some("engine") => Ok(Host::Engine),
            Some("v2") => Ok(Host::V2),
            _ => Err(format!("host must be \"engine\" or \"v2\", not {host}")),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host(body: &str) -> Result<Host, String> {
        host_from_hints(&serde_json::from_str(body).unwrap())
    }

    #[test]
    fn the_host_is_the_engines_unless_a_job_names_v2() {
        assert_eq!(host(r#"{"sql":"SELECT 1"}"#), Ok(Host::Engine));
        assert_eq!(host(r#"{"host":"engine"}"#), Ok(Host::Engine));
        assert_eq!(host(r#"{"host":"v2"}"#), Ok(Host::V2));
        assert!(host(r#"{"host":"V2"}"#).is_err());
        assert!(host(r#"{"host":2}"#).is_err());
        assert!(host(r#"{"host":null}"#).is_err());
    }

    #[test]
    fn the_reducer_hint_is_refused_whatever_it_names() {
        for body in [
            r#"{"reducer":"v2"}"#,
            r#"{"reducer":"engine"}"#,
            r#"{"reducer":"v2","host":"v2"}"#,
        ] {
            let err = host(body).unwrap_err();
            assert!(err.contains("\"reducer\" hint is gone"), "{body}: {err}");
        }
    }
}
