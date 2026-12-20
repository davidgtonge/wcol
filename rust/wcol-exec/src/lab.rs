//! Lab knobs (branch `frozen-agg-lab`, not for merge): how scans combine and reducers take
//! their rows, read once from the environment, so that one binary runs every mode on one
//! machine, run by run.
//!
//! - `WCOL_LAB_COMBINE`: `adaptive` (main's), `local` (find by key, the bypass off), `forward`
//!   (Raw frames from open), `runs` (no lookup: each run a partial), `frozen:<groups>`, `l1:<bytes>` (frozen at the groups
//!   whose index, hashes, keys and states fit `<bytes>`).
//! - `WCOL_LAB_REDUCE`: `today` (main's), or `deferred:<groups>`: a reducer appends every row
//!   from the first, spills each `<groups>` of them into its 16 partitions, and rebuilds each
//!   partition in a table sized once from its rows; or `capped:<groups>`: the same stage and
//!   rebuild, the receiving table taking rows by key as main's does.

use std::sync::OnceLock;

use wcol_aggregate::combine::CombineMode;

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// The scans' combine mode.
pub fn combine_mode() -> CombineMode {
    static MODE: OnceLock<CombineMode> = OnceLock::new();
    *MODE.get_or_init(|| {
        let v = var("WCOL_LAB_COMBINE").unwrap_or_default();
        match v.split_once(':') {
            Some(("frozen", groups)) => CombineMode::Frozen {
                groups: groups.parse().expect("WCOL_LAB_COMBINE=frozen:<groups>"),
            },
            Some(("l1", bytes)) => CombineMode::FrozenBytes {
                bytes: bytes.parse().expect("WCOL_LAB_COMBINE=l1:<bytes>"),
            },
            _ => match v.as_str() {
                "" | "adaptive" => CombineMode::Adaptive,
                "local" => CombineMode::ByKey,
                "forward" => CombineMode::PartitionForward,
                "runs" => CombineMode::Runs,
                other => panic!("WCOL_LAB_COMBINE={other}"),
            },
        }
    })
}

/// The groups a deferred reducer spills at, and whether it appends from the first row, or
/// `None` for main's reducer.
pub fn deferred_groups() -> Option<(usize, bool)> {
    static GROUPS: OnceLock<Option<(usize, bool)>> = OnceLock::new();
    *GROUPS.get_or_init(|| {
        let v = var("WCOL_LAB_REDUCE")?;
        let stage = |g: &str| g.parse().expect("WCOL_LAB_REDUCE=<mode>:<groups>");
        match v.split_once(':') {
            Some(("deferred", groups)) => Some((stage(groups), true)),
            Some(("capped", groups)) => Some((stage(groups), false)),
            _ if v == "today" => None,
            _ => panic!("WCOL_LAB_REDUCE={v}"),
        }
    })
}
