//! Lab knobs (branch `perkey-lab`, not for merge): per-key aggregation variants, each chosen once
//! from the environment, so that one binary measures every variant, run by run.
//!
//! - `WCOL_LAB_GROUP`: `main` (today's find-or-insert), `lean` (the same find-or-insert as one
//!   tight loop a key: no per-key room check while the batch fits, the index read a group of
//!   eight at a time); `checked` (lean, checking room every key); `find` (checked, probing with
//!   the table's one probe, `Slots::find`).
//! - `WCOL_LAB_UPDATE`: `main` (a group id a row, its runs found again from them), `runs` (the
//!   scan's runs of one key, each a group and its rows, with the selection's bits: no id a row).

use std::sync::OnceLock;

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_default()
}

/// How [`crate::table::group`] finds and inserts keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Group {
    Main,
    Lean,
    /// Lean, checking room every key.
    Checked,
    /// Checked, probing with the table's one probe (`Slots::find`).
    Find,
}

pub(crate) fn group() -> Group {
    static G: OnceLock<Group> = OnceLock::new();
    *G.get_or_init(|| match var("WCOL_LAB_GROUP").as_str() {
        "" | "main" => Group::Main,
        "lean" => Group::Lean,
        "checked" => Group::Checked,
        "find" => Group::Find,
        other => panic!("WCOL_LAB_GROUP={other}"),
    })
}

/// How a scan's rows update their groups ([`crate::combine::Combiner::update_runs`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Update {
    Main,
    Runs,
}

pub(crate) fn update() -> Update {
    static U: OnceLock<Update> = OnceLock::new();
    *U.get_or_init(|| match var("WCOL_LAB_UPDATE").as_str() {
        "" | "main" => Update::Main,
        "runs" => Update::Runs,
        other => panic!("WCOL_LAB_UPDATE={other}"),
    })
}
