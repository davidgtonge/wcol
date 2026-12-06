# Reverted step-4 tests, kept to rebuild on the scan task

These are what was removed on 2026-12-06 when scanner v2's GraphHost wiring was reverted (see
[scan-task.md](../scan-task.md), decision 6). Nothing here is compiled.

- `scanner_v2_source.rs`: the source's tests through GraphHost.
  - Reads finished out of order and in parts.
  - Claimed units scanned in the order given.
  - A read the host gives up on fails the scan.
  - Row ids.
- `wiring.diff`: the reverted change, against `HEAD` at the revert.
  - Engine code: `colocated_plan.rs`, `graph_scheduler.rs`, `wcol_stream/drive.rs` and
    `wcol_stream/mod.rs`.
  - Test registration: `wcol/Cargo.toml`.
  - v2 cases:
    - `finalize_job.rs`: the fixtures' rows, and Q23's late rows;
    - `job_plan.rs`: exports;
    - `plan_execution_equivalence.rs`: the ClickBench aggregate equivalence.

Steps 2 to 4 rebuild these tests on the scan task. Delete this folder once they have.
