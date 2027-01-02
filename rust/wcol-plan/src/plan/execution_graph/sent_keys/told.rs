//! A graph's tasks, for a run whose build side's scans tell its probe side's of the keys they send.

use std::sync::Arc;

use super::SentKeys;
use crate::plan::execution_graph::{ExecutionTask, TaskProgram};
use wcol_exec::tasks::scan::program::told::{Integers, Told};
use wcol_exec::tasks::scan::program::{RowSend, Rows, ScanOutput};
use wcol_predicate::Bits;

impl SentKeys {
    /// `tasks`, the graph's, for one run of it: the build side's scans tell of the keys they send,
    /// and the probe side's have a last predicate that tests for none, in whose place goes the test
    /// for those told of, given beside them, once the build side's have ended. `None` where the
    /// graph has other tasks there.
    pub fn told(&self, tasks: &[ExecutionTask]) -> Option<(Vec<ExecutionTask>, Told)> {
        let integers = Arc::new(Integers::within(self.least, self.span));
        let [tells, told] = self.columns.map(|column| Told {
            column,
            integers: Arc::clone(&integers),
            host: self.host,
        });
        let [build, probe] = self.places();
        let mut tasks = tasks.to_vec();
        for task in tasks.get_mut(build)? {
            let TaskProgram::Scan(scan) = &mut task.program else {
                return None;
            };
            let ScanOutput::Rows(Rows {
                send: RowSend::Hash { tells: of_scan, .. },
                ..
            }) = &mut scan.output
            else {
                return None;
            };
            *of_scan = Some(tells.clone());
        }
        for task in tasks.get_mut(probe)? {
            let TaskProgram::Scan(scan) = &mut task.program else {
                return None;
            };
            scan.filter.push(told.test(Bits::none()));
        }
        Some((tasks, told))
    }
}
