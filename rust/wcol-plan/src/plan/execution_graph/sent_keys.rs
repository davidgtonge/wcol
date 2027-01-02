//! The keys a join's build side sends, by which its probe side leaves out rows that match none of
//! them before they are sent.

use std::ops::Range;
use std::sync::Arc;

use super::{ExecutionTask, TaskProgram};
use wcol_exec::program::native::NativeHost;
use wcol_exec::tasks::scan::program::told::{Integers, Told};
use wcol_exec::tasks::scan::program::{RowSend, Rows, ScanOutput};
use wcol_predicate::Bits;

/// The integers of a column of each side of a join, which are to be equal. The probe side's scans
/// open once the build side's have ended, and send no row of a key that those did not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SentKeys {
    /// The build side's scans, the graph's first tasks, and the probe side's, which follow them.
    pub scans: [u32; 2],
    /// The column of each side, as its scans number it.
    pub columns: [u32; 2],
    /// The `span` integers from `least` on hold each that both sides have.
    pub least: i64,
    pub span: u64,
    /// Whose scans share memory.
    pub host: NativeHost,
}

impl SentKeys {
    /// The places in the graph of the build side's scans, and of the probe side's.
    pub fn places(&self) -> [Range<usize>; 2] {
        let [build, probe] = self.scans.map(|scans| scans as usize);
        [0..build, build..build + probe]
    }

    /// `tasks`, the graph's, for one run of it: the build side's scans tell of the keys they send, and
    /// the probe side's have a last predicate that tests for none, in whose place goes the test for
    /// those told of, given beside them, once the build side's have ended. `None` where the graph has
    /// other tasks there.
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
