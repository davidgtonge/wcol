//! The keys a join's build side sends, by which its probe side leaves out rows that match none of
//! them before they are sent.

use std::ops::Range;

use super::{ExecutionTask, TaskProgram};
use wcol_exec::tasks::scan::program::{RowSend, Rows, ScanOutput, Tells};
use wcol_predicate::{Bits, Literal, Predicate};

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
}

impl SentKeys {
    /// The places in the graph of the build side's scans, and of the probe side's.
    pub fn places(&self) -> [Range<usize>; 2] {
        let [build, probe] = self.scans.map(|scans| scans as usize);
        [0..build, build..build + probe]
    }

    /// `tasks`, the graph's, where the build side's scans add each key they send to bits that the
    /// probe side's test for: of one run alone. `None` where the graph has other tasks there.
    pub fn told(&self, tasks: &[ExecutionTask]) -> Option<Vec<ExecutionTask>> {
        let sent = Bits::within_span(self.least, self.span);
        let [build, probe] = self.places();
        let mut tasks = tasks.to_vec();
        for task in &mut tasks[build] {
            let TaskProgram::Scan(scan) = &mut task.program else {
                return None;
            };
            let ScanOutput::Rows(Rows {
                send: RowSend::Hash { tells, .. },
                ..
            }) = &mut scan.output
            else {
                return None;
            };
            *tells = Some(Tells {
                column: self.columns[0],
                sent: sent.clone(),
            });
        }
        for task in &mut tasks[probe] {
            let TaskProgram::Scan(scan) = &mut task.program else {
                return None;
            };
            scan.filter.push(Predicate::In {
                column: self.columns[1],
                values: vec![Literal::Ints(sent.clone())],
                negated: false,
            });
        }
        Some(tasks)
    }
}
