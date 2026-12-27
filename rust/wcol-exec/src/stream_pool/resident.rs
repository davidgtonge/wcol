//! A scan session's resident k-means (`kmeans` feature): the rows its scan kept, which the
//! host trains on by command once the scan has finished.

use wcol_data::error::{WcolError, WcolResult};

use super::driver::Driver;
use super::StreamPoolSession;
use crate::tasks::iterative::ResidentExec;

impl StreamPoolSession {
    pub fn is_resident(&self) -> bool {
        self.scan_resident().is_some()
    }

    /// Loaded, with no command waiting. A scan's resident is loaded once the scan has finished.
    pub fn resident_ready(&self) -> bool {
        match &self.driver {
            Driver::Scan(scan) => {
                scan.task.finished() && scan.task.resident().is_some_and(ResidentExec::ready)
            }
            _ => false,
        }
    }

    pub fn resident_response(&self) -> &[u8] {
        self.scan_resident().map_or(&[], ResidentExec::response)
    }

    pub fn resident_command(&mut self, kind: u32, bytes: &[u8]) -> WcolResult<()> {
        if self.error.is_some() {
            return Err(WcolError::from("resident graph failed"));
        }
        let Driver::Scan(scan) = &mut self.driver else {
            return Err(WcolError::from("not a scan session"));
        };
        scan.task
            .resident_mut()
            .ok_or_else(|| WcolError::from("the scan keeps no rows"))?
            .command(kind, bytes)
    }

    fn scan_resident(&self) -> Option<&ResidentExec> {
        match &self.driver {
            Driver::Scan(scan) => scan.task.resident(),
            _ => None,
        }
    }

    /// A finished scan's resident runs the command the host queued: one unit of work, so an
    /// idle resident parks.
    pub(super) fn step_resident(&mut self) -> u32 {
        let Driver::Scan(scan) = &mut self.driver else {
            return 0;
        };
        if !scan.task.finished() || self.error.is_some() {
            return 0;
        }
        let Some(resident) = scan.task.resident_mut().filter(|r| r.has_command()) else {
            return 0;
        };
        match resident.poll_command() {
            Ok(()) => 1,
            Err(err) => {
                self.error = Some(err);
                0
            }
        }
    }
}
