//! One task's session with its host: the task a program opens, stepped between its input slots
//! and output ports ([`ports`](crate::transport::ports)), its reads and its spill. It knows every
//! kind of task, so it is above them: `transport` and the tasks know nothing of it.
//!
//! - `driver`: which task a program opens, and its step.
//! - `reduce`, `finalise`, `reading`, `join`: each kind's step between its ports.
//! - `reading`, `spill`: what a task waits on its host for, and the host's answers.
//! - `stats`: what the session counted.

mod driver;
mod finalise;
mod join;
mod reading;
mod reduce;
#[cfg(feature = "kmeans")]
mod resident;
mod spill;
mod stats;
#[cfg(test)]
mod tests;
mod write;

pub use reading::ReadAt;
pub use stats::PipelineStats;
pub use wcol_aggregate::frame::Origin;
use wcol_data::error::{WcolError, WcolResult};

use self::driver::Driver;
#[cfg(feature = "native")]
use crate::tasks::join::JoinProgram;
#[cfg(feature = "native")]
use crate::tasks::scan::program::ScanProgram;
use crate::transport::port_budget::Slots;
use crate::transport::ports::{
    first_ports, InPort, OutPort, Ports, MAX_STREAM_INPUT_PORTS, MAX_STREAM_OUTPUT_PORTS,
};
use crate::transport::spill::RunParts;

/// Status bits [`StreamPoolSession::step`] returns (the Wasm host reads the same bits).
pub const STEP_PROGRESS: u32 = 1;
pub const STEP_RUNNABLE: u32 = 2;
pub const STEP_FINISHED: u32 = 4;
pub const STEP_FAILED: u32 = 8;
pub const STEP_SPILL_EXEC: u32 = 16;
pub const STEP_RESIDENT_READY: u32 = 32;

pub struct StreamPoolSession {
    inputs: Vec<InPort>,
    outputs: Vec<OutPort>,
    /// Each input and output port's buffer size: every buffer a native host gives a port is
    /// this size.
    #[cfg(feature = "native")]
    input_bytes: usize,
    #[cfg(feature = "native")]
    output_bytes: usize,
    driver: Driver,
    error: Option<WcolError>,
    /// Bytes copied from host read buffers into a scan's: [`PipelineStats`].
    read_copy_bytes: u64,
    /// Output ports with news the host has not been told ([`Self::changed_output`]).
    changed: Ports,
    /// Whether every port's end is told: once the task has finished.
    ends_told: bool,
}

/// A threaded native host moves a session between workers (`docs/native-host.md` decision 9),
/// so the session must stay `Send`.
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<StreamPoolSession>();
};

/// A pool's ports, and the bytes of each one's slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolPorts {
    pub inputs: u32,
    pub outputs: u32,
    pub slots: Slots,
}

impl PoolPorts {
    fn validate(self) -> WcolResult<()> {
        let (input_ports, output_ports) = (self.inputs, self.outputs);
        if input_ports as usize > MAX_STREAM_INPUT_PORTS {
            return Err(WcolError::from(format!(
                "stream pool input port count exceeds {MAX_STREAM_INPUT_PORTS}"
            )));
        }
        if output_ports as usize > MAX_STREAM_OUTPUT_PORTS {
            return Err(WcolError::from(format!(
                "stream pool output port count exceeds {MAX_STREAM_OUTPUT_PORTS}"
            )));
        }
        if input_ports == 0 && output_ports == 0 {
            return Err(WcolError::from("stream pool needs at least one port"));
        }
        // A task's frame never fits a slot of no bytes: it would wait for room for ever.
        if output_ports > 0 && self.slots.output == 0 {
            return Err(WcolError::from("stream pool output slots hold no bytes"));
        }
        Ok(())
    }
}

impl StreamPoolSession {
    /// Open the task `program` runs, on a host whose spill runs take `parts`.
    pub fn open_graph(
        program: &[u8],
        ports: PoolPorts,
        budget_share: u32,
        parts: RunParts,
    ) -> WcolResult<Self> {
        ports.validate()?;
        let driver = Driver::open(program, ports, budget_share, parts)?;
        Self::open(ports, driver)
    }

    /// Open the join `program` runs, the tables it looks rows up in shared with other tasks.
    #[cfg(feature = "native")]
    pub fn open_join(program: &JoinProgram, ports: PoolPorts, parts: RunParts) -> WcolResult<Self> {
        ports.validate()?;
        Self::open(ports, Driver::open_join(program, ports, parts)?)
    }

    /// Open the scan `program` runs, of `table` if it reads one in memory. What the program shares
    /// with other scans', as a set its filter tests for, stays shared, where its bytes would have
    /// each scan hold its own.
    #[cfg(feature = "native")]
    pub fn open_scan(
        program: &ScanProgram,
        ports: PoolPorts,
        table: Option<std::sync::Arc<dyn crate::tasks::scan::held::HeldTable>>,
    ) -> WcolResult<Self> {
        ports.validate()?;
        Self::open(ports, Driver::open_scan(program, ports, table)?)
    }

    fn open(ports: PoolPorts, driver: Driver) -> WcolResult<Self> {
        ports.validate()?;
        let in_cap = ports.slots.input;
        let out_cap = if ports.outputs == 0 {
            0
        } else {
            ports.slots.output
        };
        Ok(Self {
            inputs: (0..ports.inputs).map(|_| InPort::new(in_cap)).collect(),
            outputs: (0..ports.outputs).map(|_| OutPort::new(out_cap)).collect(),
            #[cfg(feature = "native")]
            input_bytes: in_cap,
            #[cfg(feature = "native")]
            output_bytes: out_cap,
            driver,
            error: None,
            read_copy_bytes: 0,
            changed: 0,
            ends_told: false,
        })
    }

    pub fn error(&self) -> Option<&WcolError> {
        self.error.as_ref()
    }

    fn input(&mut self, port: u32) -> WcolResult<&mut InPort> {
        self.inputs
            .get_mut(port as usize)
            .ok_or_else(|| WcolError::from("invalid input port"))
    }

    fn output_mut(&mut self, port: u32) -> WcolResult<&mut OutPort> {
        self.outputs
            .get_mut(port as usize)
            .ok_or_else(|| WcolError::from("invalid output port"))
    }

    pub fn input_ptr(&mut self, port: u32) -> *mut u8 {
        self.inputs
            .get_mut(port as usize)
            .map_or(std::ptr::null_mut(), InPort::free_ptr)
    }

    /// The bytes the host may write at [`Self::input_ptr`]: the port's slot, or 0 while it is
    /// not free or has ended.
    pub fn input_free(&self, port: u32) -> u32 {
        self.inputs.get(port as usize).map_or(0, InPort::free_len)
    }

    pub fn input_commit(&mut self, port: u32, length: u32) -> WcolResult<()> {
        self.input(port)?.commit(length)
    }

    pub fn input_end(&mut self, port: u32) -> WcolResult<()> {
        self.input(port)?.end()
    }

    pub fn input_absent(&mut self, port: u32) -> WcolResult<()> {
        self.input(port)?.end_absent()
    }

    pub fn output_len(&self, port: u32) -> u32 {
        self.output(port).len() as u32
    }

    pub fn output_ptr(&self, port: u32) -> *const u8 {
        match self.output(port) {
            [] => std::ptr::null(),
            bytes => bytes.as_ptr(),
        }
    }

    /// What `port`'s full slot holds, until `output_release`: a native host's safe view of
    /// what `output_ptr` and `output_len` give the Wasm host.
    pub fn output(&self, port: u32) -> &[u8] {
        self.outputs
            .get(port as usize)
            .map_or(&[], OutPort::published)
    }

    pub fn output_release(&mut self, port: u32) -> WcolResult<()> {
        self.output_mut(port)?.release()
    }

    /// The next output port with news since the host last asked, each once: what the task
    /// published, every port once the task has finished, for its end, and, natively, a port the
    /// task would write that holds no buffer. A host moves only these ports: the others have
    /// nothing to move.
    pub fn changed_output(&mut self) -> Option<u32> {
        if !self.ends_told && self.driver.is_finished() {
            self.ends_told = true;
            self.changed |= first_ports(self.outputs.len());
        }
        if self.changed == 0 {
            return None;
        }
        let port = self.changed.trailing_zeros();
        self.changed &= self.changed - 1;
        Some(port)
    }

    pub fn output_done(&self, port: u32) -> u32 {
        let Some(out) = self.outputs.get(port as usize) else {
            return 0;
        };
        if out.is_published() {
            return 0;
        }
        u32::from(self.driver.is_finished())
    }

    /// Take `port`'s published buffer and the bytes it holds: the producer's end of moving an
    /// edge's buffer (`docs/native-host.md` §4). The port holds no buffer, and its task writes
    /// nothing, until [`Self::output_give`] gives it a free one. `None` while nothing is
    /// published.
    #[cfg(feature = "native")]
    pub fn output_take(&mut self, port: u32) -> Option<(Box<[u8]>, usize)> {
        self.outputs.get_mut(port as usize)?.take()
    }

    /// Give `port`, which holds no buffer, a free one of the port's size.
    #[cfg(feature = "native")]
    pub fn output_give(&mut self, port: u32, buf: Box<[u8]>) -> WcolResult<()> {
        let size = self.output_bytes;
        self.output_mut(port)?.give(buf, size)
    }

    /// Give `port`, which holds no buffer and has not ended, a published buffer of the port's
    /// size and the `len` bytes it holds, from `origin`: the consumer's end of moving an edge's
    /// buffer. [`Origin::Process`] only for a buffer a task of this process wrote.
    #[cfg(feature = "native")]
    pub fn input_give(
        &mut self,
        port: u32,
        buf: Box<[u8]>,
        len: usize,
        origin: Origin,
    ) -> WcolResult<()> {
        let size = self.input_bytes;
        self.input(port)?.give(buf, len, origin, size)
    }

    /// Take `port`'s buffer once its task has consumed it. The port holds no buffer until
    /// [`Self::input_give`] gives it the next. `None` while the task still reads it, or the
    /// port holds none.
    #[cfg(feature = "native")]
    pub fn input_take(&mut self, port: u32) -> Option<Box<[u8]>> {
        self.inputs.get_mut(port as usize)?.take()
    }

    pub fn step(&mut self, max_work: u32) -> u32 {
        if self.error.is_some() {
            return STEP_FAILED;
        }
        let mut touched: Ports = 0;
        let (processed, spill_exec) = self.driver.step(
            &mut self.inputs,
            &mut self.outputs,
            &mut self.error,
            max_work,
            &mut touched,
        );
        // A finished scan's resident k-means runs the command its host queued, then parks.
        #[cfg(feature = "kmeans")]
        let (processed, parked) = (processed + self.step_resident(), self.resident_ready());
        #[cfg(not(feature = "kmeans"))]
        let parked = false;
        self.publish(touched);
        let mut status = 0;
        if spill_exec {
            status |= STEP_SPILL_EXEC;
        }
        if processed > 0 {
            status |= STEP_PROGRESS;
        }
        if self.error.is_some() {
            status |= STEP_FAILED;
        } else if parked {
            status |= STEP_RESIDENT_READY;
        } else if self.driver.is_finished() {
            status |= STEP_FINISHED;
        } else {
            status |= STEP_RUNNABLE;
        }
        status
    }

    /// Publish what a step wrote on the `touched` ports, and note each with news for the host:
    /// bytes to read or take, or, natively, no buffer to write into.
    fn publish(&mut self, mut touched: Ports) {
        while touched != 0 {
            let port = touched.trailing_zeros() as usize;
            touched &= touched - 1;
            let Some(out) = self.outputs.get_mut(port) else {
                continue;
            };
            if out.publish() {
                self.changed |= 1 << port;
            }
        }
    }
}
