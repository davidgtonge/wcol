//! Per-port buffer sizes for a stream pool with a given number of ports. Each kind of buffer
//! has a fixed total, split across the ports: widening a job to more scans or reducers shrinks
//! each port's buffer instead of growing the isolate's memory. Sizes are powers of two between
//! a floor and the size every port had before the split (still used up to 64 ports).
//!
//! The planner counts each task's slots with these, so a task's memory is known before it runs
//! (`wcol-aggregate/docs/task-memory.md`), and its pool opens with them on Workers, in
//! `wcs_sp_open_graph`. Natively an edge's slots are [`EDGE_BYTES`].

use wcol_data::DECODED_PER_FRAME_BYTE;

const KIB: usize = 1024;

/// A kind of port buffer: its total across a task's ports, and each port's floor and ceiling.
#[derive(Clone, Copy, Debug)]
pub struct PortBudget {
    total: usize,
    min: usize,
    max: usize,
}

/// Stream pool input slots: a reducer's scan edges.
pub const INPUT_SLOTS: PortBudget = PortBudget {
    total: 4096 * KIB,
    min: 16 * KIB,
    max: 64 * KIB,
};

/// Stream pool output slots: a scan's partition outputs.
pub const OUTPUT_SLOTS: PortBudget = PortBudget {
    total: 8192 * KIB,
    min: 32 * KIB,
    max: 128 * KIB,
};

/// Each of `ports` ports' bytes: the largest power of two within an even share of the total,
/// clamped to the budget's floor and ceiling.
pub fn port_bytes(budget: PortBudget, ports: usize) -> usize {
    let share = (budget.total / ports.max(1)).max(1);
    let pow2 = 1 << share.ilog2();
    pow2.clamp(budget.min, budget.max)
}

/// A stream pool's slot sizes, in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Slots {
    pub input: usize,
    pub output: usize,
}

impl Slots {
    /// The slots of a pool with `inputs` input ports and `outputs` output ports.
    pub fn for_ports(inputs: usize, outputs: usize) -> Self {
        Self {
            input: port_bytes(INPUT_SLOTS, inputs),
            output: port_bytes(OUTPUT_SLOTS, outputs),
        }
    }

    /// The most an input slot's row frames decode to ([`DECODED_PER_FRAME_BYTE`]).
    pub fn decoded_input(&self) -> Option<usize> {
        self.input.checked_mul(DECODED_PER_FRAME_BYTE)
    }
}

/// The size of both buffers of a native edge (`docs/native-host.md` §4). They move between
/// the producer's output port and the consumer's input port, so they are one size, whatever the
/// tasks' ports: one scan may feed reducers of 64 inputs and of 65. Frames are cut to it, so it
/// holds a group with a long key beside its widest states, which half of it does not.
pub const EDGE_BYTES: usize = 64 * KIB;

#[cfg(test)]
mod tests {
    use super::*;

    /// Every port keeps the largest size up to 64 ports, then they split the fixed total.
    #[test]
    fn slots_split_a_fixed_total_past_64_ports() {
        let cases = [
            // (ports, input KiB, output KiB)
            (0, 64, 128),
            (1, 64, 128),
            (2, 64, 128),
            (64, 64, 128),
            (65, 32, 64),
            (128, 32, 64),
            (129, 16, 32),
            (256, 16, 32),
            (257, 16, 32),
            (512, 16, 32),
        ];
        for (ports, input, output) in cases {
            let slots = Slots::for_ports(ports, ports);
            assert_eq!(
                (slots.input / KIB, slots.output / KIB),
                (input, output),
                "{ports} ports"
            );
        }
    }
}
