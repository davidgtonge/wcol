//! Per-port buffer sizes for a stream pool with a given number of ports. Each kind of buffer
//! has a fixed total, split across the ports: widening a job to more scans or reducers shrinks
//! each port's buffer instead of growing the isolate's memory. Sizes are powers of two between
//! a floor and the size every port had before the split (still used up to 64 ports).
//!
//! The planner counts each task's slots with these, so a task's memory is known before it runs
//! (`wcol-aggregate/docs/task-memory.md`), and its pool opens with them: on Workers in
//! `wcs_sp_open_graph`, natively as `run_native` wires the graph.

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
}

/// The size of both buffers of a native edge (`docs/native-host.md` §4). They move between
/// the producer's output port and the consumer's input port, so they are one size: the smaller
/// of the producer's output share and the consumer's input share, but at least `least_frame`,
/// the producer's longest indivisible frame. Frames are cut to their slot, so an edge under it
/// could carry none: a reducer's group with two approximate distinct sketches needs over 32
/// KiB, which a share at more than 64 inputs is not.
pub fn edge_bytes(producer_outputs: usize, consumer_inputs: usize, least_frame: usize) -> usize {
    let share =
        port_bytes(OUTPUT_SLOTS, producer_outputs).min(port_bytes(INPUT_SLOTS, consumer_inputs));
    share.max(least_frame)
}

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

    #[test]
    fn an_edge_is_the_smaller_of_its_two_shares_but_holds_its_least_frame() {
        // (producer outputs, consumer inputs, least frame KiB, edge KiB)
        let cases = [
            (1, 1, 0, 64),
            (64, 16, 0, 64),
            (65, 16, 0, 64),
            (129, 16, 0, 32),
            (1, 129, 0, 16),
            (1, 129, 16, 16),
            (1, 129, 33, 33),
            (1, 1, 33, 64),
        ];
        for (outputs, inputs, least, edge) in cases {
            assert_eq!(
                edge_bytes(outputs, inputs, least * KIB) / KIB,
                edge,
                "{outputs} → {inputs}, {least} KiB"
            );
        }
    }
}
