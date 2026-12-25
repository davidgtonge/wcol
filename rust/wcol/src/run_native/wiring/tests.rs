use super::*;
use wcol_plan::plan::execution_graph::{row_root_program, EdgeTransport, SlotId, TaskProgram};
use EdgeStream::{Partition, Whole};

fn task(id: u32) -> ExecutionTask {
    ExecutionTask {
        id,
        slot: SlotId::Node(id),
        program: TaskProgram::Finaliser(row_root_program(0, Vec::new())),
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    }
}

fn edge(from: u32, to: u32, stream: EdgeStream) -> ExecutionEdge {
    ExecutionEdge {
        from,
        to,
        transport: EdgeTransport::InProcess,
        stream,
    }
}

fn ports(inputs: u32, outputs: u32, sink: bool, tier: u32) -> TaskPorts {
    TaskPorts {
        inputs,
        outputs,
        sink,
        tier,
    }
}

#[test]
fn a_hash_graph_leaves_scans_by_partition_and_enters_in_edge_order() {
    // Scans 1 and 2, reducers 3 and 4, root 5; the plan lists the root first.
    let tasks = [task(5), task(1), task(2), task(3), task(4)];
    let edges = [
        edge(1, 3, Partition(0)),
        edge(2, 3, Partition(0)),
        edge(1, 4, Partition(1)),
        edge(2, 4, Partition(1)),
        edge(4, 5, Whole),
        edge(3, 5, Whole),
    ];
    let wiring = wire(&tasks, &edges).unwrap();
    assert_eq!(
        wiring.tasks,
        [
            ports(2, 1, true, 2),
            ports(0, 2, false, 0),
            ports(0, 2, false, 0),
            ports(2, 1, false, 1),
            ports(2, 1, false, 1),
        ]
    );
    let w = |from, output, to, input| Wire {
        from,
        output,
        to,
        input,
    };
    assert_eq!(
        wiring.wires,
        [
            w(1, 0, 3, 0),
            w(2, 0, 3, 1),
            w(1, 1, 4, 0),
            w(2, 1, 4, 1),
            w(4, 0, 0, 0),
            w(3, 0, 0, 1),
        ]
    );
}

#[test]
fn a_task_with_no_edges_is_a_sink_on_one_port() {
    let wiring = wire(&[task(1), task(2)], &[]).unwrap();
    assert_eq!(wiring.tasks, [ports(0, 1, true, 0), ports(0, 1, true, 0)]);
    assert!(wiring.wires.is_empty());
}

#[test]
fn a_tier_is_the_longest_path_from_a_scan() {
    // 1 → 2 → 3, and 1 → 3 directly.
    let edges = [
        edge(1, 2, Whole),
        edge(2, 3, Whole),
        edge(1, 3, Partition(0)),
    ];
    let err = wire(&[task(1), task(2), task(3)], &edges).unwrap_err();
    assert!(
        err.contains("both its whole stream and partitions"),
        "{err}"
    );
    let edges = [
        edge(2, 3, Whole),
        edge(1, 2, Partition(0)),
        edge(1, 3, Partition(1)),
    ];
    let wiring = wire(&[task(1), task(2), task(3)], &edges).unwrap();
    let tiers: Vec<u32> = wiring.tasks.iter().map(|t| t.tier).collect();
    assert_eq!(tiers, [0, 1, 2]);
    // Two scans: 1 → 2 → 3 and 4 → 3. Task 3 is tier 2 whichever scan is placed last.
    for tasks in [
        [task(4), task(1), task(2), task(3)],
        [task(1), task(4), task(2), task(3)],
    ] {
        let edges = [edge(1, 2, Whole), edge(2, 3, Whole), edge(4, 3, Whole)];
        let wiring = wire(&tasks, &edges).unwrap();
        let tier = |id: u32| {
            let at = tasks.iter().position(|t| t.id == id).unwrap();
            wiring.tasks[at].tier
        };
        assert_eq!([tier(1), tier(4), tier(2), tier(3)], [0, 0, 1, 2]);
    }
}

/// A native plan's edges each move one size of buffer: the producer's output slot is the
/// consumer's input slot, on every transport the native host runs.
#[test]
fn each_edges_two_ends_are_one_size() {
    let moving = |transport, edge: ExecutionEdge| ExecutionEdge { transport, ..edge };
    // Three scans, two reducers, a root: scan 1 shares reducer 4's slot, and the root shares
    // the coordinator with reducer 5.
    let tasks = [task(1), task(2), task(3), task(4), task(5), task(6)];
    let mut edges = Vec::new();
    for scan in 1..=3 {
        for (partition, reducer) in [(0, 4), (1, 5)] {
            let transport = match (scan, reducer) {
                (1, 4) => EdgeTransport::InProcess,
                _ => EdgeTransport::Thread,
            };
            edges.push(moving(transport, edge(scan, reducer, Partition(partition))));
        }
    }
    edges.push(moving(EdgeTransport::Thread, edge(4, 6, Whole)));
    edges.push(moving(EdgeTransport::Colocated, edge(5, 6, Whole)));
    let wiring = wire(&tasks, &edges).unwrap();
    for wire in &wiring.wires {
        let (output, input) = (wiring.slots[wire.from].output, wiring.slots[wire.to].input);
        assert_eq!((output, input), (EDGE_BYTES, EDGE_BYTES), "{wire:?}");
    }
}

/// A scan may feed reducers of different fan-ins: a COUNT(DISTINCT)'s, with an input a scan, and
/// those of the aggregates beside it, which take its groups too.
#[test]
fn a_task_feeds_consumers_of_64_and_of_65_inputs() {
    let (distinct, joining) = (65, 66);
    let tasks: Vec<_> = (1..=joining).map(task).collect();
    let mut edges = vec![edge(distinct, joining, Whole)];
    for scan in 1..=64 {
        edges.extend([
            edge(scan, distinct, Partition(0)),
            edge(scan, joining, Partition(1)),
        ]);
    }
    let wiring = wire(&tasks, &edges).unwrap();
    let inputs = |id: u32| wiring.tasks[id as usize - 1].inputs;
    assert_eq!([inputs(distinct), inputs(joining)], [64, 65]);
}

#[test]
fn graphs_the_ports_cannot_carry_are_refused() {
    let workers = |transport| ExecutionEdge {
        transport,
        ..edge(1, 2, Whole)
    };
    let (rpc, fetch) = (
        workers(EdgeTransport::DoRpcWcs),
        workers(EdgeTransport::DoFetchWcs),
    );
    let cases: [(&[ExecutionTask], &[ExecutionEdge], &str); 8] = [
        (&[task(1), task(2)], &[rpc], "planned for Workers"),
        (&[task(1), task(2)], &[fetch], "planned for Workers"),
        (&[task(1), task(1)], &[], "repeats a task id"),
        (&[task(1)], &[edge(1, 9, Whole)], "does not have"),
        (&[task(1)], &[edge(1, 1, Whole)], "feeds itself"),
        (
            &[task(1), task(2), task(3)],
            &[edge(1, 2, Whole), edge(1, 3, Whole)],
            "exactly one edge",
        ),
        (
            &[task(1), task(2)],
            &[edge(1, 2, Partition(0)), edge(1, 2, Partition(2))],
            "exactly one edge",
        ),
        (
            &[task(1), task(2)],
            &[edge(1, 2, Whole), edge(2, 1, Whole)],
            "cycle",
        ),
    ];
    for (tasks, edges, why) in cases {
        let err = wire(tasks, edges).unwrap_err();
        assert!(err.contains(why), "{why}: {err}");
    }
}
