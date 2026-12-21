use super::*;
use crate::program::stream_program::{plan_operator, OP_JOIN};
use crate::tasks::scan::combine::{route, RowHashes};
use crate::tasks::scan::program::{RowSend, Rows, ScanOutput};
use crate::tasks::scan::task::Written;
use crate::testutil::{drive_pool_growing, SLOT_BYTES};
use crate::transport::spill::RunParts;
use crate::transport::stream_pool::StreamPoolSession;
use wcol_data::catalog::{CatalogColumn, ColumnKind, Logical};
use wcol_data::error::ErrorClass;
use wcol_data::{IntValues, OwnedWcolBatch, RowBatchWcsEgress, RowBatchWcsIngress, WcolColumn};
use wcol_predicate::{CmpOp, Literal, Predicate};

const SLOT: usize = 16 << 10;

/// Probe key 0 and payload 1, build key 2 and payload 3: all integers.
fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str| CatalogColumn {
        name: name.into(),
        kind: ColumnKind::Number,
        physical: 2,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    ["pk", "pv", "bk", "bv"].map(column).to_vec()
}

fn program(build_ports: u32, probe_ports: u32, batch_rows: u32, send: RowSend) -> JoinProgram {
    JoinProgram {
        kind: JoinKind::Inner,
        build_ports,
        probe_ports,
        // The build side's producers number its columns 5 and 6.
        sides: [
            vec![Renamed { from: 5, to: 2 }, Renamed { from: 6, to: 3 }],
            vec![Renamed { from: 0, to: 0 }, Renamed { from: 1, to: 1 }],
        ],
        keys: vec![KeyPair { build: 2, probe: 0 }],
        batch_rows,
        catalog: catalog(),
        computed: Vec::new(),
        filter: Vec::new(),
        output: ScanOutput::Rows(Rows {
            columns: vec![0, 1, 2, 3],
            top_k: None,
            send,
        }),
    }
}

/// A side's rows: (key, payload), a `None` key NULL.
type Side = Vec<(Option<i64>, i64)>;

/// `rows` as a batch of key column `key` and payload column `key + 1`.
fn batch(rows: &[(Option<i64>, i64)], key: u32) -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    let keys = rows.iter().map(|(k, _)| k.unwrap_or(0)).collect();
    let present = rows.iter().map(|(k, _)| u8::from(k.is_some())).collect();
    batch.push_i64_column(key, keys, present);
    let values = rows.iter().map(|(_, v)| *v).collect();
    batch.push_i64_column(key + 1, values, vec![1; rows.len()]);
    batch.set_row_count(rows.len()).unwrap();
    batch
}

/// Each of `ports` producers' stream of its share of `rows`, in batches of at most three rows:
/// row frames then their end. A producer with no rows sends only its end.
fn streams(rows: &Side, ports: usize, key: u32) -> Vec<Vec<u8>> {
    (0..ports)
        .map(|port| {
            let mine: Side = rows.iter().copied().skip(port).step_by(ports).collect();
            let mut egress = RowBatchWcsEgress::new();
            for chunk in mine.chunks(3) {
                egress.push_batch(batch(chunk, key)).unwrap();
            }
            egress.push_end().unwrap();
            egress.drain_to_vec().unwrap()
        })
        .collect()
}

/// A joined row: probe key and payload, build key and payload.
type Joined = [i64; 4];

/// The nested-loop INNER join of `build` and `probe` on `=`: a NULL key matches nothing.
fn oracle(build: &Side, probe: &Side) -> Vec<Joined> {
    let mut rows = Vec::new();
    for &(pk, pv) in probe {
        for &(bk, bv) in build {
            if let (Some(p), Some(b)) = (pk, bk) {
                if p == b {
                    rows.push([p, pv, b, bv]);
                }
            }
        }
    }
    rows.sort_unstable();
    rows
}

/// The rows of row frames `bytes`, sorted.
fn joined_rows(bytes: &[u8]) -> Vec<Joined> {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(bytes).unwrap();
    ingress.finish_feed().unwrap();
    let mut rows = Vec::new();
    for batch in ingress.take_batches() {
        let mut views = Vec::new();
        let view = batch.view_with(&mut views);
        let column = |id: u32| {
            let found = view.columns.iter().find(|c| c.column() == id).unwrap();
            let WcolColumn::I64 { values, .. } = *found else {
                panic!("column {id} is integers");
            };
            values
        };
        let columns: [IntValues<'_>; 4] = [0, 1, 2, 3].map(column);
        for row in 0..view.row_count {
            rows.push(columns.map(|values| values.get(row)));
        }
    }
    rows.sort_unstable();
    rows
}

/// Run `task` alone over its ports' `inputs`, a quarter slot at a time, granting every growth:
/// each output port's bytes.
fn run(task: &mut JoinTask, inputs: &[Vec<u8>], outputs: usize) -> Vec<Vec<u8>> {
    let mut sent = vec![0usize; inputs.len()];
    let mut ended = vec![false; inputs.len()];
    let mut out = vec![Vec::new(); outputs];
    let mut slot = vec![0u8; SLOT];
    loop {
        match task.step().unwrap() {
            JoinAction::Write { port } => match task.write(port, &mut slot).unwrap() {
                Written::Bytes(n) => out[port as usize].extend_from_slice(&slot[..n]),
                Written::Held => panic!("a rows output holds no frame open"),
            },
            JoinAction::Input => {
                let port = (task.input_ports())
                    .find(|&port| !ended[port])
                    .expect("a port it reads has more");
                let rest = &inputs[port][sent[port]..];
                if rest.is_empty() {
                    ended[port] = true;
                    task.end(port).unwrap();
                } else {
                    let n = rest.len().min(SLOT / 4);
                    task.feed(port, &rest[..n]).unwrap();
                    sent[port] += n;
                }
            }
            JoinAction::Grow => task.grown(true).unwrap(),
            JoinAction::Progress => {}
            JoinAction::Finished => return out,
        }
    }
}

fn keyed(rows: &[(i64, i64)]) -> Side {
    rows.iter().map(|&(k, v)| (Some(k), v)).collect()
}

/// INNER joins on one integer key match a nested loop: keys on one side only, keys of many
/// rows on both sides, NULL keys on both, empty sides, and probe rows whose matches outnumber
/// a joined batch's rows.
#[test]
fn an_inner_join_matches_a_nested_loop() {
    let mut many_build: Side = (0..40).map(|i| (Some(i % 7), 100 + i)).collect();
    many_build.push((None, 999));
    let mut many_probe: Side = (0..50).map(|i| (Some(i % 11), 200 + i)).collect();
    many_probe.push((None, 998));
    let cases: Vec<(&str, Side, Side)> = vec![
        (
            "one to one",
            keyed(&[(1, 10), (2, 20)]),
            keyed(&[(2, 7), (1, 8), (3, 9)]),
        ),
        (
            "absent on each side",
            keyed(&[(5, 1), (6, 2)]),
            keyed(&[(7, 3), (8, 4)]),
        ),
        ("many to many", many_build, many_probe),
        (
            "negative and wide keys",
            keyed(&[(-1, 1), (1 << 40, 2), (i64::MIN, 3)]),
            keyed(&[(i64::MIN, 4), (1 << 40, 5), (-1, 6), (-1, 7)]),
        ),
        ("only NULL keys", vec![(None, 1)], vec![(None, 2)]),
        ("empty build", Vec::new(), keyed(&[(1, 1)])),
        ("empty probe", keyed(&[(1, 1)]), Vec::new()),
        ("both empty", Vec::new(), Vec::new()),
    ];
    for (name, build, probe) in cases {
        for (build_ports, probe_ports, batch_rows) in [(1, 1, 1024), (2, 3, 4), (3, 1, 1)] {
            let program = program(build_ports, probe_ports, batch_rows, RowSend::Coordinator);
            let mut task = JoinTask::open(&program, SLOT).unwrap();
            let mut inputs = streams(&build, build_ports as usize, 5);
            inputs.extend(streams(&probe, probe_ports as usize, 0));
            let out = run(&mut task, &inputs, 1);
            let at = format!("{name}, {build_ports} build and {probe_ports} probe ports");
            assert_eq!(joined_rows(&out[0]), oracle(&build, &probe), "{at}");
        }
    }
}

/// The joined rows its filter keeps are the oracle's that pass it.
#[test]
fn a_join_s_filter_keeps_the_joined_rows_that_pass() {
    let build: Side = (0..20).map(|i| (Some(i % 5), i)).collect();
    let probe: Side = (0..30).map(|i| (Some(i % 6), 100 + i)).collect();
    let mut program = program(2, 2, 8, RowSend::Coordinator);
    program.filter = vec![Predicate::Compare {
        column: 3,
        op: CmpOp::GtEq,
        value: Literal::Int(10),
    }];
    let mut task = JoinTask::open(&program, SLOT).unwrap();
    let mut inputs = streams(&build, 2, 5);
    inputs.extend(streams(&probe, 2, 0));
    let mut want = oracle(&build, &probe);
    want.retain(|row| row[3] >= 10);
    assert_eq!(joined_rows(&run(&mut task, &inputs, 1)[0]), want);
}

/// Joined rows sent on by the hash exchange (`RowSend::Hash`) reach the partition their key's
/// aggregate hash routes them to, as a scan's rows do: a join's output can feed another
/// exchange.
#[test]
fn joined_rows_go_on_through_the_hash_exchange() {
    let build: Side = (0..30).map(|i| (Some(i % 9), i)).collect();
    let probe: Side = (0..40).map(|i| (Some(i % 13), 100 + i)).collect();
    let send = RowSend::Hash {
        keys: vec![3],
        partitions: 4,
    };
    let mut task = JoinTask::open(&program(1, 2, 16, send), SLOT).unwrap();
    assert_eq!(task.ports(), 4);
    let mut inputs = streams(&build, 1, 5);
    inputs.extend(streams(&probe, 2, 0));
    let out = run(&mut task, &inputs, 4);
    let mut hashes = RowHashes::new(&[3], &catalog()).unwrap();
    let mut all = Vec::new();
    for (partition, bytes) in out.iter().enumerate() {
        if bytes.is_empty() {
            continue;
        }
        for row in joined_rows(bytes) {
            let one = batch(&[(Some(row[2]), row[3])], 2);
            let mut views = Vec::new();
            let hash = hashes.hash(&one.view_with(&mut views), &[0]).unwrap()[0];
            assert_eq!(route(hash, 4) as usize, partition, "{row:?}");
            all.push(row);
        }
    }
    all.sort_unstable();
    assert_eq!(all, oracle(&build, &probe));
}

/// The program travels as `OP_JOIN` and back unchanged. A join on two keys, on a text key or
/// on keys of two types is refused as the task opens.
#[test]
fn a_join_program_round_trips_and_refuses_keys_it_cannot_join() {
    let mut program = program(2, 3, 512, RowSend::Coordinator);
    program.filter = vec![Predicate::Compare {
        column: 1,
        op: CmpOp::Lt,
        value: Literal::Int(4),
    }];
    let bytes = encode_join_program(&program);
    let (op, mut body) = plan_operator(&bytes).unwrap();
    assert_eq!(op, OP_JOIN);
    assert_eq!(decode_join_program(&mut body).unwrap(), program);
    let mut two = program.clone();
    two.keys.push(KeyPair { build: 3, probe: 1 });
    let mut text = program.clone();
    text.catalog[2].kind = ColumnKind::Text;
    text.catalog[2].physical = 6;
    let mut types = program.clone();
    types.catalog[2].logical = Logical::Date;
    for refused in [two, text, types] {
        let Err(error) = JoinTask::open(&refused, SLOT) else {
            panic!("opened a join on {:?}", refused.keys);
        };
        assert_eq!(error.class(), ErrorClass::Refused, "{error}");
    }
}

/// In a stream pool the join reads only its build ports until each has ended: a probe port's
/// full slot waits, which holds its producer back. Driven as the host drives a pool, a slot at
/// a time with every growth granted, its rows are the oracle's.
#[test]
fn a_join_session_reads_its_probe_ports_only_after_its_build() {
    let build: Side = (0..900).map(|i| (Some(i % 40), i)).collect();
    let probe: Side = (0..700).map(|i| (Some(i % 50), 100 + i)).collect();
    let bytes = encode_join_program(&program(2, 2, 256, RowSend::Coordinator));
    let open = || {
        StreamPoolSession::open_graph(&bytes, 4, 1, SLOT_BYTES, SLOT_BYTES, 1, RunParts::Any)
            .unwrap()
    };
    let mut inputs = streams(&build, 2, 5);
    inputs.extend(streams(&probe, 2, 0));

    let mut held = open();
    let slot = &inputs[2][..inputs[2].len().min(SLOT_BYTES as usize)];
    // SAFETY: a free slot has `SLOT_BYTES` writable bytes until `input_commit`.
    let dst = unsafe { std::slice::from_raw_parts_mut(held.input_ptr(2), slot.len()) };
    dst.copy_from_slice(slot);
    held.input_commit(2, slot.len() as u32).unwrap();
    held.step(64);
    assert!(held.error().is_none(), "{:?}", held.error());
    assert_eq!(held.input_free(2), 0, "the probe slot waits for the build");

    let (out, _) = drive_pool_growing(open(), &inputs, |_| panic!("no spill"), |_| true).unwrap();
    assert_eq!(joined_rows(&out), oracle(&build, &probe));
}
