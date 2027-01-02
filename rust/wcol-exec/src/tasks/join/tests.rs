use super::*;
use crate::program::compute::{ColumnExpr, Computed};
use crate::program::error::tests::{assert_refuses_damage, assert_refuses_version};
use crate::program::stream_program::{plan_operator, OP_JOIN};
use crate::stream_pool::{PoolPorts, StreamPoolSession};
use crate::tasks::output::combine::{route, RowHashes};
use crate::tasks::output::Written;
use crate::tasks::scan::program::{Keep, RowSend, Rows, ScanOutput};
use crate::testutil::{drive_pool_growing, SLOT_BYTES};
use crate::transport::port_budget::Slots;
use crate::transport::spill::{HostAnswer, HostOp, Run, RunParts};
use std::collections::HashMap;
use std::sync::Arc;
use wcol_data::catalog::{CatalogColumn, Logical, PhysicalType};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{
    DictEntries, IntValues, OwnedColumn, OwnedWcolBatch, RowBatchWcsEgress, RowBatchWcsIngress,
    WcolColumn,
};
use wcol_predicate::{CmpOp, Literal, Predicate};

const KINDS: [JoinKind; 6] = [
    JoinKind::Inner,
    JoinKind::Full,
    JoinKind::Outer(Side::Build),
    JoinKind::Outer(Side::Probe),
    JoinKind::Semi,
    JoinKind::Anti,
];

const SLOT: usize = 16 << 10;

/// Probe key 0 and payload 1, build key 2 and payload 3, and 4, whether the probe payload is
/// less than the build's: all integers.
fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str| CatalogColumn {
        name: name.into(),
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    ["pk", "pv", "bk", "bv", "lt"].map(column).to_vec()
}

fn renamed<const N: usize>(columns: [(u32, u32); N]) -> Vec<Renamed> {
    columns.map(|(from, to)| Renamed { from, to }).to_vec()
}

fn program(build_ports: u32, probe_ports: u32, batch_rows: u32, send: RowSend) -> JoinProgram {
    JoinProgram {
        kind: JoinKind::Inner,
        build_ports,
        probe_ports,
        // The build side's producers number its columns 5 and 6.
        sides: Sides {
            build: renamed([(5, 2), (6, 3)]),
            probe: renamed([(0, 0), (1, 1)]),
        },
        keys: vec![KeyPair {
            build: 2,
            probe: 0,
            null_safe: false,
        }],
        residual: Vec::new(),
        batch_rows,
        catalog: catalog(),
        computed: Vec::new(),
        filter: Vec::new(),
        output: ScanOutput::Rows(Rows {
            columns: vec![0, 1, 2, 3],
            keep: Keep::All,
            send,
        }),
    }
}

/// A side's rows: (key, payload), a `None` key NULL.
type SideRows = Vec<(Option<i64>, i64)>;

/// `rows` as a batch of key column `key` and payload column `key + 1`.
fn batch(rows: &[(Option<i64>, i64)], key: u32) -> OwnedWcolBatch {
    let mut columns = Vec::new();
    let keys = rows.iter().map(|(k, _)| k.unwrap_or(0)).collect();
    let present = rows.iter().map(|(k, _)| u8::from(k.is_some())).collect();
    columns.push(OwnedColumn::i64(key, keys, present));
    let values = rows.iter().map(|(_, v)| *v).collect();
    columns.push(OwnedColumn::i64(key + 1, values, vec![1; rows.len()]));
    OwnedWcolBatch::of_columns(columns).unwrap()
}

/// Each of `ports` producers' stream of its share of `rows`, in batches of at most three rows:
/// row frames then their end. A producer with no rows sends only its end.
fn streams(rows: &SideRows, ports: usize, key: u32) -> Vec<Vec<u8>> {
    (0..ports)
        .map(|port| {
            let mine: SideRows = rows.iter().copied().skip(port).step_by(ports).collect();
            let mut egress = RowBatchWcsEgress::new();
            for chunk in mine.chunks(3) {
                egress.push_batch(batch(chunk, key)).unwrap();
            }
            egress.push_end().unwrap();
            egress.drain_to_vec().unwrap()
        })
        .collect()
}

/// A joined row's columns, in order, `None` NULL: probe key and payload, then build key and
/// payload; of a SEMI or ANTI join, the probe's alone.
type Joined = Vec<Option<i64>>;

/// The nested-loop INNER join of `build` and `probe` on `=`: a NULL key matches nothing.
fn oracle(build: &SideRows, probe: &SideRows) -> Vec<Joined> {
    oracle_of(JoinKind::Inner, build, probe, |_, _| true)
}

/// What a join of `kind` keeps of `build` and `probe` by a nested loop over their pairs of
/// equal keys (a NULL key matches nothing) whose probe and build payloads pass `residual`.
fn oracle_of(
    kind: JoinKind,
    build: &SideRows,
    probe: &SideRows,
    residual: fn(i64, i64) -> bool,
) -> Vec<Joined> {
    let pair = |&(bk, bv): &(Option<i64>, i64), &(pk, pv): &(Option<i64>, i64)| {
        pk.is_some() && bk == pk && residual(pv, bv)
    };
    let columns = |&(key, payload): &(Option<i64>, i64)| [key, Some(payload)];
    kept(kind, build, probe, pair, columns)
}

/// The rows a join of `kind` keeps, sorted: of the pairs of `build` and `probe` that are a `pair`,
/// and of each side's rows in none. `columns` gives a row's.
fn kept<T>(
    kind: JoinKind,
    build: &[T],
    probe: &[T],
    pair: impl Fn(&T, &T) -> bool,
    columns: impl Fn(&T) -> [Option<i64>; 2],
) -> Vec<Joined> {
    const NULLS: [Option<i64>; 2] = [None; 2];
    let matched = |p: &&T| build.iter().any(|b| pair(b, p));
    let build_alone = || {
        let alone = build.iter().filter(|b| !probe.iter().any(|p| pair(b, p)));
        alone.map(|b| [NULLS, columns(b)].concat())
    };
    let probe_alone = || {
        let alone = probe.iter().filter(|p| !matched(p));
        alone.map(|p| [columns(p), NULLS].concat())
    };
    let pairs = probe.iter().flat_map(|p| {
        let found = build.iter().filter(|b| pair(b, p));
        found.map(|b| [columns(p), columns(b)].concat())
    });
    let mut rows: Vec<Joined> = match kind {
        JoinKind::Inner => pairs.collect(),
        JoinKind::Outer(Side::Build) => pairs.chain(build_alone()).collect(),
        JoinKind::Outer(Side::Probe) => pairs.chain(probe_alone()).collect(),
        JoinKind::Full => pairs.chain(build_alone()).chain(probe_alone()).collect(),
        JoinKind::Semi => probe
            .iter()
            .filter(matched)
            .map(|p| columns(p).to_vec())
            .collect(),
        JoinKind::Anti => {
            let alone = probe.iter().filter(|p| !matched(p));
            alone.map(|p| columns(p).to_vec()).collect()
        }
    };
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
            let WcolColumn::I64 {
                values, present, ..
            } = *found
            else {
                panic!("column {id} is integers");
            };
            (values, present)
        };
        let mut ids: Vec<u32> = view.columns.iter().map(|c| c.column()).collect();
        ids.sort_unstable();
        let columns: Vec<(IntValues<'_>, &[u8])> = ids.into_iter().map(column).collect();
        for row in 0..view.row_count {
            let value = |(values, present): &(IntValues<'_>, &[u8])| {
                (present.get(row) != Some(&0)).then(|| values.get(row))
            };
            rows.push(columns.iter().map(value).collect());
        }
    }
    rows.sort_unstable();
    rows
}

/// Run `task` alone over its ports' `inputs`, a quarter slot at a time, granting every growth:
/// each output port's bytes.
fn run(task: &mut JoinTask, inputs: &[Vec<u8>], outputs: usize) -> Vec<Vec<u8>> {
    let (out, spilled) = run_within(task, inputs, outputs, u64::MAX).unwrap();
    assert_eq!(spilled, 0, "nothing was refused");
    out
}

/// [`run`], granting growths up to `room` bytes in all and serving the runs of the rows that
/// spill for the others: each output port's bytes, and the bytes spilled.
fn run_within(
    task: &mut JoinTask,
    inputs: &[Vec<u8>],
    outputs: usize,
    mut room: u64,
) -> WcolResult<(Vec<Vec<u8>>, u64)> {
    let mut sent = vec![0usize; inputs.len()];
    let mut ended = vec![false; inputs.len()];
    let mut out = vec![Vec::new(); outputs];
    let mut slot = vec![0u8; SLOT];
    let mut runs: HashMap<Run, Vec<u8>> = HashMap::new();
    loop {
        match task.step()? {
            JoinAction::Write { port } => match task.write(port, &mut slot)? {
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
                    task.end(port)?;
                } else {
                    let n = rest.len().min(SLOT / 4);
                    task.feed(port, &rest[..n])?;
                    sent[port] += n;
                }
            }
            JoinAction::Host => {
                let answer = match task.growth() {
                    Some(plan) => {
                        let ok = plan.bytes() <= room;
                        room -= if ok { plan.extra_bytes } else { 0 };
                        HostAnswer::growth(ok)
                    }
                    None => {
                        serve_run(task, &mut runs);
                        HostAnswer::run(true)
                    }
                };
                task.complete(answer)?;
            }
            JoinAction::Progress => {}
            JoinAction::Finished => {
                return Ok((out, runs.values().map(|run| run.len() as u64).sum()))
            }
        }
    }
}

/// Serve the run operation `task` waits on from `runs`.
fn serve_run(task: &mut JoinTask, runs: &mut HashMap<Run, Vec<u8>>) {
    let spill = task.spilling().unwrap();
    match spill.host().op() {
        Some(HostOp::Put(put)) => {
            let bytes = spill.upload();
            runs.entry(put.run).or_default().extend_from_slice(bytes);
        }
        Some(HostOp::Read(read)) => {
            let from = &runs[&read.run][read.offset as usize..];
            task.spill_mut()
                .read_into()
                .unwrap()
                .copy_from_slice(&from[..read.length as usize]);
        }
        op => assert_eq!(op, Some(HostOp::Commit)),
    }
}

fn keyed(rows: &[(i64, i64)]) -> SideRows {
    rows.iter().map(|&(k, v)| (Some(k), v)).collect()
}

/// INNER joins on one integer key match a nested loop: keys on one side only, keys of many
/// rows on both sides, NULL keys on both, empty sides, and probe rows whose matches outnumber
/// a joined batch's rows.
#[test]
fn an_inner_join_matches_a_nested_loop() {
    let mut many_build: SideRows = (0..40).map(|i| (Some(i % 7), 100 + i)).collect();
    many_build.push((None, 999));
    let mut many_probe: SideRows = (0..50).map(|i| (Some(i % 11), 200 + i)).collect();
    many_probe.push((None, 998));
    let cases: Vec<(&str, SideRows, SideRows)> = vec![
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
            let mut task = JoinTask::open(&program, SLOT, RunParts::Any).unwrap();
            let mut inputs = streams(&build, build_ports as usize, 5);
            inputs.extend(streams(&probe, probe_ports as usize, 0));
            let out = run(&mut task, &inputs, 1);
            let at = format!("{name}, {build_ports} build and {probe_ports} probe ports");
            assert_eq!(joined_rows(&out[0]), oracle(&build, &probe), "{at}");
        }
    }
}

/// `program` as a join of `kind`: SEMI and ANTI send the probe columns alone. With
/// `residual`, a pair matches only if its probe payload is less than its build payload.
fn of_kind(mut program: JoinProgram, kind: JoinKind, residual: bool) -> JoinProgram {
    program.kind = kind;
    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        program.output = ScanOutput::Rows(Rows {
            columns: vec![0, 1],
            keep: Keep::All,
            send: RowSend::Coordinator,
        });
    }
    if residual {
        program.computed = vec![Computed {
            id: 4,
            expr: ColumnExpr::Compare {
                op: CmpOp::Lt,
                left: 1,
                right: 3,
            },
        }];
        program.residual = vec![Predicate::Compare {
            column: 4,
            op: CmpOp::Eq,
            value: Literal::Int(1),
        }];
    }
    program
}

/// Joins of every kind, outer ones of either side, with and without a residual that rejects some
/// pairs, match a nested loop: keys absent on either side, NULL keys on both, a build key of many
/// rows, empty sides, and no key matched at all.
#[test]
fn each_kind_of_join_matches_a_nested_loop() {
    let mut mixed_build: SideRows = (0..40).map(|i| (Some(i % 7), (i * 13) % 50)).collect();
    mixed_build.push((None, 5));
    let mut mixed_probe: SideRows = (0..50).map(|i| (Some(i % 11), (i * 7) % 50)).collect();
    mixed_probe.push((None, 1));
    let many: SideRows = (0..30).map(|i| (Some(1), i)).collect();
    let cases: Vec<(&str, SideRows, SideRows)> = vec![
        ("mixed", mixed_build, mixed_probe),
        (
            "a build key of many rows",
            many,
            keyed(&[(1, 3), (1, 40), (2, 0)]),
        ),
        (
            "no key matched",
            keyed(&[(1, 9), (2, 9)]),
            keyed(&[(3, 1), (4, 1)]),
        ),
        (
            "only NULL keys",
            vec![(None, 9)],
            vec![(None, 2), (None, 3)],
        ),
        ("empty build", Vec::new(), keyed(&[(1, 1), (2, 2)])),
        ("empty probe", keyed(&[(1, 1)]), Vec::new()),
        ("both empty", Vec::new(), Vec::new()),
    ];
    for (name, build, probe) in &cases {
        for kind in KINDS {
            for residual in [false, true] {
                let pass: fn(i64, i64) -> bool = match residual {
                    true => |pv, bv| pv < bv,
                    false => |_, _| true,
                };
                let want = oracle_of(kind, build, probe, pass);
                for (build_ports, probe_ports, batch_rows) in [(1, 1, 1024), (2, 3, 4), (3, 1, 1)] {
                    let program =
                        program(build_ports, probe_ports, batch_rows, RowSend::Coordinator);
                    let program = of_kind(program, kind, residual);
                    let mut task = JoinTask::open(&program, SLOT, RunParts::Any).unwrap();
                    let mut inputs = streams(build, build_ports as usize, 5);
                    inputs.extend(streams(probe, probe_ports as usize, 0));
                    let out = run(&mut task, &inputs, 1);
                    let at = format!(
                        "{name}, {kind:?}, residual {residual}, {build_ports} build and \
                         {probe_ports} probe ports, batches of {batch_rows}"
                    );
                    assert_eq!(joined_rows(&out[0]), want, "{at}");
                }
            }
        }
    }
}

/// The joined rows its filter keeps are the oracle's that pass it.
#[test]
fn a_join_s_filter_keeps_the_joined_rows_that_pass() {
    let build: SideRows = (0..20).map(|i| (Some(i % 5), i)).collect();
    let probe: SideRows = (0..30).map(|i| (Some(i % 6), 100 + i)).collect();
    let mut program = program(2, 2, 8, RowSend::Coordinator);
    program.filter = vec![Predicate::Compare {
        column: 3,
        op: CmpOp::GtEq,
        value: Literal::Int(10),
    }];
    let mut task = JoinTask::open(&program, SLOT, RunParts::Any).unwrap();
    let mut inputs = streams(&build, 2, 5);
    inputs.extend(streams(&probe, 2, 0));
    let mut want = oracle(&build, &probe);
    want.retain(|row| row[3] >= Some(10));
    assert_eq!(joined_rows(&run(&mut task, &inputs, 1)[0]), want);
}

/// Joined rows sent on by the hash exchange (`RowSend::Hash`) reach the partition their key's
/// aggregate hash routes them to, as a scan's rows do: a join's output can feed another
/// exchange.
#[test]
fn joined_rows_go_on_through_the_hash_exchange() {
    let build: SideRows = (0..30).map(|i| (Some(i % 9), i)).collect();
    let probe: SideRows = (0..40).map(|i| (Some(i % 13), 100 + i)).collect();
    let send = RowSend::Hash {
        keys: vec![3],
        partitions: 4,
        tells: None,
    };
    let mut task = JoinTask::open(&program(1, 2, 16, send), SLOT, RunParts::Any).unwrap();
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
            let one = batch(&[(row[2], row[3].unwrap())], 2);
            let mut views = Vec::new();
            let hash = hashes.hash(&one.view_with(&mut views), &[0]).unwrap()[0];
            assert_eq!(route(hash, 4) as usize, partition, "{row:?}");
            all.push(row);
        }
    }
    all.sort_unstable();
    assert_eq!(all, oracle(&build, &probe));
}

/// The program travels as `OP_JOIN` and back unchanged. A join on keys of two types, an
/// integer and a text, or DECIMALs of two scales, or a float, is refused as the task opens.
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
    let decode = |bytes: &[u8]| Ok(decode_join_program(&mut plan_operator(bytes)?.1)?);
    assert_refuses_damage("join program", &bytes, decode);
    assert_refuses_version("join program", &bytes, decode);
    for kind in KINDS {
        let program = of_kind(program.clone(), kind, false);
        let bytes = encode_join_program(&program);
        let (_, mut body) = plan_operator(&bytes).unwrap();
        assert_eq!(decode_join_program(&mut body).unwrap(), program);
    }
    let decimals = |scales: [u8; 2]| {
        let mut program = program.clone();
        for ((column, precision), scale) in [(0, 9), (2, 15)].into_iter().zip(scales) {
            program.catalog[column].logical = Logical::Decimal { precision, scale };
        }
        program
    };
    assert!(JoinTask::open(&decimals([2, 2]), SLOT, RunParts::Any).is_ok());
    let mut text = program.clone();
    text.catalog[2].physical = PhysicalType::ByteArray;
    let mut types = program.clone();
    types.catalog[2].logical = Logical::Date;
    let mut float = program.clone();
    float.catalog[0].physical = PhysicalType::Double;
    float.catalog[2].physical = PhysicalType::Double;
    for refused in [text, types, float, decimals([2, 4])] {
        let Err(error) = JoinTask::open(&refused, SLOT, RunParts::Any) else {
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
    let build: SideRows = (0..900).map(|i| (Some(i % 40), i)).collect();
    let probe: SideRows = (0..700).map(|i| (Some(i % 50), 100 + i)).collect();
    let bytes = encode_join_program(&program(2, 2, 256, RowSend::Coordinator));
    let open = || {
        StreamPoolSession::open_graph(
            &bytes,
            PoolPorts {
                inputs: 4,
                outputs: 1,
                slots: Slots {
                    input: SLOT_BYTES as usize,
                    output: SLOT_BYTES as usize,
                },
            },
            1,
            RunParts::Any,
        )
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

/// A side's row of a key of three parts, an integer and two texts, `None` NULL, and its
/// payload.
type Row3 = (Option<i64>, Option<&'static str>, Option<&'static str>, i64);

/// `rows` as a batch of the integer part, payload, and text parts `columns`, each text part of
/// one dictionary of `texts`, its entries in their order.
fn batch3(rows: &[Row3], columns: [u32; 4], texts: &[&str]) -> OwnedWcolBatch {
    let mut made = Vec::new();
    let ints = rows.iter().map(|row| row.0.unwrap_or(0)).collect();
    made.push(OwnedColumn::i64(
        columns[0],
        ints,
        rows.iter().map(|r| u8::from(r.0.is_some())).collect(),
    ));
    made.push(OwnedColumn::i64(
        columns[1],
        rows.iter().map(|r| r.3).collect(),
        vec![1; rows.len()],
    ));
    let mut ends = Vec::new();
    let mut bytes = Vec::new();
    for text in texts {
        bytes.extend_from_slice(text.as_bytes());
        ends.push(bytes.len() as u32);
    }
    for at in [2, 3] {
        let part = |r: &Row3| if at == 2 { r.1 } else { r.2 };
        let id =
            |text: Option<&str>| text.map_or(0, |t| texts.iter().position(|&e| e == t).unwrap());
        let dict = DictEntries::Bytes {
            ends: Arc::from(ends.clone()),
            bytes: Arc::from(bytes.clone()),
        };
        let ids = rows.iter().map(|r| id(part(r)) as u32).collect();
        let present = rows.iter().map(|r| u8::from(part(r).is_some())).collect();
        made.push(OwnedColumn::dict_id(columns[at], ids, present, dict));
    }
    OwnedWcolBatch::of_columns(made).unwrap()
}

/// The texts of the three-part keys: the empty text, and texts whose concatenations agree.
const TEXTS: [&str; 7] = ["", "a", "ab", "b", "abc", "c", "bc"];

/// Each of `ports` producers' stream of its share of `rows`, in batches of three rows, each
/// producer's text parts of a dictionary of its own: [`TEXTS`] rotated by its port.
fn streams3(rows: &[Row3], ports: usize, columns: [u32; 4]) -> Vec<Vec<u8>> {
    (0..ports)
        .map(|port| {
            let mine: Vec<Row3> = rows.iter().copied().skip(port).step_by(ports).collect();
            let mut texts = TEXTS.to_vec();
            texts.rotate_left(port * 3 % TEXTS.len());
            let mut egress = RowBatchWcsEgress::new();
            for chunk in mine.chunks(3) {
                egress.push_batch(batch3(chunk, columns, &texts)).unwrap();
            }
            egress.push_end().unwrap();
            egress.drain_to_vec().unwrap()
        })
        .collect()
}

/// Composite keys of an integer and two texts match a nested loop for every kind of join,
/// each part compared by `=` or NULL-safe: NULL in one part, the empty text against NULL,
/// texts whose concatenations agree (`ab`, `c` against `a`, `bc`), and each producer's texts
/// of a dictionary of its own.
#[test]
fn composite_text_and_null_safe_keys_match_a_nested_loop() {
    let text = |i: usize, skip: usize| (!i.is_multiple_of(skip)).then_some(TEXTS[i % TEXTS.len()]);
    let mut build: Vec<Row3> = (0..60usize)
        .map(|i| {
            let int = (!i.is_multiple_of(11)).then_some((i % 3) as i64);
            (int, text(i, 5), text(i * 3, 13), 1000 + i as i64)
        })
        .collect();
    build.push((Some(1), Some("ab"), Some("c"), 2000));
    let mut probe: Vec<Row3> = (0..80usize)
        .map(|i| {
            let int = (!i.is_multiple_of(7)).then_some((i % 4) as i64);
            (int, text(i * 5, 6), text(i, 9), 3000 + i as i64)
        })
        .collect();
    probe.push((Some(1), Some("a"), Some("bc"), 4000));
    probe.push((Some(1), Some("ab"), Some("c"), 4001));
    // The catalog's columns 5 to 8: the probe's text parts, then the build's.
    let mut catalog = catalog();
    for name in ["ps", "pt", "bs", "bt"] {
        let mut column = catalog[0].clone();
        (column.name, column.physical) = (name.into(), PhysicalType::ByteArray);
        catalog.push(column);
    }
    for null_safe in [[false; 3], [false, true, false], [true; 3]] {
        let equal = |a: Option<&str>, b: Option<&str>, safe: bool| match (a, b) {
            (Some(a), Some(b)) => a == b,
            (None, None) => safe,
            _ => false,
        };
        for kind in KINDS {
            let pair = |&(bi, bs, bt, _): &Row3, &(pi, ps, pt, _): &Row3| {
                let int = |v: Option<i64>| v.map(|v| v.to_string());
                equal(int(pi).as_deref(), int(bi).as_deref(), null_safe[0])
                    && equal(ps, bs, null_safe[1])
                    && equal(pt, bt, null_safe[2])
            };
            let columns = |&(int, .., payload): &Row3| [int, Some(payload)];
            let want = kept(kind, &build, &probe, pair, columns);
            for (build_ports, probe_ports, batch_rows) in [(1, 1, 1024), (2, 3, 4)] {
                let mut program = of_kind(
                    program(build_ports, probe_ports, batch_rows, RowSend::Coordinator),
                    kind,
                    false,
                );
                program.catalog = catalog.clone();
                program.sides = Sides {
                    build: renamed([(10, 2), (11, 3), (12, 7), (13, 8)]),
                    probe: renamed([(0, 0), (1, 1), (2, 5), (3, 6)]),
                };
                program.keys = [(2, 0), (7, 5), (8, 6)]
                    .iter()
                    .zip(null_safe)
                    .map(|(&(build, probe), null_safe)| KeyPair {
                        build,
                        probe,
                        null_safe,
                    })
                    .collect();
                let mut task = JoinTask::open(&program, SLOT, RunParts::Any).unwrap();
                let mut inputs = streams3(&build, build_ports as usize, [10, 11, 12, 13]);
                inputs.extend(streams3(&probe, probe_ports as usize, [0, 1, 2, 3]));
                let out = run(&mut task, &inputs, 1);
                let at = format!(
                    "{kind:?}, NULL-safe {null_safe:?}, {build_ports} build and {probe_ports} \
                     probe ports"
                );
                assert_eq!(joined_rows(&out[0]), want, "{at}");
            }
        }
    }
}

/// Refused room, a join of each kind spills both sides and sends the rows it does with room for
/// all: with keys on one side only, keys of several rows, NULL keys on both sides, a residual,
/// and a build side whose parts are split again. So it does granted some room, its table's or not.
#[test]
fn a_join_with_no_room_spills_and_sends_the_same_rows() {
    let side = |n: i64, keys: i64, step: i64| -> SideRows {
        let key = |i: i64| (i % 97 != 0).then_some(i * step % keys);
        (0..n).map(|i| (key(i), i % 1000)).collect()
    };
    let (small, probe) = (side(9_000, 7_001, 3), side(12_000, 9_001, 5));
    let large = side(90_000, 70_001, 3);
    for (build, kinds) in [
        (&small, &KINDS[..]),
        (&large, &[JoinKind::Full, JoinKind::Outer(Side::Build)]),
    ] {
        let mut inputs = streams(build, 2, 5);
        inputs.extend(streams(&probe, 2, 0));
        for &kind in kinds {
            for residual in [false, true] {
                let program = program(2, 2, 1024, RowSend::Coordinator);
                let program = of_kind(program, kind, residual);
                let open = || JoinTask::open(&program, SLOT, RunParts::Any).unwrap();
                let want = joined_rows(&run(&mut open(), &inputs, 1)[0]);
                for room in [0, 700 << 10] {
                    let at = format!("{kind:?}, residual {residual}, {room} bytes");
                    let (out, spilled) = run_within(&mut open(), &inputs, 1, room).unwrap();
                    assert!(joined_rows(&out[0]) == want, "{at}");
                    assert!(spilled > 0, "{at} spilled nothing");
                }
            }
        }
    }
}

/// A build side's text that only the output reads comes to each joined row as its own: of few
/// texts, sent as ids of one dictionary, and of more than a table makes ids of; NULL in some
/// build rows, and in a row no build row matches; its producers' batches plain; and the join a
/// part at a time once it spills, whose tables would each number the texts anew.
#[test]
fn a_build_side_s_texts_reach_the_rows_they_join() {
    const ROWS: i64 = 20_000;
    let side =
        |n: i64, step: i64| -> SideRows { (0..n).map(|i| (Some(i * step % 24_001), i)).collect() };
    let (build, probe) = (side(ROWS, 3), side(ROWS, 5));
    let mut catalog = catalog();
    let mut column = catalog[0].clone();
    (column.name, column.physical) = ("text".into(), PhysicalType::ByteArray);
    catalog.push(column);
    for texts in [7, ROWS] {
        // A build row's text, by its payload.
        let text = |payload: i64| (payload % 11 != 0).then(|| format!("text {}", payload % texts));
        let build_streams = (0..2).map(|port| {
            let mine: SideRows = build.iter().copied().skip(port).step_by(2).collect();
            let mut egress = RowBatchWcsEgress::new();
            for chunk in mine.chunks(500) {
                let of: Vec<Option<String>> = chunk.iter().map(|&(_, v)| text(v)).collect();
                let (mut offsets, mut bytes) = (vec![0], Vec::new());
                for text in &of {
                    bytes.extend_from_slice(text.as_deref().unwrap_or("").as_bytes());
                    offsets.push(bytes.len() as u32);
                }
                let present = of.iter().map(|text| u8::from(text.is_some())).collect();
                let mut rows = batch(chunk, 5);
                let column = OwnedColumn::utf8(7, offsets, bytes, present);
                rows.append_columns(OwnedWcolBatch::of_columns(vec![column]).unwrap())
                    .unwrap();
                egress.push_batch(rows).unwrap();
            }
            egress.push_end().unwrap();
            egress.drain_to_vec().unwrap()
        });
        let inputs: Vec<_> = build_streams.chain(streams(&probe, 2, 0)).collect();
        for kind in [
            JoinKind::Inner,
            JoinKind::Full,
            JoinKind::Outer(Side::Build),
            JoinKind::Outer(Side::Probe),
        ] {
            let mut program = program(2, 2, 1024, RowSend::Coordinator);
            program.kind = kind;
            program.catalog = catalog.clone();
            program.sides.build.push(Renamed { from: 7, to: 5 });
            program.output = ScanOutput::Rows(Rows {
                columns: vec![3, 5],
                keep: Keep::All,
                send: RowSend::Coordinator,
            });
            let mut want: Vec<_> = oracle_by_key(kind, &build, &probe)
                .map(|payload| (payload, payload.and_then(text)))
                .collect();
            want.sort_unstable();
            for room in [u64::MAX, 0] {
                let at = format!("{texts} texts, {kind:?}, {room} bytes");
                let mut task = JoinTask::open(&program, SLOT, RunParts::Any).unwrap();
                let (out, spilled) = run_within(&mut task, &inputs, 1, room).unwrap();
                assert_eq!(spilled > 0, room == 0, "{at}");
                let (mut got, ids) = payloads_and_texts(&out[0]);
                got.sort_unstable();
                assert!(got == want, "{at}");
                assert_eq!(ids, texts == 7 && room > 0, "{at}: sent as ids");
            }
        }
    }
}

/// The build payload of each row of a join of `kind`, by a map of the build rows' keys, each of
/// one row; `None` for a probe row of no match.
fn oracle_by_key(
    kind: JoinKind,
    build: &SideRows,
    probe: &SideRows,
) -> impl Iterator<Item = Option<i64>> {
    let mut left: HashMap<Option<i64>, i64> = build.iter().copied().collect();
    assert_eq!(left.len(), build.len(), "a build key of one row");
    let mut rows: Vec<_> = probe.iter().map(|(key, _)| left.remove(key)).collect();
    match kind {
        JoinKind::Outer(Side::Probe) => {}
        JoinKind::Full => rows.extend(left.into_values().map(Some)),
        _ => {
            rows.retain(Option::is_some);
            if kind == JoinKind::Outer(Side::Build) {
                rows.extend(left.into_values().map(Some));
            }
        }
    }
    rows.into_iter()
}

type PayloadAndText = (Option<i64>, Option<String>);

/// Columns 3 and 5 of the rows of row frames `bytes`, and whether any texts came as ids: a
/// stream sends rows plain until they are as many as their dictionary's entries.
fn payloads_and_texts(bytes: &[u8]) -> (Vec<PayloadAndText>, bool) {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(bytes).unwrap();
    ingress.finish_feed().unwrap();
    let (mut rows, mut ids) = (Vec::new(), false);
    for batch in ingress.take_batches() {
        let mut views = Vec::new();
        let view = batch.view_with(&mut views);
        let column = |id: u32| view.columns.iter().find(|c| c.column() == id).unwrap();
        let WcolColumn::I64 {
            values, present, ..
        } = *column(3)
        else {
            panic!("payloads are integers");
        };
        let texts = column(5);
        ids |= matches!(texts, WcolColumn::DictId { .. });
        rows.extend((0..view.row_count).map(|row| {
            let text = (texts.present()[row] != 0)
                .then(|| String::from_utf8(texts.text(row).to_vec()).unwrap());
            ((present[row] != 0).then(|| values.get(row)), text)
        }));
    }
    (rows, ids)
}

/// Rows of one key have nowhere to go, but only one side's must fit: with no room, a join that may
/// build either side of a part sends the rows it does with room for all, whichever side has a key
/// of many rows. A SEMI or ANTI join needs its build side's to fit, and any join one side's.
#[test]
fn only_one_side_s_rows_of_a_key_must_fit() {
    let many: SideRows = (0..20_000)
        .map(|i| (Some(if i % 10 == 0 { i } else { 7 }), i % 1000))
        .collect();
    let few: SideRows = (0..5_000).map(|i| (Some(i), i % 1000)).collect();
    let joined = |kind, build, probe, residual, room| {
        let mut inputs = streams(build, 2, 5);
        inputs.extend(streams(probe, 2, 0));
        let program = of_kind(program(2, 2, 1024, RowSend::Coordinator), kind, residual);
        let mut task = JoinTask::open(&program, SLOT, RunParts::Any).unwrap();
        run_within(&mut task, &inputs, 1, room)
            .map(|(out, spilled)| (joined_rows(&out[0]), spilled))
    };
    for kind in KINDS {
        for residual in [false, true] {
            for (build, probe) in [(&many, &few), (&few, &many)] {
                let at = format!("{kind:?}, residual {residual}, {} build rows", build.len());
                let within = joined(kind, build, probe, residual, 0);
                if build.len() == many.len() && matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                    assert_eq!(within.unwrap_err().class(), ErrorClass::Refused, "{at}");
                    continue;
                }
                let (rows, spilled) = within.unwrap();
                let (want, _) = joined(kind, build, probe, residual, u64::MAX).unwrap();
                assert!(rows == want, "{at}");
                assert!(spilled > 0, "{at} spilled nothing");
            }
        }
        let refused = joined(kind, &many, &many, false, 0).unwrap_err();
        assert_eq!(
            refused.class(),
            ErrorClass::Refused,
            "{kind:?}: {refused:?}"
        );
    }
}

/// Build rows whose key matches nothing are not held, but sent as they come if the join keeps them:
/// any number of them take no room and spill nothing. A key compared NULL-safe does match, so its
/// rows are held.
#[test]
fn build_rows_of_no_key_take_no_room() {
    let build: SideRows = (0..100_000)
        .map(|i| ((i % 1000 == 0).then_some(i), i % 1000))
        .collect();
    let probe: SideRows = (0..500).map(|i| ((i != 0).then_some(i * 100), i)).collect();
    let mut inputs = streams(&build, 2, 5);
    inputs.extend(streams(&probe, 2, 0));
    for kind in KINDS {
        let mut program = of_kind(program(2, 2, 1024, RowSend::Coordinator), kind, false);
        let mut within = |null_safe| {
            program.keys[0].null_safe = null_safe;
            let mut task = JoinTask::open(&program, SLOT, RunParts::Any).unwrap();
            run_within(&mut task, &inputs, 1, 0)
        };
        let (out, spilled) = within(false).unwrap();
        assert_eq!(spilled, 0, "{kind:?}");
        assert!(
            joined_rows(&out[0]) == oracle_of(kind, &build, &probe, |_, _| true),
            "{kind:?}"
        );
        // The probe row of no key pairs with 99,900 build rows.
        match (kind, within(true)) {
            (JoinKind::Semi | JoinKind::Anti, held) => {
                assert_eq!(held.unwrap_err().class(), ErrorClass::Refused, "{kind:?}");
            }
            (_, held) => assert!(held.unwrap().1 > 0, "{kind:?}"),
        }
    }
}

/// A long text, of an entry or a row that a join copies for each row it is joined to.
const LONG: &str = match std::str::from_utf8(&[b'x'; 8 << 10]) {
    Ok(text) => text,
    Err(_) => unreachable!(),
};

/// The rows and the text of row frames `bytes`.
fn rows_and_text(bytes: &[u8]) -> (usize, usize) {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(bytes).unwrap();
    ingress.finish_feed().unwrap();
    let batches = ingress.take_batches();
    batches.iter().fold((0, 0), |(rows, text), batch| {
        let mut views = Vec::new();
        let view = batch.view_with(&mut views);
        (rows + view.row_count, text + view.text_bytes(None))
    })
}

/// The build and probe rows of a join, the kinds of join, and the rows each gives.
type Case = (Vec<Row3>, Vec<Row3>, &'static [JoinKind], usize);

/// A long text of either side is joined to many rows with no room but the floor's, though a batch
/// of the join's most rows would hold it as many times: of a row with many matches, and of rows
/// that share it and match nothing.
#[test]
fn a_long_text_joined_to_many_rows_needs_no_more_room() {
    const ROWS: usize = 1000;
    let one = |text| vec![(Some(1), text, None, 0)];
    let many = |text| vec![(Some(1), text, None, 0); ROWS];
    let other = vec![(Some(2), None, None, 0)];
    let mut catalog = catalog();
    for name in ["ps", "pt", "bs", "bt"] {
        let mut column = catalog[0].clone();
        (column.name, column.physical) = (name.into(), PhysicalType::ByteArray);
        catalog.push(column);
    }
    let matched: &[JoinKind] = &[
        JoinKind::Inner,
        JoinKind::Outer(Side::Build),
        JoinKind::Outer(Side::Probe),
        JoinKind::Full,
    ];
    let cases: [Case; 5] = [
        (one(Some(LONG)), many(None), matched, ROWS),
        (many(None), one(Some(LONG)), matched, ROWS),
        (
            other.clone(),
            many(Some(LONG)),
            &[JoinKind::Outer(Side::Probe)],
            ROWS,
        ),
        (many(Some(LONG)), other.clone(), &[JoinKind::Full], ROWS + 1),
        (
            many(Some(LONG)),
            other,
            &[JoinKind::Outer(Side::Build)],
            ROWS,
        ),
    ];
    for (at, (build, probe, kinds, rows)) in cases.iter().enumerate() {
        for &kind in *kinds {
            let mut program = program(1, 1, 32_768, RowSend::Coordinator);
            program.kind = kind;
            program.catalog = catalog.clone();
            program.sides = Sides {
                build: renamed([(10, 2), (11, 3), (12, 7), (13, 8)]),
                probe: renamed([(0, 0), (1, 1), (2, 5), (3, 6)]),
            };
            program.output = ScanOutput::Rows(Rows {
                columns: vec![0, 5, 2, 7],
                keep: Keep::All,
                send: RowSend::Coordinator,
            });
            let stream = |rows: &[Row3], columns| {
                let mut egress = RowBatchWcsEgress::new();
                egress
                    .push_batch(batch3(rows, columns, &["", LONG]))
                    .unwrap();
                egress.push_end().unwrap();
                egress.drain_to_vec().unwrap()
            };
            let inputs = [stream(build, [10, 11, 12, 13]), stream(probe, [0, 1, 2, 3])];
            let mut task = JoinTask::open(&program, SLOT, RunParts::Any).unwrap();
            // The last cases' build rows hold their text a row each, which has to have room.
            let room = if at >= 3 { 32 << 20 } else { 0 };
            let (out, _) = run_within(&mut task, &inputs, 1, room)
                .unwrap_or_else(|why| panic!("case {at}, {kind:?}: {why:?}"));
            assert_eq!(
                rows_and_text(&out[0]),
                (*rows, ROWS * LONG.len()),
                "case {at}, {kind:?}"
            );
        }
    }
}

/// A join's floor past what `usize` counts is refused, not a bug: its sizes are the plan's,
/// here slots as large as memory.
#[test]
fn a_join_s_floor_past_memory_is_refused() {
    let most = Slots {
        input: 0,
        output: usize::MAX,
    };
    let program = program(1, 1, 1024, RowSend::Coordinator);
    let refused = WcolError::from(task_bytes(&program, most, 2).unwrap_err());
    assert_eq!(refused.class(), ErrorClass::Refused);
    assert_eq!(
        refused.as_str(),
        "the scan task cannot open: the join's floor is larger than memory"
    );
}

/// More build rows than a table numbers are valid data past WCOL's limit: refused, not a bug.
#[test]
fn build_rows_past_a_table_s_count_are_refused() {
    let most = i32::MAX as usize;
    assert!(super::table::check_rows(most).is_ok());
    let refused = super::table::check_rows(most + 1).unwrap_err();
    assert_eq!(refused.class(), ErrorClass::Refused);
    assert_eq!(
        refused.as_str(),
        "a join task's build rows past an i32's count"
    );
}
