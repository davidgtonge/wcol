//! The stream pool running the reducer, driven as the TypeScript host drives it. Each run is
//! checked against every group of its scans, as an unranked resident reducer sends them; those
//! summaries are recorded (`testutil::assert_golden`). Where a test runs its input unranked, the
//! summary was recorded from the old engine's hash reducer, group for group.

use std::collections::{BTreeMap, HashMap, HashSet};

use wcol_aggregate::agg::Agg;
#[cfg(feature = "native")]
use wcol_aggregate::frame::{self, DecodeError, Origin};
#[cfg(feature = "native")]
use wcol_aggregate::stream::HEADER_BYTES;
use wcol_aggregate::Cut;
use wcol_data::error::{ErrorClass, WcolError};

use crate::program::error::tests::{assert_refuses_damage, changed};
use crate::program::stream_program::plan_operator;
use crate::program::types::AggKind;
use crate::program::Cursor;
use crate::stream_pool::{PoolPorts, StreamPoolSession, STEP_FAILED};
use crate::tasks::reduce::program::{
    decode_hash_reducer_program, encode_hash_reducer_body, HashReducerProgram, SpillTarget,
};
use crate::testutil::{
    self, agg, assert_golden, catalog, groups_of, scan, scans, wcs_frames, KeyPart, Query,
    SpillHost, GROUPS, INPUTS, OUTPUT_SLOT_BYTES, PRICE, REGION, SLOT_BYTES, STEP_WORK, URL, USER,
};
use crate::transport::port_budget::Slots;
#[cfg(feature = "native")]
use crate::transport::spill::{
    decode_run_put_open, decode_run_read_open, HostAnswer, SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT,
};
use crate::transport::spill::{RunParts, RUN_PART_BYTES};

#[derive(Clone, Copy)]
struct Run {
    query: Query,
    /// The spill target.
    spill: u64,
    fetch: Option<u64>,
    rank: Option<u32>,
}

fn program(run: Run) -> Vec<u8> {
    let program = HashReducerProgram {
        producer_count: INPUTS as u32,
        catalog: catalog(),
        group_by: run.query.group_by.to_vec(),
        aggregates: (run.query.aggregates)(),
        skip: 0,
        fetch: run.fetch,
        cut: run.rank.map_or(Cut::None, |rank| Cut::Rank(rank as usize)),
        ties: Vec::new(),
        spill: (SpillTarget::Bytes(run.spill), 2),
        emit_aggregates: None,
        having: None,
    };
    super::encode_program(&program)
}

/// The reducer config of `query`'s program.
fn reducer_config(query: Query) -> wcol_aggregate::Config {
    let program = program(Run { query, ..SPILLED });
    let (_, mut body) = plan_operator(&program).unwrap();
    let decoded = decode_hash_reducer_program(&mut body).unwrap();
    super::config(&decoded, 1, wcol_aggregate::stream::MAX_FRAME).unwrap()
}

/// Every cut reaches the reducer as it was planned, in the one word a rank alone had.
#[test]
fn a_cut_decodes_as_it_was_planned_at_one_length() {
    let planned = program(RESIDENT);
    let with = |cut| {
        let (_, mut body) = plan_operator(&planned).unwrap();
        let mut reducer = decode_hash_reducer_program(&mut body).unwrap();
        reducer.cut = cut;
        super::encode_program(&reducer)
    };
    for cut in [Cut::None, Cut::Any, Cut::Least, Cut::Rank(0), Cut::Rank(3)] {
        let program = with(cut);
        assert_eq!(program.len(), planned.len(), "{cut:?}");
        let (_, mut body) = plan_operator(&program).unwrap();
        assert_eq!(decode_hash_reducer_program(&mut body).unwrap().cut, cut);
    }
}

#[test]
fn a_damaged_reducer_program_is_refused() {
    let decode = |bytes: &[u8]| Ok(decode_hash_reducer_program(&mut plan_operator(bytes)?.1)?);
    let bytes = program(SPILLED);
    assert_refuses_damage("reducer program", &bytes, decode);
    // The aggregates sent, where they are not its own, end the program: without them it is whole.
    let mut sending = decode(&bytes).unwrap();
    sending.emit_aggregates = Some(sending.aggregates.clone());
    let sent = super::encode_program(&sending);
    for len in bytes.len() + 1..sent.len() {
        assert!(decode(&sent[..len]).is_err(), "cut at {len}");
    }
    // Damaged, they are refused or read as others: never as none, nor as the rest of it changed.
    for damaged in changed(&sent, bytes.len()) {
        if let Ok(mut read) = decode(&damaged) {
            assert!(read.emit_aggregates.is_some());
            read.emit_aggregates.clone_from(&sending.emit_aggregates);
            assert_eq!(read, sending);
        }
    }
}

/// A body another version laid out is refused, not read as this one's.
#[test]
fn a_program_of_another_version_is_refused() {
    let bytes = program(RESIDENT);
    let (_, mut planned) = plan_operator(&bytes).unwrap();
    let planned = decode_hash_reducer_program(&mut planned).unwrap();
    let mut body = Vec::new();
    encode_hash_reducer_body(&planned, &mut body);
    body[0] += 1;
    let refused = decode_hash_reducer_program(&mut Cursor::new(&body)).unwrap_err();
    assert!(refused.to_string().contains("version 2"), "{refused}");
}

/// A spill target encodes at one length, sized or not, so a program its host sizes is as long
/// as its planned one; a reducer whose host did not size its table does not open.
#[test]
fn a_spill_target_keeps_its_length_and_an_host_sharereducer_does_not_open() {
    let planned = program(RESIDENT);
    let with = |target| {
        let (_, mut body) = plan_operator(&planned).unwrap();
        let mut reducer = decode_hash_reducer_program(&mut body).unwrap();
        reducer.spill = (target, 2);
        super::encode_program(&reducer)
    };
    let (sized, host_share) = (
        with(SpillTarget::Bytes(16 << 20)),
        with(SpillTarget::HostShare),
    );
    assert_eq!(sized.len(), host_share.len());
    let (_, mut body) = plan_operator(&host_share).unwrap();
    let decoded = decode_hash_reducer_program(&mut body).unwrap();
    assert_eq!(decoded.spill, (SpillTarget::HostShare, 2));
    let parts = RunParts::Equal(RUN_PART_BYTES);
    let open = StreamPoolSession::open_graph(
        &host_share,
        PoolPorts {
            inputs: INPUTS as u32,
            outputs: 1,
            slots: Slots {
                input: 1 << 20,
                output: 1 << 20,
            },
        },
        1,
        parts,
    );
    let err = open
        .err()
        .expect("an unsized reducer refuses to open")
        .to_string();
    assert!(err.contains("Unsized"), "{err}");
}

/// Run `program` over `inputs`, `host` serving its spill and keeping its slots.
fn run_pool(
    program: &[u8],
    inputs: &[Vec<u8>],
    host: &mut SpillHost,
) -> Result<Vec<u8>, WcolError> {
    let (out, slots) = testutil::run_pool(program, inputs, |s| host.serve(s))?;
    host.slots = slots;
    Ok(out)
}

/// Every output group's key and, per aggregate, its count and the field merges and
/// finalisation read.
type Summary = BTreeMap<Vec<KeyPart>, Vec<(u64, Value)>>;

#[derive(Clone, Debug, PartialEq)]
enum Value {
    /// An integer, a float's bits, or 0 where nothing is read.
    Word(i128),
    /// A sketch's bytes.
    Sketch(Vec<u8>),
}

/// The groups of `bytes`, a reducer's output for `query`.
fn summarize(query: Query, bytes: &[u8]) -> Summary {
    let config = reducer_config(query);
    let mut summary = Summary::new();
    for (kind, payload) in wcs_frames(bytes) {
        if kind == wcol_aggregate::stream::FrameKind::Partial {
            for g in groups_of(config.schema.output(), payload) {
                let stats = config.schema.output().aggs().iter().zip(&g.stats);
                let stats = stats
                    .map(|(agg, s)| {
                        // Merges skip an empty state, so its value is never read.
                        let word = match agg {
                            _ if s.count == 0 => 0,
                            Agg::Count => 0,
                            Agg::SumInt => s.sum_i,
                            Agg::MinInt => s.min_i,
                            Agg::MaxInt => s.max_i,
                            Agg::SumFloat => s.sum_f.to_bits().into(),
                            Agg::MinFloat => s.min_f.to_bits().into(),
                            Agg::MaxFloat => s.max_f.to_bits().into(),
                            Agg::Sketch | Agg::MinText | Agg::MaxText => {
                                let bytes = s.held.clone().expect("a held state");
                                return (s.count, Value::Sketch(bytes));
                            }
                            Agg::Codeviation => unreachable!("no query here has one"),
                        };
                        (s.count, Value::Word(word))
                    })
                    .collect();
                assert!(summary.insert(g.key, stats).is_none(), "group sent twice");
            }
        }
    }
    summary
}

/// Unranked, `got` is every group. Ranked, it is `fetch` of them (all if fewer), and at least
/// that many from a reducer that spilled ([`SPILLED`]): it sends the top of each partition it
/// rebuilt, which the finaliser cuts again. No group left out has a higher count than the
/// `fetch`th of those kept; groups tied at the cutoff may go either way. Every group kept has
/// its states in `all`.
fn keeps(all: &Summary, got: &Summary, run: Run) -> bool {
    let Some(rank) = run.rank.map(|r| r as usize) else {
        return got == all;
    };
    let fetch = run.fetch.map_or(all.len(), |f| (f as usize).min(all.len()));
    let mut counts: Vec<_> = got.values().map(|stats| stats[rank].0).collect();
    counts.sort_unstable_by(|a, b| b.cmp(a));
    let least = counts.get(fetch.saturating_sub(1)).copied().unwrap_or(0);
    let sent = match run.spill == RESIDENT.spill {
        true => got.len() == fetch,
        false => got.len() >= fetch,
    };
    sent && got.iter().all(|(key, stats)| all.get(key) == Some(stats))
        && all
            .iter()
            .all(|(key, stats)| got.contains_key(key) || stats[rank].0 <= least)
}

const RESIDENT: Run = Run {
    query: GROUPS,
    spill: 16 << 20,
    fetch: None,
    rank: None,
};
/// The smallest target: the reducer's table holds a few hundred groups.
const SPILLED: Run = Run {
    spill: 1,
    ..RESIDENT
};

/// Every group of `query` over `inputs`, as an unranked resident reducer sends them: the
/// summary recorded as `name`.
fn all_groups(name: &str, query: Query, inputs: &[Vec<u8>]) -> Summary {
    let run = Run { query, ..RESIDENT };
    let output = run_pool(&program(run), inputs, &mut SpillHost::default()).unwrap();
    let all = summarize(query, &output);
    assert!(!all.is_empty());
    assert_golden(name, format!("{all:?}").as_bytes());
    all
}

/// `run` over `inputs`, against every group (recorded as `name`): the host it spilled to, and
/// the groups it sent.
fn compare(name: &str, run: Run, inputs: &[Vec<u8>]) -> (SpillHost, Summary) {
    let all = all_groups(name, run.query, inputs);
    let mut host = SpillHost::default();
    let output = run_pool(&program(run), inputs, &mut host).unwrap();
    let got = summarize(run.query, &output);
    assert!(
        keeps(&all, &got, run),
        "{} groups in all, {} sent",
        all.len(),
        got.len()
    );
    (host, got)
}

/// Output frames share slots: a slot is published short only when the next frame does not fit, so
/// no two neighbours would fit one. Only while the reducer waits on nothing but the slot, as a
/// resident reducer's output does.
fn assert_slots_are_packed(host: &SpillHost) {
    assert!(!host.slots.is_empty());
    for pair in host.slots.windows(2) {
        assert!(
            pair[0] + pair[1] > OUTPUT_SLOT_BYTES as usize,
            "slots of {:?} bytes",
            host.slots
        );
    }
}

/// Every run's parts are numbered from 1, equal and full but the last.
fn assert_parts_are_r2_shaped(host: &SpillHost) {
    let mut part_of: HashMap<&str, u32> = HashMap::new();
    for (key, part, last, len) in &host.puts {
        let expected = part_of.entry(key).or_insert(0);
        *expected += 1;
        assert_eq!(part, expected, "{key}");
        assert!(
            *last || *len == RUN_PART_BYTES,
            "{key} part {part} of {len} bytes"
        );
        assert!(*len > 0);
    }
}

/// On a host whose runs take parts of any size, the native host's, each spill write is a part
/// put from the reducer's own block: no part over a write, none last, and the same output.
#[test]
fn a_spilling_reducer_on_a_file_host_puts_each_write_as_a_part() {
    let inputs = scans(GROUPS, 4, 12_000);
    let mut r2 = SpillHost::default();
    let expected = run_pool(&program(SPILLED), &inputs, &mut r2).unwrap();
    let mut file = SpillHost::default();
    let serve = |s: &mut StreamPoolSession| file.serve(s);
    let (got, _) = testutil::run_pool_in(RunParts::Any, &program(SPILLED), &inputs, serve).unwrap();
    assert_eq!(got, expected);
    let io = reducer_config(GROUPS).io_bytes;
    assert!(file.puts.len() > r2.puts.len());
    assert!(file
        .puts
        .iter()
        .all(|&(_, _, last, len)| !last && (1..=io).contains(&len)));
    assert_eq!(file.commits, r2.commits);
}

/// A host whose I/O owns the block it writes from or reads into gets the same output: the block
/// moves out once an op, holds the part's bytes, and goes back once. A commit has none.
#[cfg(feature = "native")]
#[test]
fn a_spill_ops_block_moves_out_of_the_session_and_back() {
    let inputs = scans(GROUPS, 4, 12_000);
    let mut in_place = SpillHost::default();
    let serve = |s: &mut StreamPoolSession| in_place.serve(s);
    let (expected, _) =
        testutil::run_pool_in(RunParts::Any, &program(SPILLED), &inputs, serve).unwrap();
    let mut runs: HashMap<String, Vec<u8>> = HashMap::new();
    let mut commits = 0;
    let serve = |s: &mut StreamPoolSession| {
        let (op, plan) = (s.spill_op(), s.spill_append_bytes().to_vec());
        if op == SPILL_OP_RUN_COMMIT {
            assert!(s.spill_run_lend().is_err(), "a commit has no block");
            commits += 1;
            return s.complete_spill(HostAnswer::run(true)).unwrap();
        }
        let mut block = s.spill_run_lend().unwrap();
        assert!(s.spill_run_lend().is_err(), "the block is out");
        if op == SPILL_OP_RUN_PUT {
            let put = decode_run_put_open(&plan).unwrap();
            assert_eq!(block.len() as u64, put.byte_length);
            runs.entry(put.object_key).or_default().extend(&*block);
        } else {
            let read = decode_run_read_open(&plan).unwrap();
            let at = read.offset as usize;
            block.copy_from_slice(&runs[&read.object_key][at..at + read.length as usize]);
        }
        s.spill_run_give_back(block.clone()).unwrap();
        assert!(s.spill_run_give_back(block).is_err(), "it is back");
        s.complete_spill(HostAnswer::run(true)).unwrap();
    };
    let (got, _) = testutil::run_pool_in(RunParts::Any, &program(SPILLED), &inputs, serve).unwrap();
    assert!(got == expected && runs == in_place.runs);
    assert_eq!(commits, in_place.commits);
}

/// A write that a full part cuts goes on where the part ended, however many parts cut it: the
/// runs and the output are those of a host that takes each write whole.
#[test]
fn a_write_cut_by_full_parts_goes_on_where_each_ended() {
    let inputs = scans(GROUPS, 2, 6000);
    let run_in = |parts| {
        let mut host = SpillHost::default();
        let serve = |s: &mut StreamPoolSession| host.serve(s);
        let (out, _) = testutil::run_pool_in(parts, &program(SPILLED), &inputs, serve).unwrap();
        (out, host.runs, host.puts)
    };
    let (out, runs, writes) = run_in(RunParts::Any);
    let longest = writes.iter().map(|put| put.3).max().unwrap();
    for part in [longest / 7 + 1, longest - 1, longest, longest + 1] {
        let (cut, cut_runs, puts) = run_in(RunParts::Equal(part));
        assert!(puts.iter().any(|put| !put.2), "no part of {part} filled");
        assert!(cut == out && cut_runs == runs, "parts of {part}");
    }
}

/// Workers opens its pools through the FFI, which takes runs in R2's equal parts: a spilling
/// reducer's parts are R2-shaped, as with a part buffer.
#[test]
fn workers_ffi_opens_reducers_whose_runs_go_in_r2_parts() {
    let program = program(SPILLED);
    let inputs = scans(GROUPS, 4, 12_000);
    let len = program.len() as u32;
    // SAFETY: `program` outlives the call.
    let handle = unsafe { crate::ffi::pool::wcs_sp_open_graph(program.as_ptr(), len, 4, 1, 1) };
    let session = handle.expect("the pool opens").0;
    let mut host = SpillHost::default();
    let (got, _) = testutil::drive_pool(session, &inputs, |s| host.serve(s)).unwrap();
    assert!(host.commits > 1);
    assert_parts_are_r2_shaped(&host);
    let expected = run_pool(&program, &inputs, &mut SpillHost::default()).unwrap();
    assert_eq!(summarize(GROUPS, &got), summarize(GROUPS, &expected));
}

#[test]
fn a_resident_v2_reducer_sends_every_group() {
    let (host, _) = compare("reducer_groups", RESIDENT, &scans(GROUPS, 3, 4000));
    assert!(host.puts.is_empty());
}

#[test]
fn a_spilling_v2_reducer_sends_every_group() {
    let (host, _) = compare("reducer_many_groups", SPILLED, &scans(GROUPS, 4, 12_000));
    let runs: std::collections::HashSet<_> = host.puts.iter().map(|p| &p.0).collect();
    assert!(
        runs.len() > 16,
        "{} runs: partitions rebuilt from many spills",
        runs.len()
    );
    assert!(host.reads > runs.len());
    // Each run is committed once, so the host's count of commits is the task's runs.
    assert_eq!(host.commits, runs.len());
    assert!(runs
        .iter()
        .all(|key| key.starts_with("wcol-spill/0000000000000003/")));
    assert_parts_are_r2_shaped(&host);
}

#[test]
fn a_ranked_v2_reducer_keeps_the_top_groups() {
    let inputs = scans(GROUPS, 3, 6000);
    for run in [RESIDENT, SPILLED] {
        compare(
            "reducer_ranked",
            Run {
                fetch: Some(25),
                rank: Some(0),
                ..run
            },
            &inputs,
        );
    }
}

#[test]
fn a_failed_spill_operation_fails_the_pool() {
    let mut host = SpillHost {
        fail_put: Some(2),
        ..SpillHost::default()
    };
    let inputs = scans(GROUPS, 2, 6000);
    let error = run_pool(&program(SPILLED), &inputs, &mut host).unwrap_err();
    assert!(error.as_str().contains("a spill file"), "{error}");
    assert_eq!(error.class(), ErrorClass::Retryable);
}

#[test]
fn a_corrupt_run_fails_the_pool() {
    let mut host = SpillHost {
        corrupt_read: Some(0),
        ..SpillHost::default()
    };
    let inputs = scans(GROUPS, 2, 6000);
    let error = run_pool(&program(SPILLED), &inputs, &mut host).unwrap_err();
    assert!(error.as_str().contains("CorruptRun"), "{error}");
    // Storage checks what it returns: a run that does not check was written or read wrong here.
    assert_eq!(error.class(), ErrorClass::Bug);
}

#[test]
fn a_scan_that_sent_a_partition_nothing_is_an_absent_port() {
    let mut inputs = scans(GROUPS, 3, 4000);
    inputs[1].clear();
    for run in [RESIDENT, SPILLED] {
        compare("reducer_absent_port", run, &inputs);
    }
}

#[test]
fn a_program_needs_one_input_port_per_scan_and_absent_ports_that_had_no_input() {
    let program = program(SPILLED);
    let r2 = RunParts::Equal(RUN_PART_BYTES);
    let open = |inputs| {
        StreamPoolSession::open_graph(
            &program,
            PoolPorts {
                inputs,
                outputs: 1,
                slots: Slots {
                    input: SLOT_BYTES as usize,
                    output: SLOT_BYTES as usize,
                },
            },
            1,
            r2,
        )
    };
    assert!(open(INPUTS as u32 + 1).is_err());
    let mut s = open(INPUTS as u32).unwrap();
    let bytes = &scan(GROUPS, 0, 1, 10)[..100];
    // SAFETY: a free slot has `SLOT_BYTES` writable bytes until `input_commit`.
    unsafe { std::slice::from_raw_parts_mut(s.input_ptr(0), bytes.len()) }.copy_from_slice(bytes);
    s.input_commit(0, bytes.len() as u32).unwrap();
    assert_eq!(s.step(STEP_WORK) & STEP_FAILED, 0);
    s.input_absent(0).unwrap();
    assert_eq!(s.step(STEP_WORK) & STEP_FAILED, STEP_FAILED);
    let error = s.error().unwrap();
    assert!(error.as_str().contains("AbsentAfterInput"), "{error:?}");
    // A port absent after its input is the host's broken promise, not an input or a lost peer.
    assert_eq!(error.class(), ErrorClass::Bug);
}

/// A scan's first frame, its first key's NULL mask given bits past its parts: framed as the
/// frame was, but no key a scan writes.
#[cfg(feature = "native")]
fn a_frame_with_a_bad_key() -> Vec<u8> {
    let stream = scan(GROUPS, 0, 1, 10);
    let (frame, whole) = wcol_aggregate::stream::split(&stream)
        .next()
        .unwrap()
        .unwrap();
    let mut whole = whole.to_vec();
    let payload = &whole[HEADER_BYTES..HEADER_BYTES + frame.len];
    let schema = &reducer_config(GROUPS).schema;
    let header = frame::open(payload, schema, Origin::Outside).unwrap();
    let key = header.keys(payload).as_ptr() as usize - payload.as_ptr() as usize;
    whole[HEADER_BYTES + key] = 0xff;
    let payload = &whole[HEADER_BYTES..];
    assert_eq!(
        frame::open(payload, schema, Origin::Outside),
        Err(DecodeError::Key)
    );
    whole
}

/// A frame is checked as its port says it came: bytes the host commits, as Workers' transport
/// does, are checked whole, so a key a scan would not write fails the
/// reducer; a buffer a native host moves from a task of this process has its offsets checked
/// but no key read, and the reducer takes it.
#[cfg(feature = "native")]
#[test]
fn a_port_checks_a_frame_as_its_origin_says() {
    let (program, bad) = (program(RESIDENT), a_frame_with_a_bad_key());
    let open = || {
        let parts = RunParts::Equal(RUN_PART_BYTES);
        StreamPoolSession::open_graph(
            &program,
            PoolPorts {
                inputs: INPUTS as u32,
                outputs: 1,
                slots: Slots {
                    input: SLOT_BYTES as usize,
                    output: SLOT_BYTES as usize,
                },
            },
            1,
            parts,
        )
        .unwrap()
    };
    let mut committed = open();
    // SAFETY: a free slot has `SLOT_BYTES` writable bytes until `input_commit`.
    unsafe { std::slice::from_raw_parts_mut(committed.input_ptr(0), bad.len()) }
        .copy_from_slice(&bad);
    committed.input_commit(0, bad.len() as u32).unwrap();
    assert_eq!(committed.step(STEP_WORK) & STEP_FAILED, STEP_FAILED);
    let error = committed.error().unwrap();
    assert!(error.as_str().contains("Key"), "{error:?}");
    assert_eq!(error.class(), ErrorClass::Bug);

    let mut given = open();
    let mut buf = given.input_take(0).unwrap();
    buf[..bad.len()].copy_from_slice(&bad);
    given
        .input_give(0, buf, bad.len(), Origin::Process)
        .unwrap();
    assert_eq!(
        given.step(STEP_WORK) & STEP_FAILED,
        0,
        "{:?}",
        given.error()
    );
    assert_eq!(given.pipeline_stats().reduce.taken.frames, 1);

    // The same buffer's offsets are still checked.
    let mut given = open();
    let mut buf = given.input_take(0).unwrap();
    buf[..bad.len()].copy_from_slice(&bad);
    let rows = HEADER_BYTES + 32;
    buf[rows] ^= 1;
    given
        .input_give(0, buf, bad.len(), Origin::Process)
        .unwrap();
    assert_eq!(given.step(STEP_WORK) & STEP_FAILED, STEP_FAILED);
    let error = given.error().unwrap();
    assert!(error.as_str().contains("Decode"), "{error:?}");
}

#[test]
fn a_reducer_failure_takes_its_class_from_where_it_started() {
    use wcol_aggregate::agg::AggError;
    use wcol_aggregate::stream::StreamError;
    use wcol_aggregate::Error;
    let class = |error| crate::tasks::reduce::failure(error).class();
    let cut_short = Error::Stream {
        stream: 0,
        error: StreamError::Truncated,
    };
    assert_eq!(class(cut_short), ErrorClass::Retryable);
    assert_eq!(class(Error::OutOfMemory), ErrorClass::Retryable);
    // A key or text longer than WCOL holds is its limit on a valid request.
    assert_eq!(class(Error::KeyTooLong), ErrorClass::Refused);
    assert_eq!(
        class(Error::Aggregate(AggError::TooLong)),
        ErrorClass::Refused
    );
    assert_eq!(
        class(Error::Aggregate(AggError::Overflow)),
        ErrorClass::BadInput
    );
    // A column that is REQUIRED has no NULL in any file, so one that lacks a value is WCOL's.
    assert_eq!(class(Error::Aggregate(AggError::Unproven)), ErrorClass::Bug);
    assert_eq!(class(Error::Internal("broken")), ErrorClass::Bug);
}

/// An input the reducer refuses fails as any reducer failure does, with its class.
#[test]
fn an_input_the_reducer_refuses_is_a_reducer_failure() {
    let mut task = super::ReduceTask::new(reducer_config(SPILLED.query), 2, RunParts::Any).unwrap();
    let buf = || vec![0u8; 64].into_boxed_slice();
    let origin = wcol_aggregate::frame::Origin::Outside;
    task.lend(0, buf(), 0, origin).unwrap();
    let again = task.lend(0, buf(), 0, origin).unwrap_err();
    assert_eq!(again.class(), ErrorClass::Bug);
    assert_eq!(again.to_string(), "a task's rows: StillLent");
    let no_port = task.lend(INPUTS, buf(), 0, origin).unwrap_err();
    assert_eq!(no_port.class(), ErrorClass::Bug);
    assert_eq!(
        no_port.to_string(),
        format!("the reducer failed: NoSuchStream({INPUTS})")
    );
}

/// A table past what `usize` counts is WCOL's limit on a valid plan's sizes, and one the
/// allocator refuses may fit another time; any other config the planner should not have made.
#[test]
fn a_config_s_failure_takes_its_class_from_what_refused_it() {
    use crate::tasks::reduce::{ConfigError, Unsupported};
    use wcol_aggregate::Invalid;
    let class = |error| Unsupported::Config(error).class();
    assert_eq!(class(ConfigError::TooLarge), ErrorClass::Refused);
    assert_eq!(class(ConfigError::OutOfMemory), ErrorClass::Retryable);
    let invalid = ConfigError::Invalid(Invalid::KeyParts);
    assert_eq!(class(invalid), ErrorClass::Bug);
}

/// What a query's writer can act on is said in words; a bug keeps its name in the code.
#[test]
fn a_failure_says_what_its_reader_can_use() {
    use crate::tasks::reduce::{failure, ConfigError, Unsupported};
    use wcol_aggregate::{agg::AggError, stream::StreamError, Error, Invalid};
    let config = |error| WcolError::from(Unsupported::Config(error));
    let stream = |error| failure(Error::Stream { stream: 0, error });
    let said = [
        config(ConfigError::Invalid(Invalid::RowTooLarge)),
        config(ConfigError::Invalid(Invalid::Ties)),
        stream(StreamError::MissingEnd),
        stream(StreamError::BadMagic),
        failure(Error::OutOfMemory),
        failure(Error::Aggregate(AggError::Overflow)),
        failure(Error::Aggregate(AggError::Full)),
    ];
    assert_eq!(
        said.each_ref().map(WcolError::as_str),
        [
            "it has more aggregates than a row of groups holds",
            "Config(Invalid(Ties))",
            "a task's rows ended early: the task that sends them was lost",
            "a task's rows: BadMagic",
            "the reducer failed: there is not enough memory for its groups",
            "a SUM, or an integer computed from the aggregates, does not fit in 128 bits",
            "an aggregate failed: Full",
        ]
    );
}

#[test]
fn a_count_distinct_is_every_groups_resident_spilled_and_ranked() {
    let users = || vec![agg(AggKind::CountDistinct, Some(USER))];
    let urls = || vec![agg(AggKind::CountDistinct, Some(URL))];
    let q9 = || {
        vec![
            agg(AggKind::Sum, Some(PRICE)),
            agg(AggKind::CountStar, None),
            agg(AggKind::Avg, Some(REGION)),
            agg(AggKind::CountDistinct, Some(USER)),
        ]
    };
    let query = |group_by, aggregates| Query {
        group_by,
        aggregates,
    };
    // Q4; Q5 and S2, whose text the scans hash; Q8; Q9; and Q13, ranked by its distinct count.
    let queries = [
        (query(&[], users), None),
        (query(&[], urls), None),
        (query(&[REGION], users), None),
        (query(&[REGION], q9), None),
        (query(&[URL], users), Some(0)),
    ];
    for (i, (query, rank)) in queries.into_iter().enumerate() {
        // Q5's hashed URL pairs pack small: more of them, so that the smallest table spills.
        let distinct = if i == 1 { 24_000 } else { 6000 };
        let inputs = scans(query, 3, distinct);
        for run in [RESIDENT, SPILLED] {
            let run = Run {
                query,
                fetch: rank.map(|_| 10),
                rank,
                ..run
            };
            let (host, _) = compare(&format!("reducer_distinct_{i}"), run, &inputs);
            let spilled = run.spill == SPILLED.spill;
            assert_eq!(
                !host.puts.is_empty(),
                spilled,
                "query {i}, spilled {spilled}"
            );
        }
    }
}

#[test]
fn approx_distinct_is_every_groups_resident_and_spilled() {
    let a2 = || vec![agg(AggKind::ApproxDistinct, Some(USER))];
    let a3 = || {
        vec![
            agg(AggKind::Sum, Some(PRICE)),
            agg(AggKind::CountStar, None),
            agg(AggKind::Avg, Some(REGION)),
            agg(AggKind::ApproxDistinct, Some(USER)),
        ]
    };
    let a4 = || {
        vec![
            agg(AggKind::ApproxDistinct, Some(USER)),
            agg(AggKind::ApproxDistinct, Some(PRICE)),
        ]
    };
    let query = |group_by, aggregates| Query {
        group_by,
        aggregates,
    };
    // A2 to A4 by region, whose sketches of users are dense but the NULL region's; and A2 by
    // URL, a few users each, whose sketches are sparse.
    let queries = [
        (query(&[REGION], a2), 60_000),
        (query(&[REGION], a3), 60_000),
        (query(&[REGION], a4), 60_000),
        (query(&[URL], a2), 600),
    ];
    let mut tags = HashSet::new();
    for (i, (query, distinct)) in queries.into_iter().enumerate() {
        let inputs = scans(query, 5, distinct);
        for run in [RESIDENT, SPILLED] {
            let (host, got) = compare(
                &format!("reducer_approx_{i}"),
                Run { query, ..run },
                &inputs,
            );
            assert_eq!(host.puts.is_empty(), run.spill == RESIDENT.spill);
            if run.spill == RESIDENT.spill {
                assert_slots_are_packed(&host);
            }
            tags.extend(got.values().flatten().filter_map(|(_, value)| match value {
                Value::Sketch(bytes) => Some(bytes[0]),
                Value::Word(_) => None,
            }));
        }
    }
    assert_eq!(tags, HashSet::from([0, 1]), "sparse and dense sketches");
}
