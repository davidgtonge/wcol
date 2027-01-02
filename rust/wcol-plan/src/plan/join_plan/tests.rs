use std::path::PathBuf;
use std::sync::Arc;
use wcol_data::catalog::Logical;
use wcol_data::error::ErrorClass;

use super::*;
use crate::plan::execution_graph::{
    EdgeStream, EdgeTransport, ExecutionGraph, ExecutionTask, SlotId, TaskProgram,
};
use crate::plan::physical_plan::{
    CrossSlot, HashAggregateConfig, ROWS_FOR_SPEED, ROWS_PER_REDUCER,
};
use crate::plan::query_dispatch::parse_sql;
use crate::plan::sql_parser::{inline, Names};
use crate::plan::subquery::{answer_subqueries, Answered};
use crate::plan::table_files::TableFile;
use crate::plan::union_table::written_columns;
use wcol_parquet::{open_plan, Plan};
use wcol_predicate::Predicate;

/// The feature matrix's `tiny.parquet`: eight rows, `n` repeated and NULL.
fn tiny() -> Plan {
    fixture("tiny.parquet")
}

fn fixture(name: &str) -> Plan {
    let folder = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/features");
    open_plan(&folder.join(name)).unwrap().1
}

/// The graph of `sql`, a JOIN of table `hits`, `footer`, by a host of 4 nodes whose slots
/// cross by `cross_slot`.
fn plan(sql: &str, footer: Plan, cross_slot: CrossSlot) -> WcolResult<ExecutionPlan> {
    plan_on(4, sql, footer, cross_slot)
}

fn hits(footer: Plan) -> Sources {
    let file = TableFile::Parquet(Arc::new(footer));
    let mut sources = Sources::default();
    sources.add_own("hits", vec![("hits".into(), file)], None);
    sources
}

fn plan_on(
    max_nodes: u32,
    sql: &str,
    footer: Plan,
    cross_slot: CrossSlot,
) -> WcolResult<ExecutionPlan> {
    let names = Names::default();
    let written = parse_sql(sql.into(), &[], &names, None).unwrap();
    let (query, written) = inline(&written, &[]).unwrap();
    let sources = hits(footer);
    let config = PhysicalPlannerConfig {
        cross_slot,
        max_nodes,
        ..PhysicalPlannerConfig::default()
    };
    let (exec, _, _) = plan_join(query, &written, &sources)?.place(8192, &config)?;
    Ok(exec)
}

fn joins(exec: &ExecutionPlan) -> Vec<(&ExecutionTask, &JoinProgram)> {
    let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = exec else {
        panic!("a join plans a graph");
    };
    (tasks.iter())
        .filter_map(|task| match &task.program {
            TaskProgram::Join(join) => Some((task, join)),
            _ => None,
        })
        .collect()
}

const SELF_JOIN: &str =
    "SELECT a.g, COUNT(*) AS c FROM hits a JOIN hits b ON a.n = b.n GROUP BY a.g";

#[test]
fn each_side_scan_sends_each_join_task_its_partition() {
    // The second builds the side it keeps: a row of it in two tasks could be sent twice.
    let kept_built = "SELECT a.id, b.s FROM hits a LEFT JOIN hits b ON a.n = b.n";
    for sql in [SELF_JOIN, kept_built] {
        each_scan_sends_by_hash(sql);
    }
}

fn each_scan_sends_by_hash(sql: &str) {
    let exec = plan(sql, tiny(), CrossSlot::Thread).unwrap();
    let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = &exec else {
        panic!("a join plans a graph");
    };
    let joins = joins(&exec);
    let scans: Vec<&ExecutionTask> = (tasks.iter())
        .filter(|task| matches!(task.program, TaskProgram::Scan(_)))
        .collect();
    let (_, program) = joins[0];
    assert_eq!(scans.len() as u32, program.input_ports());
    for scan in &scans {
        let TaskProgram::Scan(scan_program) = &scan.program else {
            unreachable!();
        };
        let ScanOutput::Rows(rows) = &scan_program.output else {
            panic!("a side's scan sends rows");
        };
        let RowSend::Hash { partitions, .. } = rows.send else {
            panic!("a side's scan sends rows by its key's hash");
        };
        assert_eq!(partitions as usize, joins.len());
        for (partition, (join, _)) in joins.iter().enumerate() {
            let edge = edges.iter().find(|e| e.from == scan.id && e.to == join.id);
            assert_eq!(
                edge.map(|e| e.stream),
                Some(EdgeStream::Partition(partition as u32))
            );
        }
    }
    // The sides' scans feed the join's tasks alone.
    for edge in edges
        .iter()
        .filter(|e| scans.iter().any(|s| s.id == e.from))
    {
        assert!(joins.iter().any(|(join, _)| join.id == edge.to));
    }
}

/// Both sides of a self join read one object, the job's second here: each side's scans read it
/// there, and take units of their own side's alone.
#[test]
fn each_sides_scans_read_their_tables_objects_and_claim_apart() {
    let names = Names::default();
    let written = parse_sql(SELF_JOIN.into(), &[], &names, None).unwrap();
    let (query, written) = inline(&written, &[]).unwrap();
    let file = |footer| TableFile::Parquet(Arc::new(footer));
    let mut sources = Sources::default();
    sources.add_own("first", vec![("first".into(), file(tiny()))], None);
    sources.add_own("hits", vec![("hits".into(), file(large()))], None);
    let config = PhysicalPlannerConfig {
        cross_slot: CrossSlot::Thread,
        max_nodes: 4,
        ..PhysicalPlannerConfig::default()
    };
    let join = plan_join(query, &written, &sources).unwrap();
    let (exec, _, _) = join.place(8192, &config).unwrap();
    let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
        panic!("a join plans a graph");
    };
    let mut groups = Vec::new();
    for task in tasks {
        let TaskProgram::Scan(scan) = &task.program else {
            continue;
        };
        assert_eq!(scan.source.input.source(), Some(1));
        groups.extend(task.work.as_ref().map(|work| work.group.packed()));
    }
    groups.sort_unstable();
    groups.dedup();
    assert_eq!(groups, [1, (1 << 16) | 1]);
}

/// `tiny` as 256 row groups of a million rows, whose integers may all differ.
fn large() -> Plan {
    const ROWS: u64 = 1_000_000;
    let mut footer = tiny();
    let chunks = std::mem::take(&mut footer.chunks);
    footer.row_groups = vec![ROWS; 256];
    footer.rows = 256 * ROWS;
    for row_group in 0..256 {
        footer
            .chunks
            .extend(chunks.iter().cloned().map(|mut chunk| {
                chunk.row_group = row_group;
                let range = chunk.int_range;
                chunk.int_range = range.map(|(min, _)| (min, min + footer.rows as i64));
                (chunk.distinct_count, chunk.pages.dictionary) = (None, None);
                chunk
            }));
    }
    footer
}

/// A host of more nodes than a join task has input streams for the scans of both sides.
#[test]
fn a_join_task_has_an_input_stream_for_each_scan_of_both_sides() {
    let exec = plan_on(128, SELF_JOIN, large(), CrossSlot::Thread).unwrap();
    assert_eq!(joins(&exec)[0].1.input_ports(), 2 * MAX_SIDE_SCANS);
}

/// A JOIN's side takes a scan for each file of a table a step wrote.
#[test]
fn a_step_writes_no_more_files_than_a_side_has_scans() {
    let names = Names::default();
    let sql = "SELECT COUNT(*) FROM (SELECT n, COUNT(*) AS c FROM hits GROUP BY n) a \
               JOIN hits b ON a.c = b.n";
    let mut sources = hits(large());
    let config = PhysicalPlannerConfig {
        cross_slot: CrossSlot::Thread,
        max_nodes: 128,
        ..PhysicalPlannerConfig::default()
    };
    let written = parse_sql(sql.into(), &[], &names, None).unwrap();
    let step = answer_subqueries(written, &mut sources, &[], 8192, &config).unwrap();
    let Answered::Next(ExecutionPlan::Graph(ExecutionGraph { tasks, .. }), ..) = step else {
        panic!("the derived table is a step");
    };
    let writes = |task: &&ExecutionTask| matches!(task.program, TaskProgram::Finaliser(_));
    assert_eq!(tasks.iter().filter(writes).count() as u32, MAX_SIDE_SCANS);
}

/// A set its footers do not bound within a list's cap is written as a table, which runs it once
/// whether its reader is then joined to it or lists it; one they do, or a LIMIT does, is listed.
#[test]
fn a_set_that_may_be_past_a_lists_cap_is_written_as_a_table() {
    let writes_table = |set: &str, footer: Plan| {
        let names = Names::default();
        let sql = format!("SELECT COUNT(*) FROM hits WHERE n IN ({set})");
        let written = parse_sql(sql.as_str().into(), &[], &names, None).unwrap();
        let config = PhysicalPlannerConfig::default();
        let step = answer_subqueries(written, &mut hits(footer), &[], 8192, &config).unwrap();
        let Answered::Next(mut exec, ..) = step else {
            panic!("the set is a step");
        };
        !written_columns(&mut exec).is_empty()
    };
    let set = "SELECT n FROM hits GROUP BY n HAVING COUNT(*) > 1";
    assert!(writes_table(set, large()));
    assert!(!writes_table(set, tiny()));
    assert!(!writes_table(&format!("{set} LIMIT 5"), large()));
}

#[test]
fn the_side_that_sends_fewer_bytes_builds() {
    // Side a sends its key and three columns, b its key alone: b builds.
    let sql = "SELECT a.s, a.f, a.d, COUNT(*) AS c FROM hits a JOIN hits b ON a.n = b.n \
               GROUP BY a.s, a.f, a.d";
    let exec = plan(sql, tiny(), CrossSlot::Thread).unwrap();
    let (_, program) = joins(&exec)[0];
    let width = tiny().leaves.len() as u32;
    let Sides { build, probe } = &program.sides;
    assert_eq!(build.len(), 1, "the build side sends its key alone");
    assert!(build[0].to >= width, "b's columns follow a's");
    assert_eq!(probe.len(), 4);
    assert!(probe.iter().all(|column| column.to < width));
    assert_eq!(program.keys[0].build, build[0].to);
    assert_eq!(program.keys[0].probe, probe[0].to);
}

#[test]
fn a_tiny_build_side_of_a_large_probe_joins_in_several_tasks() {
    let mut footer = tiny();
    footer.rows = 100_000_000;
    let exec = plan(SELF_JOIN, footer, CrossSlot::Thread).unwrap();
    let hash = HashAggregateConfig::default();
    let tasks = join_task_count(1024, 100_000_000, &hash);
    assert!(tasks > 1);
    assert_eq!(joins(&exec).len() as u32, tasks);
    assert_eq!(join_task_count(1024, 1_000, &hash), 1);
}

#[test]
fn the_join_task_count_is_a_power_of_two_within_the_reducer_cap() {
    let hash = HashAggregateConfig::default();
    let most = join_task_count(u64::MAX, u64::MAX, &hash);
    for (bytes, rows) in [
        (0, 0),
        (1 << 30, 0),
        (0, 3 * ROWS_PER_REDUCER),
        (u64::MAX, 0),
    ] {
        let tasks = join_task_count(bytes, rows, &hash);
        assert!(
            tasks.is_power_of_two() && tasks <= most,
            "{bytes} {rows}: {tasks}"
        );
    }
    assert_eq!(join_task_count(0, 3 * ROWS_PER_REDUCER, &hash), 4.min(most));
    let target = hash.table_bytes();
    assert_eq!(join_task_count(3 * target, 0, &hash), 4.min(most));
}

/// A join of rows enough for more tasks has one for each thread, and no more until a task would
/// join more than the most: past the threads, tasks only take turns.
#[test]
fn a_joins_tasks_fill_the_threads_and_do_not_pass_them() {
    let on = |threads, max_reducers| HashAggregateConfig {
        join_tasks_for_speed: threads,
        max_reducers,
        ..HashAggregateConfig::default()
    };
    let most = HashAggregateConfig::default().max_reducers;
    let tasks = |rows, threads| join_task_count(0, rows, &on(Some(threads), most));
    assert_eq!(tasks(ROWS_FOR_SPEED, 4), 1);
    assert_eq!(tasks(ROWS_FOR_SPEED + 1, 4), 2);
    assert_eq!(tasks(2 * ROWS_FOR_SPEED + 1, 4), 4);
    assert_eq!(tasks(4 * ROWS_FOR_SPEED + 1, 4), 4);
    assert_eq!(tasks(4 * ROWS_FOR_SPEED + 1, 8), 8);
    // Six threads have four tasks: a count is a power of two.
    assert_eq!(tasks(4 * ROWS_FOR_SPEED, 6), 4);
    // Whatever the threads, a task joins no more than its most.
    assert_eq!(tasks(4 * ROWS_PER_REDUCER + 1, 4), 8);
    // On one thread, or where the host does not say, a join has as many as its rows need.
    for threads in [None, Some(1)] {
        let tasks = |rows| join_task_count(0, rows, &on(threads, most));
        assert_eq!(
            (tasks(ROWS_PER_REDUCER), tasks(ROWS_PER_REDUCER + 1)),
            (1, 2)
        );
    }
    // A graph planned with fewer tasks has no more for its threads.
    assert_eq!(join_task_count(0, ROWS_PER_REDUCER, &on(Some(8), 2)), 2);
}

/// On Workers a small join runs whole on the coordinator; a larger one's joins and scans each on a
/// node of their own, and what takes the joins' whole streams on the coordinator.
#[test]
fn workers_run_a_join_on_the_coordinator_or_on_nodes_of_its_own() {
    let slots = |exec: &ExecutionPlan| {
        let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = exec else {
            panic!("a join plans a graph");
        };
        let slot_of = |id: u32| tasks.iter().find(|task| task.id == id).unwrap().slot;
        for edge in edges {
            let same = slot_of(edge.from) == slot_of(edge.to);
            assert_eq!(edge.transport == EdgeTransport::InProcess, same);
            let whole = edge.stream == EdgeStream::Whole;
            assert!(whole || same || slot_of(edge.to) != SlotId::Coordinator);
        }
        tasks.iter().map(|task| task.slot).collect::<Vec<_>>()
    };
    let small = slots(&plan(SELF_JOIN, tiny(), CrossSlot::DoRpcWcs).unwrap());
    assert!(small.iter().all(|&slot| slot == SlotId::Coordinator));

    let sql = "SELECT a.n, COUNT(*) FROM hits a JOIN hits b ON a.n = b.n GROUP BY a.n";
    for (nodes, sql) in [(128, SELF_JOIN), (128, sql)] {
        let exec = plan_on(nodes, sql, large(), CrossSlot::DoRpcWcs).unwrap();
        assert!(joins(&exec).len() > 1);
        let mut slots = slots(&exec);
        let root = slots.pop();
        assert_eq!(root, Some(SlotId::Coordinator));
        let tasks = slots.len();
        slots.sort_unstable();
        slots.dedup();
        assert_eq!(slots.len(), tasks);
        assert!(!slots.contains(&SlotId::Coordinator));
    }
}

#[test]
fn a_join_on_an_equality_of_floats_alone_is_refused() {
    for on in ["a.f = b.f", "a.n = b.f"] {
        let sql = format!("SELECT COUNT(*) FROM hits a JOIN hits b ON {on}");
        let refused = plan(&sql, tiny(), CrossSlot::Thread).unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused, "{on}");
    }
}

/// A JOIN on no equality, of any kind, pairs every row of a side with every row of the other in
/// one task, and tests the rest of its ON there.
#[test]
fn a_join_on_no_equality_pairs_every_row_in_one_task() {
    for (join, kind, residual) in [
        ("JOIN hits b ON a.n < b.n", JoinKind::Inner, 0),
        ("CROSS JOIN hits b", JoinKind::Inner, 0),
        (
            "LEFT JOIN hits b ON a.n < b.n",
            JoinKind::Outer(Side::Probe),
            1,
        ),
        ("FULL JOIN hits b ON a.n < b.n", JoinKind::Full, 1),
        ("SEMI JOIN hits b ON a.n < b.n", JoinKind::Semi, 1),
        ("ANTI JOIN hits b ON a.n < b.n", JoinKind::Anti, 1),
        ("JOIN hits b ON a.n = b.n OR a.g = b.g", JoinKind::Inner, 0),
    ] {
        let sql = format!("SELECT COUNT(*) FROM hits a {join}");
        let exec = plan(&sql, tiny(), CrossSlot::Thread).unwrap();
        let [(_, program)] = joins(&exec)[..] else {
            panic!("one join task: {sql}");
        };
        assert_eq!(
            (program.kind, program.residual.len()),
            (kind, residual),
            "{sql}"
        );
        assert_eq!(program.keys().unwrap().len(), 1, "{sql}");
    }
}

/// The limit is on the rows of the one side times those of the other, whatever that comes to, and
/// before any filter. The refusal says what to do.
#[test]
fn a_join_on_no_equality_past_the_limit_of_pairs_is_refused() {
    let of = |rows: u64, on: &str| {
        let sql = format!("SELECT COUNT(*) FROM hits a JOIN hits b ON {on} WHERE a.id = 1");
        plan(&sql, Plan { rows, ..tiny() }, CrossSlot::Thread)
    };
    assert!(of(3_162, "a.n < b.n").is_ok());
    // The square of the last is 0 in 64 bits.
    for rows in [3_163, 1 << 32] {
        let refused = of(rows, "a.n < b.n").unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused);
        let message = refused.to_string();
        for part in [
            &rows.to_string(),
            "10000000",
            "an equality",
            "a query of its own",
        ] {
            assert!(message.contains(part), "{part}: {message}");
        }
    }
    assert!(of(1 << 32, "a.n = b.n").is_ok());
}

/// A key that every row has tells the probe side nothing, so its scans do not wait for it.
#[test]
fn a_join_on_no_equality_sends_no_keys() {
    let keys = |on: &str| {
        let sql = format!("SELECT COUNT(*) FROM few a JOIN few b ON {on} AND b.id < 2");
        sent_keys(&sql, large(), None)
    };
    assert_eq!(keys("a.n < b.n"), None);
    let sql = "SELECT COUNT(*) FROM hits a CROSS JOIN few b WHERE b.id < 2";
    assert_eq!(sent_keys(sql, tiny(), None), None);
}

/// A LEFT JOIN whose left side sends more bytes builds its right side, as a SEMI or ANTI JOIN does
/// whatever its sides send, and probes with its left. Its ON's predicate of both sides is its
/// residual, a right-side ON predicate filters the right side's scan, and a left-side one is the
/// residual too, but in a SEMI JOIN, where it filters the left side's scan. A LEFT JOIN's right
/// columns may be NULL.
#[test]
fn a_join_that_keeps_left_rows_builds_its_right_side() {
    let width = tiny().leaves.len() as u32;
    for (word, kind) in [
        ("LEFT", JoinKind::Outer(Side::Probe)),
        ("SEMI", JoinKind::Semi),
        ("ANTI", JoinKind::Anti),
    ] {
        let sql = format!(
            "SELECT a.n FROM hits a {word} JOIN hits b ON a.n = b.n AND a.id < b.id AND b.f > 0 \
             AND a.d > 1"
        );
        let exec = plan(&sql, tiny(), CrossSlot::Thread).unwrap();
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
            panic!("a join plans a graph");
        };
        let (_, program) = joins(&exec)[0];
        assert_eq!(program.kind, kind, "{sql}");
        let Sides { build, probe } = &program.sides;
        assert!(build.iter().all(|column| column.to >= width), "{sql}");
        assert!(probe.iter().all(|column| column.to < width), "{sql}");
        let residual: Vec<u32> = program
            .residual
            .iter()
            .filter_map(Predicate::column)
            .collect();
        let left_alone = residual.contains(&3);
        assert_eq!(residual.len(), 1 + usize::from(left_alone), "{sql}");
        assert_eq!(left_alone, kind != JoinKind::Semi, "{sql}");
        let filters: Vec<&Vec<Predicate>> = (tasks.iter())
            .filter_map(|task| match &task.program {
                TaskProgram::Scan(scan) => Some(&scan.filter),
                _ => None,
            })
            .collect();
        assert!(filters
            .iter()
            .any(|filter| filter.iter().any(|p| p.column() == Some(2))));
        // `id` holds no NULL, but on the right of a LEFT JOIN.
        let nullable = |id: u32| program.catalog[id as usize].may_be_null();
        assert!(!nullable(0), "{sql}");
        assert_eq!(nullable(width), word == "LEFT", "{sql}");
    }
}

/// A LEFT JOIN whose left side sends fewer bytes builds that side, and keeps its rows still: its
/// right side's columns may be NULL, and its left's not.
#[test]
fn a_left_join_builds_a_smaller_left_side() {
    let width = tiny().leaves.len() as u32;
    let sql = "SELECT a.id, b.s FROM hits a LEFT JOIN hits b ON a.n = b.n";
    let exec = plan(sql, tiny(), CrossSlot::Thread).unwrap();
    let (_, program) = joins(&exec)[0];
    assert_eq!(program.kind, JoinKind::Outer(Side::Build));
    assert_eq!(
        (program.keys[0].build, program.keys[0].probe),
        (1, width + 1)
    );
    let nullable = |id: u32| program.catalog[id as usize].may_be_null();
    assert_eq!((nullable(0), nullable(width)), (false, true));
}

/// The side built is the one whose rows its filter leaves fewer bytes of, though its columns hold
/// more: here the right, which sends a text the left does not.
#[test]
fn a_join_builds_the_side_its_filter_leaves_smaller() {
    let sql = |filter: &str| {
        format!("SELECT a.id, b.s FROM hits a JOIN hits b ON a.n = b.n WHERE a.id > 0 {filter}")
    };
    let width = tiny().leaves.len() as u32;
    for (filter, build) in [("", 1), ("AND b.id = 3 AND b.f = 2", width + 1)] {
        let exec = plan(&sql(filter), tiny(), CrossSlot::Thread).unwrap();
        assert_eq!(joins(&exec)[0].1.keys[0].build, build, "{filter}");
    }
}

/// A FULL JOIN keeps each side's rows: its ON's predicates are all its residual, its WHERE's all
/// run after it, no side's scan drops a row, and each side's columns may be NULL. The side of
/// fewer bytes builds, as an INNER JOIN's does.
#[test]
fn a_full_join_drops_no_row_of_a_side() {
    let width = tiny().leaves.len() as u32;
    for (sent, build) in [("a.id, a.s", width), ("b.id, b.s", 0)] {
        let sql = format!(
            "SELECT {sent} FROM hits a FULL JOIN hits b ON a.n = b.n AND a.id > 2 AND b.id > 3 \
             AND a.id < b.id WHERE a.f > 0 AND b.f > 0"
        );
        let exec = plan(&sql, tiny(), CrossSlot::Thread).unwrap();
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
            panic!("a join plans a graph");
        };
        let (_, program) = joins(&exec)[0];
        assert_eq!(program.kind, JoinKind::Full);
        assert_eq!((program.residual.len(), program.filter.len()), (3, 2));
        assert_eq!(program.keys[0].build, build + 1, "{sql}");
        let nullable = |id: u32| program.catalog[id as usize].may_be_null();
        assert!(nullable(0) && nullable(width));
        for task in tasks {
            if let TaskProgram::Scan(scan) = &task.program {
                assert!(scan.filter.is_empty());
            }
        }
    }
}

/// After a SEMI or ANTI JOIN its right side's columns are gone, as DuckDB has them, for a window
/// too.
#[test]
fn a_semi_join_s_right_columns_are_refused_after_it() {
    for sql in [
        "SELECT b.id FROM hits a SEMI JOIN hits b ON a.n = b.n",
        "SELECT a.id FROM hits a ANTI JOIN hits b ON a.n = b.n WHERE b.id > 1",
        "SELECT a.id, RANK() OVER (ORDER BY b.id) AS r FROM hits a SEMI JOIN hits b ON a.n = b.n",
        "SELECT b.id, RANK() OVER (ORDER BY a.id) AS r FROM hits a ANTI JOIN hits b ON a.n = b.n",
    ] {
        let refused = plan(sql, tiny(), CrossSlot::Thread).unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused, "{sql}: {refused}");
        assert_eq!(
            refused.to_string(),
            "a column of a SEMI or ANTI JOIN's right side after the join",
            "{sql}"
        );
    }
}

/// A window's own column is made of the joined rows, of no side.
#[test]
fn a_window_runs_over_a_semi_join_s_rows() {
    for join in ["SEMI", "ANTI"] {
        let sql = format!(
            "SELECT a.id, RANK() OVER (PARTITION BY a.g ORDER BY a.n + 1) AS r \
             FROM hits a {join} JOIN hits b ON a.n = b.n ORDER BY r"
        );
        let planned = plan(&sql, tiny(), CrossSlot::Thread);
        assert!(planned.is_ok(), "{join}: {:?}", planned.err());
    }
}

/// The key a side computes is sent as the type of the file's column beside it, in one unit with
/// it. A day beside an instant is refused: its midnight is a time zone's.
#[test]
fn a_computed_key_has_the_type_of_the_column_beside_it() {
    let times = |on: &str| {
        let sql = format!("SELECT a.id FROM hits a JOIN hits b ON {on}");
        plan(&sql, fixture("times.parquet"), CrossSlot::Thread)
    };
    for (on, logical) in [
        ("CAST(a.ts AS DATE) = b.d", Logical::Date),
        ("b.d = CAST(a.ts AS DATE)", Logical::Date),
        ("a.d = b.ts", fixture("times.parquet").leaves[3].logical),
    ] {
        let exec = times(on).unwrap();
        let (_, program) = joins(&exec)[0];
        let of = |column: u32| program.catalog[column as usize].logical;
        assert_eq!(of(program.keys[0].build), logical, "{on}");
        assert_eq!(of(program.keys[0].probe), logical, "{on}");
    }
    for on in ["CAST(a.tz AS DATE) = b.d", "a.d = b.tz", "a.ts = b.tz"] {
        assert_eq!(times(on).unwrap_err().class(), ErrorClass::Refused, "{on}");
    }
}

/// Each equality of a column of each side in an ON is a part of the key, `=` or NULL-safe,
/// text or integer, both sides' scans hashing its parts in order; the rest stays a predicate.
/// So however its ANDs are nested.
#[test]
fn each_equality_of_each_side_is_a_key_part() {
    let width = tiny().leaves.len() as u32;
    for on in [
        "a.s = b.s AND b.g IS NOT DISTINCT FROM a.g AND a.n = b.n AND a.id < b.id",
        "a.s = b.s AND (b.g IS NOT DISTINCT FROM a.g AND (a.n = b.n AND a.id < b.id))",
    ] {
        let sql = format!("SELECT a.id FROM hits a LEFT JOIN hits b ON {on}");
        let exec = plan(&sql, tiny(), CrossSlot::Thread).unwrap();
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
            panic!("a join plans a graph");
        };
        let (_, program) = joins(&exec)[0];
        let pair = |column: u32, null_safe| KeyPair {
            build: width + column,
            probe: column,
            null_safe,
        };
        assert_eq!(
            program.keys,
            vec![pair(4, false), pair(5, true), pair(1, false)]
        );
        assert_eq!(program.residual.len(), 1);
        for task in tasks {
            let TaskProgram::Scan(scan) = &task.program else {
                continue;
            };
            let ScanOutput::Rows(rows) = &scan.output else {
                panic!("a side's scan sends rows");
            };
            let RowSend::Hash { keys, .. } = &rows.send else {
                panic!("a side's scan sends rows by its key's hash");
            };
            assert_eq!(keys, &[4, 5, 1]);
        }
    }
}

/// A NULL-safe equality of an INNER JOIN's WHERE is its key where it has no other: beside another
/// it is a filter alone. An outer join's WHERE gives no key, as it drops rows of no match.
#[test]
fn a_null_safe_equality_of_the_where_is_the_key_of_an_inner_join_without_one() {
    let keys = |sql: &str| {
        let sql = format!("SELECT a.id FROM hits a {sql}");
        let exec = plan(&sql, tiny(), CrossSlot::Thread).unwrap();
        let keys = joins(&exec)[0].1.keys.iter();
        keys.map(|key| (key.build.min(key.probe), key.null_safe))
            .collect::<Vec<_>>()
    };
    let constant = (2 * tiny().leaves.len() + 1) as u32;
    for (sql, expected) in [
        (", hits b WHERE a.g IS NOT DISTINCT FROM b.g", &[(5, true)][..]),
        (
            ", hits b WHERE a.id < b.id AND b.n IS NOT DISTINCT FROM a.n AND NOT a.g IS DISTINCT FROM b.g",
            &[(1, true), (5, true)],
        ),
        (", hits b WHERE a.n = b.n AND a.g IS NOT DISTINCT FROM b.g", &[(1, false)]),
        ("FULL JOIN hits b ON a.n = b.n WHERE a.g IS NOT DISTINCT FROM b.g", &[(1, false)]),
    ] {
        assert_eq!(keys(sql), expected, "{sql}");
    }
    let outer = keys("LEFT JOIN hits b ON a.n < b.n WHERE a.g IS NOT DISTINCT FROM b.g");
    assert!(
        matches!(outer[..], [(key, false)] if key >= constant),
        "{outer:?}"
    );
}

/// The columns that the build side's scans tell of and the probe side's test, of `sql`'s join of
/// two tables, on a host of its files whose memory is `memory`: `hits` of `footer`; `few` of a few
/// rows; `sparse`, whose few rows reach from [`large`]'s least values to its greatest, as do those
/// of `made`, which a step wrote, and of `half`, half as many as `large` has.
fn sent_keys(sql: &str, footer: Plan, memory: Option<usize>) -> Option<[u32; 2]> {
    let names = Names::default();
    let written = parse_sql(sql.into(), &[], &names, None).unwrap();
    let (query, written) = inline(&written, &[]).unwrap();
    let mut sources = hits(footer);
    let mut sparse = tiny();
    for chunk in &mut sparse.chunks {
        chunk.int_range = large().chunks[chunk.leaf as usize].int_range;
    }
    let mut half = large();
    half.row_groups.truncate(128);
    half.chunks.retain(|chunk| chunk.row_group < 128);
    half.rows /= 2;
    sources.add_made("made", sparse.clone());
    for (name, footer) in [("few", tiny()), ("sparse", sparse), ("half", half)] {
        let file = TableFile::Parquet(Arc::new(footer));
        sources.add_own(name, vec![(name.into(), file)], None);
    }
    let config = PhysicalPlannerConfig {
        graph_rows: Some(100_000),
        memory: memory.map(|graph| GraphMemory {
            graph,
            scans: 1 << 30,
        }),
        ..PhysicalPlannerConfig::default()
    };
    let join = plan_join(query, &written, &sources).unwrap();
    let (exec, _, _) = join.place(8192, &config).unwrap();
    let ExecutionPlan::Graph(ExecutionGraph { sent_keys, .. }) = &exec else {
        panic!("a join plans a graph");
    };
    let keys = (*sent_keys)?;
    // The build side's scans come first in the graph, then the probe side's.
    let (_, program) = joins(&exec)[0];
    assert_eq!(keys.scans, [program.build_ports, program.probe_ports]);
    Some(keys.columns)
}

/// The probe side tests for the keys that the build side sends where the join drops a probe row of
/// no match, whichever side that is, and keeps few enough of the build side's. An INNER JOIN's
/// second side, which is filtered, builds, and a LEFT JOIN's first.
#[test]
fn a_probe_side_tests_for_the_keys_sent_where_the_join_drops_its_other_rows() {
    let keys = |sql: &str| sent_keys(&format!("SELECT COUNT(*) FROM {sql}"), large(), None);
    const ON: &str = "ON a.n = b.n AND b.id < 1000";
    // None in a build for no native host.
    let of_n = NativeHost::HERE.map(|_| [1, 1]);
    for (sql, expected) in [
        (format!("hits a JOIN hits b {ON}"), of_n),
        (format!("hits a SEMI JOIN hits b {ON}"), of_n),
        (format!("hits a ANTI JOIN hits b {ON}"), None),
        (format!("hits a LEFT JOIN hits b {ON}"), None),
        // A table that a step wrote, which may lack most keys, and no filter says so.
        ("hits a JOIN made b ON a.n = b.n".into(), of_n),
        ("hits a FULL JOIN made b ON a.n = b.n".into(), None),
        (
            "hits a LEFT JOIN hits b ON a.n = b.n WHERE a.id < 1000".into(),
            of_n,
        ),
        // All rows, or most of them, of a file that the probe side's keys are taken to be in, but
        // for those that are not between its ends.
        ("hits a JOIN hits b ON a.n = b.n".into(), None),
        ("hits a JOIN sparse b ON a.n = b.n".into(), None),
        ("hits a JOIN few b ON a.n = b.n".into(), of_n),
        (
            "hits a JOIN hits b ON a.n = b.n AND b.id < 180000000".into(),
            of_n,
        ),
        (
            "hits a JOIN hits b ON a.n = b.n AND b.id < 200000000".into(),
            None,
        ),
        (
            "hits a JOIN hits b ON a.n = b.n AND b.g <> 'x'".into(),
            None,
        ),
        // More keys to note than rows to spare, though most of those match none.
        (
            "half a SEMI JOIN hits b ON a.n = b.n AND b.id < 100000000".into(),
            None,
        ),
        (
            "half a SEMI JOIN hits b ON a.n = b.n AND b.id < 90000000".into(),
            of_n,
        ),
        // NULL is a key as any other, which no bits hold; the other part of the key is not.
        (
            "hits a JOIN hits b ON a.n IS NOT DISTINCT FROM b.n AND b.id < 1000".into(),
            None,
        ),
        (
            "hits a JOIN hits b ON a.id IS NOT DISTINCT FROM b.id AND a.s = b.s AND a.n = b.n \
             AND b.id < 1000"
                .into(),
            of_n,
        ),
        // A text, and what a scan computes.
        (
            "hits a JOIN hits b ON a.s = b.s AND b.id < 1000".into(),
            None,
        ),
    ] {
        assert_eq!(keys(&sql), expected, "{sql}");
    }
    // The probe side reads those of a list already, as it does of a set found for it: here it is
    // the first, whose list is longer than what one value of the other's `id` keeps.
    let sql = "SELECT COUNT(*) FROM hits a JOIN hits b ON a.n = b.n AND b.id = 3";
    assert_eq!(sent_keys(sql, tiny(), None), of_n);
    let listed = format!("{sql} AND a.n IN (5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55, 60)");
    assert_eq!(sent_keys(&listed, tiny(), None), None);
}

/// Where no host says what a graph is worth, as one whose files come from afar does not, no scan
/// waits for another; nor does one where the bits take more than a set may, or than a probe row
/// each.
#[test]
fn no_keys_are_told_of_where_the_bits_cost_more_than_the_rows() {
    let sql = "SELECT COUNT(*) FROM hits a JOIN hits b ON a.n = b.n AND b.id < 1000";
    let exec = plan(sql, large(), CrossSlot::Thread).unwrap();
    assert!(matches!(exec, ExecutionPlan::Graph(graph) if graph.sent_keys.is_none()));
    // 32 MB of bits.
    let told = sent_keys(sql, large(), Some(4 << 30));
    assert_eq!(told.is_some(), NativeHost::HERE.is_some());
    assert!(sent_keys(sql, large(), Some(64 << 20)).is_none());
    let mut far = large();
    for chunk in &mut far.chunks {
        chunk.int_range = chunk.int_range.map(|(min, _)| (min, min + (1 << 40)));
    }
    assert!(sent_keys(sql, far, None).is_none());
    // Integers that are not in the order that their bits are as signed ones.
    let mut unsigned = large();
    unsigned.leaves[1].logical = Logical::Integer {
        bits: 64,
        signed: false,
    };
    assert!(sent_keys(sql, unsigned, None).is_none());
    // A file without its range in the footer.
    let mut unknown = large();
    unknown.chunks[1].int_range = None;
    assert!(sent_keys(sql, unknown, None).is_none());
}

/// An INNER or a FULL JOIN builds the side that sends fewer bytes, the left of equals; so does a
/// LEFT JOIN, but the right of equals; a SEMI or ANTI JOIN builds the right, whatever its size.
#[test]
fn a_join_builds_its_smaller_side_where_its_kind_lets_it() {
    let roles = |build, probe| Roles { build, probe };
    for kind in [Kind::Inner, Kind::Full] {
        assert_eq!(Roles::of(kind, [10, 5]), roles(1, 0));
        assert_eq!(Roles::of(kind, [5, 10]), roles(0, 1));
        assert_eq!(Roles::of(kind, [5, 5]), roles(0, 1));
    }
    assert_eq!(Roles::of(Kind::Left, [10, 5]), roles(1, 0));
    assert_eq!(Roles::of(Kind::Left, [5, 10]), roles(0, 1));
    assert_eq!(Roles::of(Kind::Left, [5, 5]), roles(1, 0));
    for kind in [Kind::Semi, Kind::Anti] {
        assert_eq!(Roles::of(kind, [5, 10]), roles(1, 0));
        assert_eq!(Roles::of(kind, [10, 5]), roles(1, 0));
    }
}

/// A WHERE's OR of one side's columns runs in its scan, but of the side a LEFT JOIN fills with
/// NULLs over the joined rows: there a row it drops would leave its left row paired with none.
#[test]
fn an_or_of_one_side_runs_in_its_scan_but_where_the_join_fills_it() {
    let filters = |kind: &str, side: &str| {
        let sql = format!(
            "SELECT COUNT(*) FROM hits a {kind} JOIN hits b ON a.n = b.n \
             WHERE (({side}.g = 'a' AND {side}.n > 2) OR {side}.n = 5)"
        );
        let exec = plan(&sql, tiny(), CrossSlot::Thread).unwrap();
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
            panic!("a join plans a graph");
        };
        let scans: usize = (tasks.iter())
            .filter_map(|task| match &task.program {
                TaskProgram::Scan(scan) => Some(scan.filter.len()),
                _ => None,
            })
            .sum();
        (scans, joins(&exec)[0].1.filter.len())
    };
    assert_eq!(filters("INNER", "a"), (1, 0));
    assert_eq!(filters("INNER", "b"), (1, 0));
    assert_eq!(filters("LEFT", "a"), (1, 0));
    assert_eq!(filters("LEFT", "b"), (0, 1));
    assert_eq!(filters("FULL", "a"), (0, 1));
}

/// A WHERE of what is computed of one side's columns runs in its scan where that has a value for
/// every row. A sum may overflow for a row that the join drops, so it is of the joined rows alone.
#[test]
fn a_computed_test_runs_in_its_sides_scan_where_no_row_fails_it() {
    let joined = |test: &str| {
        let sql = format!("SELECT COUNT(*) FROM hits a JOIN hits b ON a.n = b.n WHERE {test}");
        let exec = plan(&sql, tiny(), CrossSlot::Thread).unwrap();
        joins(&exec)[0].1.filter.len()
    };
    assert_eq!(joined("a.id < a.n"), 0);
    assert_eq!(joined("b.g LIKE '%a%'"), 0);
    assert_eq!(joined("a.id + a.n > 3"), 1);
    assert_eq!(joined("a.id < b.id"), 1);
}
