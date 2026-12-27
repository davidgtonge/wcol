//! What moves on a graph's edges, and how.

use super::*;

/// A job planned for the native host moves each edge between slots on threads, and keeps
/// each edge within a slot in process (`docs/native-host.md` decision 5). Planned for Workers,
/// the same job crosses Durable Objects, and the native host refuses it rather than run edges
/// other than as they are declared.
#[test]
fn a_native_plan_moves_edges_between_slots_on_threads() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"hashReducers":2}}"#
    );
    let planned = |body: &str| {
        let host = PlanRequest {
            // `request`'s is the native host's, whatever `body` says.
            job: job_sources(body).unwrap().0,
            min_bytes_per_node: Some(1),
            ..request(body, &[&file], 3, BATCH_ROWS).unwrap()
        };
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = plan_next(&host, &[]).unwrap()
        else {
            panic!("expected json");
        };
        exec
    };
    let transports = |exec: &ExecutionPlan| {
        let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = exec else {
            panic!("expected a graph");
        };
        let slot = |id: u32| tasks.iter().find(|task| task.id == id).unwrap().slot;
        edges
            .iter()
            .map(|edge| (slot(edge.from) == slot(edge.to), edge.transport))
            .collect::<Vec<_>>()
    };
    let native = planned(&for_native(&body));
    let edges = transports(&native);
    assert!(edges.contains(&(false, EdgeTransport::Thread)), "{edges:?}");
    for (same_slot, transport) in edges {
        let expected = if same_slot {
            EdgeTransport::InProcess
        } else {
            EdgeTransport::Thread
        };
        assert!(
            transport == expected || transport == EdgeTransport::Colocated,
            "{transport:?}"
        );
    }
    let workers = planned(&body);
    assert!(transports(&workers).contains(&(false, EdgeTransport::DoRpcWcs)));
    for executor in executors() {
        match run_native(
            &workers,
            &[Source::Memory(&file)],
            executor,
            u64::MAX,
            |_| Vec::new(),
        ) {
            Err(NativeError::Graph(why)) => {
                assert!(why.contains("planned for Workers"), "{executor:?}: {why}")
            }
            other => panic!("{executor:?}: {other:?}"),
        }
    }
    let mars = body.replacen('{', r#"{"host":"mars","#, 1);
    assert!(matches!(
        job_sources(&mars),
        Err(why) if why.as_str().contains("unknown host") && why.class() == ErrorClass::BadInput
    ));
}

/// A reducer's frames are cut to its output edge, which holds one widest group, two approximate
/// distinct sketches of over 32 KiB, whatever the finaliser's fan-in: 128 reducers (counts are
/// powers of two) answer as two do, and the finaliser's input slots are counted in the budget.
#[test]
fn many_reducers_carry_their_widest_group() {
    let file = fixture();
    let sql = "SELECT d, APPROX_COUNT_DISTINCT(p) AS a, APPROX_COUNT_DISTINCT(d) AS b \
               FROM t GROUP BY d";
    let plan = |reducers: u32| json_job(&file, sql, 3, &format!(r#","hashReducers":{reducers}"#));
    let expected = native_answer(&file, &plan(2), Order::Tiers);
    for reducers in [64, 128] {
        let plan = plan(reducers);
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &plan else {
            panic!("expected json");
        };
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = exec else {
            panic!("a graph");
        };
        assert_eq!(
            tasks.iter().filter(|task| is_reducer(task)).count(),
            reducers as usize
        );
        assert_eq!(
            native_answer(&file, &plan, Order::Tiers),
            expected,
            "{reducers}"
        );
        let floors = check_budget(exec, Order::Tiers, u64::MAX).unwrap();
        // The root alone holds a slot of at least 32 KiB for each reducer.
        assert!(
            floors > u64::from(reducers) * (32 << 10),
            "{reducers}: {floors}"
        );
    }
}

/// One row group of a PLAIN string column `s`.
fn strings_fixture(values: &[&[u8]]) -> Vec<u8> {
    use compact_parquet_thrift::encode::{
        scratch_len, write_file, ChunkPlace, Column, ColumnValues, UNCOMPRESSED,
    };
    let bytes: usize = values.iter().map(|value| value.len() + 4).sum();
    let column = Column {
        name: "s",
        rows: values.len(),
        codec: UNCOMPRESSED,
        present: None,
        values: ColumnValues::Bytes(values),
    };
    let mut places = [ChunkPlace::default()];
    let mut scratch = vec![0u8; scratch_len(values.len(), bytes).unwrap()];
    let mut table = vec![0u32; 256];
    let mut file = vec![0u8; 2 * bytes + (1 << 20)];
    let n = write_file(
        &mut file,
        values.len() as i64,
        std::slice::from_ref(&column),
        &mut places,
        &mut scratch,
        &mut table,
    )
    .unwrap();
    file.truncate(n);
    file
}

/// The longest string value a group of `GROUP BY s` with `COUNT(*)` holds on an edge of `edge`
/// bytes. A frame is at most the edge, its stream header 32 bytes of it; one group needs the
/// frame's 48-byte header, its one row word, its key's hash and two key offsets; and its key is
/// a NULL mask and the value's length, 8 bytes, then the value.
fn longest_key_value(edge: usize) -> usize {
    edge - 32 - (48 + 8 + 8 + 2 * 4) - 8
}

/// `GROUP BY s` over "a", "b", "a" and one value of `len` bytes, planned with `hints`: each
/// group's value length and count, sorted.
fn group_long_key(
    len: usize,
    hints: &str,
    executor: Executor,
) -> Result<Vec<(usize, u64)>, NativeError> {
    let long = vec![b'k'; len];
    let file = strings_fixture(&[b"a", &long, b"a", b"b"]);
    let sql = "SELECT s, COUNT(*) AS c FROM t GROUP BY s";
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = json_job(&file, sql, 1, hints)
    else {
        panic!("expected json");
    };
    let run = run_native(&exec, &[Source::Memory(&file)], executor, u64::MAX, |_| {
        Vec::new()
    })?;
    let json = result_json(&exec, &columns, run.sinks[0].out.clone(), row_cap).unwrap();
    let answer: serde_json::Value = serde_json::from_str(&json).unwrap();
    let mut groups: Vec<(usize, u64)> = answer["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row[0].as_str().unwrap().len(), row[1].as_u64().unwrap()))
        .collect();
    groups.sort_unstable();
    Ok(groups)
}

/// A group key's size is not known when its tasks open: a string value can be any length. A
/// frame is never split across buffers, and every edge is one size, so a key that just fits its
/// frame arrives whole, however many reducers its scan feeds and they feed the root. One a
/// byte longer fails the run with a typed error naming it (`CombineError::KeyTooLong`), rather
/// than being cut or carried in pieces.
#[test]
fn a_group_key_a_frame_holds_arrives_whole_and_a_longer_one_fails() {
    let fits = longest_key_value(EDGE_BYTES);
    for hints in ["", r#","hashReducers":128"#] {
        for executor in [Executor::from(Order::Tiers), Threads::new(4).into()] {
            assert_eq!(
                group_long_key(fits, hints, executor),
                Ok(vec![(1, 1), (1, 2), (fits, 1)]),
                "{executor:?}"
            );
            match group_long_key(fits + 1, hints, executor) {
                Err(NativeError::Task { error, .. }) => {
                    assert_eq!(error.class(), ErrorClass::Refused, "{error}");
                    let why = error.as_str();
                    assert!(why.contains("longer than a frame holds"), "{why}")
                }
                other => panic!("{executor:?}: a key over a frame gave {other:?}"),
            }
        }
    }
}

/// A file of row groups of the optional text column `s`, two rows each, dictionary-encoded:
/// a group's two values, or two NULLs and a dictionary of no entries (`None`), as Arrow and
/// parquet-go write a chunk without values. compact-parquet-thrift writes such a data page as
/// its levels alone, with no bit width before its ids, as DuckDB reads it too.
fn text_groups_fixture(groups: &[Option<[&[u8]; 2]>]) -> Vec<u8> {
    use compact_parquet_thrift::encode::{
        write_footer, write_magic, write_row_group, ChunkPlace, Column, ColumnValues,
        RowGroupFooter, UNCOMPRESSED,
    };
    let columns: Vec<Column<'_>> = groups
        .iter()
        .map(|group| {
            let (dictionary, ids, present): (&[&[u8]], &[u32], &[u8]) = match group {
                Some(values) => (values, &[0, 1], &[0b11]),
                None => (&[], &[], &[0b00]),
            };
            Column {
                name: "s",
                rows: 2,
                codec: UNCOMPRESSED,
                present: Some(present),
                values: ColumnValues::DictBytes { dictionary, ids },
            }
        })
        .collect();
    let mut file = vec![0u8; 1 << 16];
    let (mut scratch, mut table) = (vec![0u8; 1 << 12], vec![0u32; 256]);
    let mut places = vec![[ChunkPlace::default()]; groups.len()];
    let mut at = write_magic(&mut file).unwrap();
    for (column, [place]) in columns.iter().zip(&mut places) {
        let columns = std::slice::from_ref(column);
        let out = &mut file[at..];
        let n = write_row_group(
            out,
            2,
            columns,
            std::slice::from_mut(place),
            &mut scratch,
            &mut table,
        );
        place.offset += at as u64;
        place.data_page_offset += at as u64;
        place.dictionary_page_offset = place.dictionary_page_offset.map(|o| o + at as u64);
        at += n.unwrap();
    }
    let footers: Vec<RowGroupFooter<'_>> = (columns.iter().zip(&places))
        .map(|(column, places)| RowGroupFooter {
            num_rows: 2,
            columns: std::slice::from_ref(column),
            places,
        })
        .collect();
    at += write_footer(&mut file[at..], &columns[..1], &footers).unwrap();
    file.truncate(at);
    file
}

/// A column chunk NULL in every row may come with an empty dictionary page, against which the
/// receiver of its rows decodes their ids: the dictionary goes as a frame of no entries. Here
/// `s` is NULL in every row of row groups 0 and 2, each with one, and has values in 1 and 3.
/// Its rows reach one root from one scan and from four, and the ranges of an ordered export on
/// two and four, on every executor.
#[test]
fn rows_over_an_empty_dictionary_reach_their_root_and_ranges() {
    use wcol_exec::tasks::scan::program::RowSend;
    let file = text_groups_fixture(&[None, Some([b"b", b"a"]), None, Some([b"c", b"a"])]);
    let ordered = [
        r#"["a"]"#, r#"["a"]"#, r#"["b"]"#, r#"["c"]"#, "[null]", "[null]", "[null]", "[null]",
    ];
    let mut every = ordered.map(String::from).to_vec();
    every.sort();
    for nodes in [1, 4] {
        let plan = spread_job(&json_body("SELECT s FROM t", ""), &file, nodes);
        assert_eq!(scan_programs(&plan), nodes as usize);
        for order in executors() {
            let rows = json_rows(&native_answer(&file, &plan, order), true);
            assert_eq!(rows, every, "on {nodes}, {order:?}");
        }
    }
    let sql = "SELECT s FROM t ORDER BY s";
    for nodes in [2, 4] {
        let exec = export_plan(&file, Some(sql), nodes, 1, "", "", Some(1));
        let sent = scan_sends(&exec);
        assert!(sent
            .iter()
            .all(|send| matches!(send, RowSend::Ranges { .. })));
        for order in executors() {
            // Range workers write their files in range order.
            let rows: Vec<String> = native(&file, &exec, order)
                .iter()
                .flat_map(|part| every_row(part))
                .collect();
            assert_eq!(rows, ordered, "on {nodes}, {order:?}");
        }
    }
}

/// A combine's frames are cut to its output edge, which holds one widest group, two approximate
/// distinct sketches of over 32 KiB, whatever the reducer's fan-in: 65 and 128 scans answer as
/// two do, and each reducer's input slots are counted in the budget.
#[test]
fn many_scans_carry_their_widest_group() {
    let sql = "SELECT d, APPROX_COUNT_DISTINCT(p) AS a, APPROX_COUNT_DISTINCT(d) AS b \
               FROM t GROUP BY d ORDER BY d";
    let expected = r#"{"columns":["d","a","b"],"rows":[[0,7,1],[1,7,1],[2,7,1],[3,7,1]]}"#;
    for scans in [65, 128] {
        // A row group a scan: the planner spreads row groups evenly over its scans.
        let file = many_groups_fixture(scans, 64);
        let plan = |nodes: u32| json_job(&file, sql, nodes, r#","hashReducers":2"#);
        assert_eq!(native_answer(&file, &plan(2), Order::Tiers), expected);
        let plan = plan(scans as u32);
        assert_eq!(scan_programs(&plan), scans);
        assert_eq!(
            native_answer(&file, &plan, Order::Tiers),
            expected,
            "{scans}"
        );
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &plan else {
            panic!("expected json");
        };
        let floors = check_budget(exec, Order::Tiers, u64::MAX).unwrap();
        // Each of the two reducers holds a slot of more than 32 KiB for each scan.
        assert!(floors > 2 * scans as u64 * (32 << 10), "{scans}: {floors}");
    }
}

/// Streams longer than a slot: an edge copies a 128 KiB output slot in pieces its consumer's
/// 64 KiB input slot holds, and a scan finishes with more output than one slot.
#[test]
fn run_native_carries_streams_longer_than_a_slot() {
    let file = big_fixture(200_000);
    let exec = export_job(&file, Some("SELECT v FROM t ORDER BY v"), 1, 512 << 20);
    let (_, expected) = run_graph(&file, &exec);
    let ExecutionPlan::Graph(ExecutionGraph { edges, .. }) = &exec else {
        panic!("expected a graph");
    };
    assert!(!edges.is_empty());
    let rows = |parts: &[Vec<u8>]| {
        query(
            &parts[0],
            "SELECT COUNT(*), MIN(v), MAX(v), SUM(v) FROM t",
            1,
        )
    };
    for order in [Order::Tiers, Order::Seeded(0), Order::Seeded(1)] {
        let got = native(&file, &exec, order);
        assert_eq!(got.len(), 1);
        assert!(got[0].len() > 512 << 10, "{} bytes", got[0].len());
        assert_eq!(rows(&got), rows(&expected), "{order:?}");
        let order_by = "SELECT v FROM t LIMIT 3 OFFSET 150000";
        assert_eq!(
            query(&got[0], order_by, 1),
            query(&expected[0], order_by, 1)
        );
    }
}
