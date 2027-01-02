use super::memory::fused_bytes;
use super::*;
use crate::program::row_id::{row_id, RowPosition};
use crate::program::types::{
    AggExpr, AggKind, KeyOrder, Rank, SortKey, SortTarget, Window, WindowFunction,
};
use crate::tasks::finalise::coordinator::{ExportColumn, ExportFormat};
use crate::tasks::output::{Combines, Kept, RowOutput};
use crate::tasks::reduce::Unsupported;
use crate::tasks::row_sink::RowSink;
use crate::tasks::scan::program::ingest::IngestGroup;
use crate::tasks::scan::program::scanner::fixtures::{catalog, two_row_groups};
use crate::tasks::scan::program::scanner::ScannerSettings;
use crate::tasks::scan::program::{predicates_bytes, RowGroups, ScanInput};
use crate::tasks::scan::program::{
    Combine, Keep, RowSend, Rows, ScanOutput, ScanProgram, ScanSource, TopK,
};
use crate::tasks::scan::split_combine::{end_stream, group_rows, reduce};
use crate::transport::port_budget::Slots;
use crate::transport::spill::{Grant, Room};
use wcol_aggregate::combine::Route;
use wcol_aggregate::stream::HEADER_BYTES;
use wcol_data::catalog::{CatalogColumn, PhysicalType};
use wcol_data::error::ErrorClass;
use wcol_data::mask::words_for;
use wcol_data::SelectionMask;
use wcol_data::{IntValues, WcolBatch, WcolColumn};
use wcol_predicate::{CmpOp, Literal, Predicate, FILTER_BYTES};

fn program(filter: Vec<Predicate>, output: ScanOutput) -> ScanProgram {
    let source = ScanSource {
        input: ScanInput::Parquet(RowGroups {
            groups: two_row_groups(),
            scan: ScannerSettings {
                page_bytes: 1 << 20,
                dictionary_bytes: 1 << 20,
                string_bytes: 1 << 20,
                window: 4,
                reads: 4,
                read_bytes: 1 << 20,
                gap_bytes: 1 << 10,
            },
        }),
        claim_units: Vec::new(),
    };
    ScanProgram {
        batch_rows: 512,
        catalog: catalog(),
        source,
        computed: Vec::new(),
        filter,
        output,
    }
}

fn opened(filter: Vec<Predicate>, output: ScanOutput) -> Result<ScanTask, ScanTaskError> {
    ScanTask::open(&program(filter, output), 32 << 10)
}

/// The scan's lent columns, sent as `send` says.
fn rows(send: RowSend) -> ScanOutput {
    ScanOutput::Rows(Rows {
        columns: vec![0, 2],
        keep: Keep::All,
        send,
    })
}

/// `COUNT(*)` by `group_by`, to `partitions` reducers.
fn count_by(group_by: Vec<u32>, partitions: u32) -> ScanOutput {
    let count = AggExpr::CountStar;
    ScanOutput::Combine(vec![Combine {
        group_by,
        aggregates: vec![count],
        partitions,
        route: Route::Key,
        table_bytes: 1 << 20,
        smallest: None,
    }])
}

fn gt_zero() -> Predicate {
    Predicate::Compare {
        column: 0,
        op: CmpOp::Gt,
        value: Literal::Int(0),
    }
}

/// A rows scan keeps rows past the scanner's step, so it reserves room to copy each row
/// group's dictionaries; a top-k copies its rows out of theirs, and a combine reads the
/// scanner's own, so neither reserves any.
#[test]
fn only_a_rows_scan_reserves_dictionary_copies() {
    let reserved = |output| {
        let task = opened(Vec::new(), output).unwrap();
        task.memory().dictionary_copy_reserved
    };
    assert!(reserved(rows(RowSend::Coordinator)) > 0);
    assert_eq!(reserved(top_k(3)), 0);
    assert_eq!(reserved(count_by(vec![0], 1)), 0);
}

/// The first `n` rows by column 0 of columns 0 and 2, to the coordinator.
fn top_k(n: u64) -> ScanOutput {
    ScanOutput::Rows(Rows {
        columns: vec![0, 2],
        keep: Keep::Top(TopK {
            keys: vec![SortKey {
                target: SortTarget::Column(0),
                order: KeyOrder::ASCENDING,
            }],
            n,
        }),
        send: RowSend::Coordinator,
    })
}

/// A combine writes a port per partition, its frames at most a slot: a slot too small for
/// one group is refused at open, and by the planner's check for the slots it plans.
#[test]
fn a_combine_writes_a_port_per_partition_and_needs_a_slot_a_group_fits() {
    let count = program(Vec::new(), count_by(vec![0], 3));
    let task = ScanTask::open(&count, 32 << 10).unwrap();
    assert_eq!(task.ports(), 3);
    assert!(matches!(
        ScanTask::open(&count, 16).err(),
        Some(ScanTaskError::Combine(Unsupported::Config(_)))
    ));
    assert_eq!(check(&count), Ok(()));
}

/// The file columns of catalog columns `ids`.
fn file(ids: &[u32]) -> Vec<ExportColumn> {
    let sink = wcol_parquet::sink_columns(&catalog(), ids).unwrap();
    let columns = sink.into_iter().map(|column| ExportColumn {
        name: column.name,
        optional: column.optional,
        physical: column.physical,
        type_length: column.type_length,
        logical: column.logical,
        field_id: None,
    });
    columns.collect()
}

/// Each row output writes its ports: one, or one per range.
#[test]
fn row_outputs_write_their_ports() {
    let parquet = |partition_columns| RowSend::Parquet {
        format: ExportFormat::plain(100),
        columns: file(&[0, 2]),
        partition_columns,
    };
    let ranges = RowSend::Ranges {
        keys: vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }],
        splits: vec![vec![Literal::Int(10)], vec![Literal::Int(20)]],
    };
    for (send, ports) in [
        (RowSend::Coordinator, 1),
        (parquet(Vec::new()), 1),
        (parquet(vec![0]), 1),
        (ranges, 3),
    ] {
        let task =
            opened(Vec::new(), rows(send.clone())).unwrap_or_else(|err| panic!("{send:?}: {err}"));
        assert_eq!(task.ports(), ports, "{send:?}");
    }
}

#[test]
fn a_compare_filter_opens_with_scanner_fusion() {
    opened(vec![gt_zero()], rows(RowSend::Coordinator)).unwrap();
}

#[test]
fn fused_scan_starts_with_zero_counters() {
    let task = opened(vec![gt_zero()], rows(RowSend::Coordinator)).unwrap();
    assert_eq!(task.counters(), wcol_parquet::Counters::default());
}

#[test]
fn fused_plus_residual_without_output_materializes() {
    let filter = vec![
        gt_zero(),
        Predicate::Compare {
            column: 0,
            op: CmpOp::Gt,
            value: Literal::float(0.5),
        },
    ];
    let program = program(filter, count_by(Vec::new(), 1));
    let split = split_fusion(&program, &[0, 1, 2], None).unwrap();
    assert_eq!(split.fused.roles[0], wcol_parquet::ColumnRole::Materialize);
    assert_eq!(split.fused.specs.len(), 1);
    assert_eq!(split.remaining.len(), 1);
}

/// A list of integers on an integer column is the scanner's, as `<>` is: no batch filter runs.
#[test]
fn an_integer_list_fuses() {
    let listed = Predicate::In {
        column: 0,
        values: vec![Literal::Int(1), Literal::Int(2)],
        negated: false,
    };
    let program = program(vec![listed], count_by(Vec::new(), 1));
    let split = split_fusion(&program, &[0, 1, 2], None).unwrap();
    assert_eq!(split.fused.roles[0], wcol_parquet::ColumnRole::FilterOnly);
    assert_eq!(split.fused.specs.len(), 1);
    assert!(split.remaining.is_empty());
}

#[test]
fn fused_only_without_output_is_filter_only() {
    let program = program(vec![gt_zero()], count_by(Vec::new(), 1));
    let split = split_fusion(&program, &[0, 1, 2], None).unwrap();
    assert_eq!(split.fused.roles[0], wcol_parquet::ColumnRole::FilterOnly);
    assert!(split.remaining.is_empty());
}

#[test]
fn a_filter_on_a_column_the_scanner_does_not_plan_stays_on_the_batch_filter() {
    let filter = vec![
        gt_zero(),
        Predicate::In {
            column: 0,
            values: vec![Literal::Int(1)],
            negated: false,
        },
    ];
    let program = program(filter, rows(RowSend::Coordinator));
    let split = split_fusion(&program, &[1, 2], None).unwrap();
    assert!(
        split.fused.specs.is_empty(),
        "a synthetic column is not a Parquet page"
    );
    assert_eq!(split.remaining.len(), 2);
}

/// A list of row ids on the row-id column is the rows the scanner keeps; a second list, a
/// negated one, and other predicates on the column stay on the batch filter.
#[test]
fn a_list_of_row_ids_is_the_rows_the_scanner_keeps() {
    let list = |values: &[i64], negated| Predicate::In {
        column: 0,
        values: values.iter().map(|&id| Literal::Int(id)).collect(),
        negated,
    };
    let filter = vec![
        gt_zero(),
        list(&[9, 5], false),
        list(&[7], true),
        list(&[5], false),
    ];
    let program = program(filter, rows(RowSend::Coordinator));
    let split = split_fusion(&program, &[1, 2], Some(0)).unwrap();
    assert_eq!(split.row_ids, Some(vec![9, 5]));
    assert!(split.fused.specs.is_empty());
    assert_eq!(split.remaining.len(), 3);
    let without = split_fusion(&program, &[1, 2], None).unwrap();
    assert_eq!((without.row_ids, without.remaining.len()), (None, 4));
}

#[test]
fn row_ids_name_rows_of_the_scans_own_row_groups() {
    let id = |source, row_group, row| {
        let position = RowPosition {
            source,
            row_group,
            row,
        };
        row_id(position).unwrap()
    };
    let at = |source, row_group| IngestGroup {
        source,
        row_group,
        rows: 50,
        chunks: Vec::new(),
        deleted: Default::default(),
        constants: Default::default(),
    };
    // The scan reads row groups 7 and 2 of object 1 and 7 of object 0, in that order.
    let scanned = [at(1, 7), at(1, 2), at(0, 7)];
    let ids = vec![
        id(1, 2, 40),
        id(1, 7, 3),
        id(1, 2, 5),
        id(0, 7, 1),
        id(1, 3, 0),
        id(1, 2, 40),
        -1,
    ];
    assert_eq!(rows_named(ids, &scanned), [vec![3], vec![5, 40], vec![1]]);
    assert_eq!(rows_named(vec![], &scanned), vec![Vec::<u64>::new(); 3]);
}

/// A predicate the scanner does not fuse runs on a filter of the task's, which holds the mask of
/// the batch it filters, a byte for each entry of the dictionary it last tested, and an IN's
/// compiled list: the scan's floor counts them, a quarter of the scanner's dictionary room for
/// each such predicate, and the copy of the predicates the filter is built from. A fused one
/// is the scanner's, its acceptance in that room.
#[test]
fn a_scans_floor_holds_its_residual_filter() {
    let values = vec![Literal::Text("a".into()), Literal::Text("bc".into())];
    let listed = Predicate::In {
        column: 2,
        values: values.clone(),
        negated: false,
    };
    let none = residual_floor(Vec::new(), Vec::new());
    let floor = |filter: Vec<Predicate>| residual_floor(filter, Vec::new()) - none;
    assert_eq!(floor(vec![gt_zero()]), fused_bytes(&[gt_zero()]));
    let (test, filter) = (DICTIONARY_BYTES / 4 + FILTER_BYTES, filter_bytes());
    let residual = test + filter + wcol_predicate::in_bytes(&values);
    let one = [listed.clone()];
    assert_eq!(floor(one.to_vec()), residual + predicates_bytes(&one));
    let two = [listed.clone(), listed.clone()];
    let held = 2 * residual - filter + predicates_bytes(&two);
    assert_eq!(floor(two.to_vec()), held);
    // An OR's branches are filters of their own in a list of them. It has two masks, which come
    // to one a branch here.
    let or = [Predicate::Or(vec![vec![gt_zero()], vec![listed]])];
    let own = filter + FILTER_BYTES + size_of::<Vec<BatchFilter>>();
    let held = own + (test + filter) + residual + predicates_bytes(&or);
    assert_eq!(floor(or.to_vec()), held);
}

/// An integer list is the scanner's, as long as an IN (subquery)'s set may be: the floor holds
/// its copy and compiled list twice, for a bound that recompiles them while the last are held.
#[test]
fn a_scans_floor_holds_the_lists_it_fuses() {
    let values: Vec<Literal> = (0..10_000).map(Literal::Int).collect();
    let listed = [Predicate::In {
        column: 0,
        values: values.clone(),
        negated: false,
    }];
    let floor =
        residual_floor(listed.to_vec(), Vec::new()) - residual_floor(Vec::new(), Vec::new());
    let held = predicates_bytes(&listed) + wcol_predicate::in_bytes(&values);
    assert_eq!(floor, 2 * held);
}

/// A scan filters by the predicates it does not fuse before it computes its columns, and by
/// those that test a computed column after: two filters, each with its own mask, which the
/// scan's floor counts.
#[test]
fn a_scans_floor_holds_a_mask_for_each_of_its_filters() {
    let five = Computed {
        id: 3,
        expr: ColumnExpr::Constant(crate::program::compute::Value::Int(5)),
    };
    let listed = Predicate::In {
        column: 0,
        values: vec![Literal::Int(1)],
        negated: false,
    };
    let computed = Predicate::Compare {
        column: 3,
        op: CmpOp::Gt,
        value: Literal::Int(0),
    };
    let late = residual_floor(vec![listed.clone(), computed], vec![five.clone()])
        - residual_floor(vec![listed], vec![five]);
    // The late predicate's copy holds no more than itself, as it compares with a number.
    let test = DICTIONARY_BYTES / 4 + FILTER_BYTES;
    assert_eq!(late, test + filter_bytes() + size_of::<Predicate>());
}

/// A task's filter of no predicates, with the mask of the fixture's batches.
fn filter_bytes() -> usize {
    size_of::<TaskFilter>() + words_for(512) * size_of::<u32>()
}

/// The scanner's dictionary room in [`program`].
const DICTIONARY_BYTES: usize = 1 << 20;

/// The floor of a scan of `filter` computing `computed`, each a column after the fixture's,
/// past the program itself, which the floor holds while the task opens.
fn residual_floor(filter: Vec<Predicate>, computed: Vec<Computed>) -> usize {
    let slots = Slots {
        input: 0,
        output: 32 << 10,
    };
    let mut program = program(filter, count_by(vec![0], 1));
    program
        .catalog
        .extend(computed.iter().map(|_| catalog()[0].clone()));
    program.computed = computed;
    task_bytes(&program, slots, 1).unwrap() - program.heap_bytes()
}

/// A floor past what `usize` counts is refused, not a bug: its sizes are the plan's and its
/// files', here slots as large as memory and a footer's strings as long.
#[test]
fn a_floor_past_memory_is_refused() {
    let most = Slots {
        input: 0,
        output: usize::MAX,
    };
    let said = |refused: ScanTaskError| {
        let refused = WcolError::from(refused);
        (refused.class(), refused.as_str().to_string())
    };
    let program = program(Vec::new(), rows(RowSend::Coordinator));
    assert_eq!(
        said(task_bytes(&program, most, 2).unwrap_err()),
        (
            ErrorClass::Refused,
            "the scan task cannot open: the scan's floor is larger than memory".to_string()
        )
    );
    let output = crate::tasks::output::output_bytes(
        &program.output,
        &program.catalog,
        1024,
        usize::MAX,
        most,
    );
    assert_eq!(
        said(ScanTaskError::output(output.unwrap_err())),
        (
            ErrorClass::Refused,
            "the scan task cannot open: the output's floor is larger than memory".to_string()
        )
    );
}

/// A scan the scanner does not scan is its limit on a valid file, so its floor is refused with
/// the scanner's own message, as its planner refuses it: here a chunk past 128 TiB of its file.
#[test]
fn a_floor_of_a_scan_the_scanner_refuses_is_refused() {
    let slots = Slots {
        input: 0,
        output: 32 << 10,
    };
    let mut program = program(Vec::new(), rows(RowSend::Coordinator));
    let parquet = program.source.input.parquet_mut().unwrap();
    parquet.groups[1].chunks[0].offset = 1 << 47;
    let refused = task_bytes(&program, slots, 1).unwrap_err();
    let far = "scanner: column 2 of row group 3 ends past 128 TiB of its file";
    assert_eq!(
        refused,
        ScanTaskError::Open(WcolError::new(ErrorClass::Refused, far))
    );
    let refused = WcolError::from(refused);
    assert_eq!(refused.class(), ErrorClass::Refused);
    assert_eq!(
        refused.as_str(),
        format!("the scan task cannot open: {far}")
    );
}

#[test]
fn remaining_predicates_stay_on_the_batch_filter() {
    let like = Predicate::Like {
        column: 2,
        pattern: "%x%".into(),
        negated: false,
    };
    let or = Predicate::Or(vec![vec![gt_zero()], vec![like.clone()]]);
    opened(vec![gt_zero(), like], rows(RowSend::Coordinator)).unwrap();
    opened(vec![or], rows(RowSend::Coordinator)).unwrap();
}

#[test]
fn rows_to_the_coordinator_open_and_first_ask_for_a_read() {
    let mut task = opened(Vec::new(), rows(RowSend::Coordinator)).unwrap();
    let action = (0..8)
        .map(|_| task.step().unwrap())
        .find(|action| *action != Action::Progress);
    assert!(
        matches!(action, Some(Action::Read { source: 7, .. })),
        "{action:?}"
    );
    let mut out = [0; 16];
    assert!(matches!(
        task.write(1, &mut out),
        Err(ScanTaskError::Scan(_))
    ));
}

/// A rows output builds each batch's views of its columns in one room, allocated once.
#[test]
fn a_rows_output_builds_every_batch_s_column_views_in_one_room() {
    let ScanOutput::Rows(rows) = top_k(3) else {
        unreachable!("a top-k is a rows output")
    };
    let mut output = RowOutput::open(&rows, &catalog(), SLOT, 0, None).unwrap();
    let values: Vec<i64> = (0..64).rev().collect();
    let present = vec![1u8; values.len()];
    let columns = [0, 1, 2].map(|column| WcolColumn::I64 {
        column,
        values: IntValues::I64(&values),
        present: &present,
    });
    let batch = WcolBatch::new(values.len(), 0, &columns).unwrap();
    output.take(&batch, None).unwrap();
    let room = (output.views.as_ptr(), output.views.capacity());
    assert!(room.1 >= 2, "the first batch built two views there");
    for _ in 0..3 {
        output.take(&batch, None).unwrap();
        assert_eq!((output.views.as_ptr(), output.views.capacity()), room);
    }
}

/// A scan under a rank's limit sends each batch's rows within it, and ranks no more batches once
/// one has few past it.
#[test]
fn a_rank_s_limit_drops_rows_until_a_batch_has_few_past_it() {
    let first = Window {
        column: 9,
        function: WindowFunction::Rank {
            rank: Rank::RowNumber,
            at_most: Some(1),
        },
        partition: vec![0],
        order: Vec::new(),
    };
    let rows = Rows {
        columns: vec![0, 2],
        keep: Keep::First(first),
        send: RowSend::Coordinator,
    };
    let mut output = RowOutput::open(&rows, &catalog(), SLOT, 0, None).unwrap();
    // Rows in partitions of four, which it leaves one of; of two; and each in its own.
    for (rows_each, goes_on) in [(4, true), (2, true), (1, false)] {
        let values: Vec<i64> = (0..64).map(|row| row / rows_each).collect();
        let present = vec![1u8; values.len()];
        let columns = [0, 2].map(|column| WcolColumn::I64 {
            column,
            values: IntValues::I64(&values),
            present: &present,
        });
        let batch = WcolBatch::new(values.len(), 0, &columns).unwrap();
        output.take(&batch, None).unwrap();
        assert_eq!(matches!(output.kept, Kept::First(_)), goes_on);
    }
}

/// A top-k whose rows outgrow its room asks its host for more and holds the batch until the
/// host answers; granted, it goes on in the batch from the row it stopped at, by the residual
/// filter's mask of it, and refused, it fails.
#[test]
fn a_top_k_short_of_room_holds_its_batch_until_its_host_grants_more() {
    let ScanOutput::Rows(rows) = top_k(3) else {
        unreachable!("a top-k is a rows output")
    };
    let values: Vec<i64> = (0..64).rev().collect();
    let present = vec![1u8; values.len()];
    let columns = [0, 1, 2].map(|column| WcolColumn::I64 {
        column,
        values: IntValues::I64(&values),
        present: &present,
    });
    let batch = WcolBatch::new(values.len(), 0, &columns).unwrap();
    // Rows of values 0 to 9 pass the residual filter: the batch's last ten.
    let mut residual = SelectionMask::with_rows(values.len());
    (54..64).for_each(|row| residual.set_selected(row, true));
    let residual = residual.words();
    for granted in [true, false] {
        let mut output = RowOutput::open(&rows, &catalog(), SLOT, 0, None).unwrap();
        output.room = Room::new(0);
        output.take(&batch, residual).unwrap();
        let plan = output.growing().expect("the first row asks");
        assert!(plan.extra_bytes > 0);
        assert!(output.holding());
        if !granted {
            // The host's memory is short, not the engine wrong.
            let error = output.room.answer(Grant::Refused).unwrap_err();
            assert_eq!(error.class(), ErrorClass::Refused, "{error}");
            continue;
        }
        output.room.answer(Grant::Granted).unwrap();
        while output.holding() {
            output.offer(&batch, residual).unwrap();
            if output.growing().is_some() {
                output.room.answer(Grant::Granted).unwrap();
            }
        }
        let Kept::Top(top) = &mut output.kept else {
            panic!("a top-k that keeps no top");
        };
        let best = top.finish().unwrap().unwrap();
        let mut room = Vec::new();
        let WcolColumn::I64 { values, .. } = best.view_with(&mut room).columns[0] else {
            panic!("column 0 is integers");
        };
        assert_eq!(values, IntValues::I64(&[0, 1, 2]));
    }
}

/// A rows output copies a batch's text only once it has room for it: short of room, it asks
/// its host for room for the batch's text and holds the batch until the host answers; granted,
/// it copies the batch, and refused, it fails. A batch that fits the room is copied at once.
#[test]
fn a_rows_output_asks_room_for_a_batch_s_text_before_it_copies_it() {
    let ScanOutput::Rows(rows) = rows(RowSend::Coordinator) else {
        unreachable!("a rows output")
    };
    // Lent from a page: "one" and "two-three".
    let page = b"one-two-three";
    let (starts, lengths) = ([0u32, 4], [3u32, 9]);
    let present = [1u8, 1];
    let numbers = [7i64, 8];
    let columns = [
        WcolColumn::Utf8 {
            column: 0,
            offsets: &starts,
            lengths: Some(&lengths),
            bytes: page,
            present: &present,
        },
        WcolColumn::I64 {
            column: 2,
            values: IntValues::I64(&numbers),
            present: &present,
        },
    ];
    let batch = WcolBatch::new(2, 0, &columns).unwrap();
    for granted in [true, false] {
        let mut output = RowOutput::open(&rows, &catalog(), SLOT, 0, None).unwrap();
        output.take(&batch, None).unwrap();
        let plan = output.growing().expect("its text asks");
        assert!(plan.extra_bytes >= 12, "{plan:?}");
        assert!(output.holding());
        assert_eq!(output.sink.pending_port(), None, "nothing is copied yet");
        if !granted {
            // The host's memory is short, not the engine wrong.
            let error = output.room.answer(Grant::Refused).unwrap_err();
            assert_eq!(error.class(), ErrorClass::Refused, "{error}");
            continue;
        }
        output.room.answer(Grant::Granted).unwrap();
        output.offer(&batch, None).unwrap();
        assert!(!output.holding());
        assert_eq!(output.sink.pending_port(), Some(0));
        output.take(&batch, None).unwrap();
        assert!(output.growing().is_none() && !output.holding());
    }
}

/// A Parquet sink hands each batch's bytes to its port as rows arrive, so the task holds a
/// batch's bytes, not the file's: one file and partitioned files alike.
#[test]
fn parquet_bytes_wait_on_the_port_as_rows_arrive() {
    use wcol_data::{OwnedColumn, OwnedWcolBatch};
    let rows = |values: Vec<i64>| {
        let n = values.len();
        OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, values, vec![1; n])]).unwrap()
    };
    for partition_columns in [Vec::new(), vec![0]] {
        let columns = if partition_columns.is_empty() {
            vec![0]
        } else {
            vec![0, 1]
        };
        let send = RowSend::Parquet {
            format: ExportFormat::plain(2),
            columns: file(&columns),
            partition_columns: partition_columns.clone(),
        };
        let mut sink = RowSink::open(&send, &columns, &catalog(), 1 << 16).unwrap();
        let mut batch = rows(vec![1, 2, 3, 4]);
        if !partition_columns.is_empty() {
            let part = vec![OwnedColumn::f64(1, vec![0.5; 4], vec![1; 4])];
            batch
                .append_columns(OwnedWcolBatch::of_columns(part).unwrap())
                .unwrap();
        }
        sink.push(batch).unwrap();
        assert_eq!(sink.pending_port(), Some(0), "{send:?}");
        let mut out = [0; 1 << 16];
        let n = sink.write(0, &mut out).unwrap();
        assert!(n > 4, "{send:?}: {n} bytes");
        assert_eq!(sink.pending_port(), None, "{send:?}");
    }
}

const SLOT: usize = 32 << 10;
const INT64: PhysicalType = PhysicalType::Int64;

fn numbers(names: &[&str]) -> Vec<CatalogColumn> {
    names
        .iter()
        .map(|name| CatalogColumn {
            name: (*name).into(),
            physical: INT64,
            type_length: 0,
            logical: wcol_data::catalog::Logical::None,
            max_def: 1,
            max_rep: 0,
            null_free: false,
        })
        .collect()
}

fn computation(
    group_by: Vec<u32>,
    aggregates: Vec<AggExpr>,
    partitions: u32,
    table_bytes: u64,
) -> Combine {
    Combine {
        group_by,
        aggregates,
        partitions,
        route: Route::Key,
        table_bytes,
        smallest: None,
    }
}

fn tiny_write(
    combines: &mut Combines,
    lent: Option<&WcolBatch<'_>>,
    frames: &mut [Vec<u8>],
    slot: &mut [u8],
) {
    while let Some(port) = combines.pending_port() {
        assert_eq!(
            combines
                .write(port, &mut slot[..HEADER_BYTES - 1], lent)
                .unwrap(),
            Written::Bytes(0),
            "a frame does not fit a buffer smaller than a header"
        );
        let Written::Bytes(n) = combines.write(port, slot, lent).unwrap() else {
            panic!("a table's frames go whole");
        };
        assert!(n >= HEADER_BYTES);
        if n > HEADER_BYTES {
            frames[port as usize].extend_from_slice(&slot[..n]);
        }
    }
}

/// Two sequential computations, a tiny combiner table, and a write buffer smaller than a
/// frame: the first fills mid-batch, drains, resumes; the second then takes the same rows.
/// COUNT(*) and COUNT(DISTINCT) match a large-table reference — no missed or duplicated rows.
#[test]
fn two_computations_resume_without_missing_or_duplicating_rows() {
    let n = 800;
    let catalog = numbers(&["g", "v"]);
    let g: Vec<i64> = (0..n as i64).map(|r| r % 40).collect();
    let v: Vec<i64> = (0..n as i64).map(|r| r % 17).collect();
    let present = vec![1u8; n];
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&g),
            present: &present,
        },
        WcolColumn::I64 {
            column: 1,
            values: IntValues::I64(&v),
            present: &present,
        },
    ];
    let batch = WcolBatch::new(n, 0, &columns).unwrap();
    let selection = SelectionMask::all(n);
    let ordinary = |bytes| computation(vec![0], vec![AggExpr::CountStar], 2, bytes);
    let distinct = |bytes| {
        computation(
            vec![0],
            vec![AggExpr::of(AggKind::CountDistinct, 1)],
            2,
            bytes,
        )
    };
    let least = |job: Combine| {
        let err = Combines::open(&[job], &catalog, SLOT, n).err();
        let Some(Unsupported::Budget(least)) = err else {
            panic!("{err:?}");
        };
        least as u64 + 4096
    };
    let small_ord = least(ordinary(0));
    let small_dist = least(distinct(0));

    let run = |ord_bytes, dist_bytes| {
        let mut combines = Combines::open(
            &[ordinary(ord_bytes), distinct(dist_bytes)],
            &catalog,
            SLOT,
            n,
        )
        .unwrap();
        assert_eq!(combines.ports(), 4);
        let mut frames = vec![Vec::new(); 4];
        let mut slot = vec![0; SLOT];
        let mut takes = 0u32;
        combines.begin(&batch, selection.words()).unwrap();
        takes += 1;
        tiny_write(&mut combines, Some(&batch), &mut frames, &mut slot);
        while combines.holding() {
            combines.feed(&batch, selection.words()).unwrap();
            takes += 1;
            tiny_write(&mut combines, Some(&batch), &mut frames, &mut slot);
        }
        combines.end().unwrap();
        tiny_write(&mut combines, None, &mut frames, &mut slot);
        (frames, takes)
    };

    let (large_frames, large_takes) = run(4 << 20, 4 << 20);
    assert_eq!(large_takes, 1, "a large table consumes the batch once");
    let (small_frames, small_takes) = run(small_ord, small_dist);
    assert!(
        small_takes > 1,
        "a small table flushes mid-batch and resumes: {small_takes} takes"
    );

    let ord_schema = crate::tasks::reduce::schema(&[0], &[AggExpr::CountStar], &catalog).unwrap();
    let dist_schema =
        crate::tasks::reduce::schema(&[0], &[AggExpr::of(AggKind::CountDistinct, 1)], &catalog)
            .unwrap();
    let counts = |frames: &[Vec<u8>],
                  schema: &wcol_aggregate::schema::Schema,
                  ports: std::ops::Range<usize>| {
        let mut streams: Vec<Vec<u8>> = frames[ports].to_vec();
        for stream in &mut streams {
            end_stream(stream);
        }
        let refs: Vec<&[u8]> = streams.iter().map(|s| s.as_slice()).collect();
        let reduced = reduce(schema.clone(), None, &refs, 4 << 20, 0, None, None).unwrap();
        let mut map = std::collections::BTreeMap::new();
        for (key, row) in group_rows(schema, &reduced.bytes).unwrap() {
            map.insert(key, row);
        }
        map
    };
    assert_eq!(
        counts(&small_frames, &ord_schema, 0..2),
        counts(&large_frames, &ord_schema, 0..2),
        "COUNT(*) after resume"
    );
    assert_eq!(
        counts(&small_frames, &dist_schema, 2..4),
        counts(&large_frames, &dist_schema, 2..4),
        "COUNT(DISTINCT) after resume"
    );
}

/// A text MIN's value longer than a state holds fails as the reducer's does: the request's.
#[test]
fn a_text_min_too_long_to_hold_is_refused() {
    let mut catalog = numbers(&["g"]);
    catalog.push(CatalogColumn {
        name: "s".into(),
        physical: PhysicalType::ByteArray,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
        null_free: false,
        logical: wcol_data::catalog::Logical::None,
    });
    let long = vec![b'x'; wcol_aggregate::text::MAX_TEXT + 1];
    let (g, present, offsets) = ([1i64], [1u8], [0, long.len() as u32]);
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&g),
            present: &present,
        },
        WcolColumn::Utf8 {
            column: 1,
            offsets: &offsets,
            lengths: None,
            bytes: &long,
            present: &present,
        },
    ];
    let batch = WcolBatch::new(1, 0, &columns).unwrap();
    let min = computation(vec![0], vec![AggExpr::of(AggKind::Min, 1)], 1, 4 << 20);
    let mut combines = Combines::open(&[min], &catalog, SLOT, 1).unwrap();
    let error = combines.begin(&batch, None).unwrap_err();
    assert!(error.as_str().contains("never cut"), "{error}");
    assert_eq!(error.class(), ErrorClass::Refused);
}
