//! Arrow tables as queries read them: the answers are those over the files the tables were read
//! from, however their arrays are laid out; and what is refused.

use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::StringViewBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Int32Type, Int64Type, Int8Type};
use arrow_array::{
    make_array, new_null_array, Array, ArrayRef, BooleanArray, DictionaryArray,
    FixedSizeBinaryArray, Int32Array, Int64Array, Int8Array, PrimitiveArray, RecordBatch,
    RecordBatchIterator, RecordBatchReader, StringArray, UInt32Array, UInt64Array,
};
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
use serde_json::Value;
use wcol::query::{Limits, Query, Table, Tables};
use wcol::{Executor, Threads};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

const HITS: &str = "data/hits_subset_500k.parquet";
const DUCKDB: &str = "tests/fixtures/duckdb";

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn query(tables: Arc<Tables>, sql: &str) -> Query {
    Query {
        tables,
        sql: sql.into(),
        limits: Limits {
            scans: 1,
            memory: 1 << 30,
        },
    }
}

fn files(name: &str, paths: Vec<PathBuf>) -> Table {
    Table {
        name: name.into(),
        files: paths,
        types: Vec::new(),
        uncut: false,
    }
}

/// `sql`'s answer over `tables`, its rows in the order of their text.
fn rows(tables: &Arc<Tables>, sql: &str) -> WcolResult<Value> {
    let run = query(Arc::clone(tables), sql).json(0, Executor::Threads(Threads::new(2)))?;
    let mut answer: Value = serde_json::from_str(&run.json).unwrap();
    let rows = answer["rows"].as_array_mut().unwrap();
    rows.sort_by_cached_key(Value::to_string);
    Ok(answer)
}

/// All that `sql` gives of `tables`, as record batches.
fn read(tables: &Arc<Tables>, sql: &str) -> Result<Vec<RecordBatch>, String> {
    let query = query(Arc::clone(tables), sql);
    let batches = wcol_arrow::record_batches(query, Threads::new(1), Arc::default());
    let batches = batches.map_err(|why| why.to_string())?;
    let schema = arrow_array::RecordBatchReader::schema(&batches);
    let batches = batches.collect::<Result<Vec<_>, _>>();
    let mut batches = batches.map_err(|why| why.to_string())?;
    if batches.is_empty() {
        batches.push(RecordBatch::new_empty(schema));
    }
    Ok(batches)
}

fn with(tables: Tables, name: &str, batches: Vec<RecordBatch>) -> WcolResult<Tables> {
    let schema = batches[0].schema();
    let batches = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    tables.with_arrow(name, wcol_arrow::table(batches)?)
}

fn one(batches: Vec<RecordBatch>) -> WcolResult<Arc<Tables>> {
    with(Tables::open(Vec::new())?, "t", batches).map(Arc::new)
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable(
        columns.into_iter().map(|(name, array)| (name, array, true)),
    )
    .unwrap()
}

/// `batches` with every array laid out as `lay` lays it.
fn laid(batches: &[RecordBatch], lay: impl Fn(&ArrayRef) -> ArrayRef) -> Vec<RecordBatch> {
    let lay = |batch: &RecordBatch| {
        let columns: Vec<ArrayRef> = batch.columns().iter().map(&lay).collect();
        let fields = batch
            .schema()
            .fields()
            .iter()
            .zip(&columns)
            .map(|(field, column)| {
                field
                    .as_ref()
                    .clone()
                    .with_data_type(column.data_type().clone())
            })
            .collect::<Vec<Field>>();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    };
    batches.iter().map(lay).collect()
}

/// `array`, of text, as a dictionary of views.
fn keyed_views(array: &ArrayRef) -> ArrayRef {
    let ty = DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into());
    let keyed = cast(array, &ty).unwrap();
    let keyed = keyed.as_dictionary::<Int32Type>();
    let views = cast(keyed.values(), &DataType::Utf8View).unwrap();
    Arc::new(keyed.with_values(views))
}

/// How many layouts [`laid_out`] has.
const LAYOUTS: usize = 5;

/// `batches` in one of the layouts a column's values may have: 0, as they are; 1, the 64-bit
/// ones; 2, dictionaries, from the middle of longer arrays; 3, views; 4, dictionaries of views.
fn laid_out(batches: &[RecordBatch], layout: usize) -> Vec<RecordBatch> {
    let ty = |ty: &DataType| match (layout, ty) {
        (1, DataType::Utf8) => DataType::LargeUtf8,
        (1, DataType::Binary) => DataType::LargeBinary,
        (2, DataType::Utf8) => DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into()),
        (3, DataType::Utf8) => DataType::Utf8View,
        (3, DataType::Binary) => DataType::BinaryView,
        _ => ty.clone(),
    };
    let laid = laid(batches, |array| match (layout, array.data_type()) {
        (4, DataType::Utf8) => keyed_views(array),
        (_, from) => cast(array, &ty(from)).unwrap(),
    });
    let cut = laid.iter().flat_map(|batch| {
        let first = if layout >= 2 { batch.num_rows() / 3 } else { 0 };
        [
            batch.slice(0, first),
            batch.slice(first, batch.num_rows() - first),
        ]
    });
    cut.collect()
}

/// `answer` without its TIMEs' mark of UTC, which Arrow has no place for.
fn unmarked(mut answer: Value) -> Value {
    let rows = answer["rows"].as_array_mut().unwrap();
    for cell in rows.iter_mut().flat_map(|row| row.as_array_mut().unwrap()) {
        let time = cell
            .as_str()
            .filter(|text| text.as_bytes().get(2) == Some(&b':'));
        if let Some(bare) = time.and_then(|time| time.strip_suffix("+00")) {
            *cell = bare.into();
        }
    }
    answer
}

/// Files whose statistics are wrong, which an answer from them alone repeats.
const WRONG_STATISTICS: [&str; 2] = ["out_of_range_stats", "understated_stats"];

/// Queries of the feature matrix and over DuckDB's files: over each table as Arrow, in each
/// layout, the answer is the one over its file, or both are refused.
#[test]
fn a_query_over_arrow_answers_as_over_its_file() {
    let list = |list: &str, under: &str, name: &str| -> Vec<(Vec<Table>, String)> {
        let path = |file: &Value| root().join(under).join(file.as_str().unwrap());
        let text = std::fs::read_to_string(root().join(list)).unwrap();
        let cases = text.lines().map(|line| serde_json::from_str(line).unwrap());
        let small = cases.filter(|case: &Value| {
            let read = format!("{} {}", case["file"], case["tables"]);
            !read.contains(HITS) && !WRONG_STATISTICS.iter().any(|file| read.contains(file))
        });
        small
            .map(|case| {
                let tables = match case["tables"].as_object() {
                    Some(tables) => (tables.iter())
                        .map(|(name, paths)| {
                            files(name, paths.as_array().unwrap().iter().map(path).collect())
                        })
                        .collect(),
                    None => vec![files(name, vec![path(&case["file"])])],
                };
                (tables, case["sql"].as_str().unwrap().to_string())
            })
            .collect()
    };
    let cases = [
        list("tests/fixtures/features/cases.jsonl", "", "hits"),
        list(&format!("{DUCKDB}/answers.jsonl"), DUCKDB, "t"),
    ]
    .concat();
    /// Whether it was answered both ways, over Arrow of `layout`: `None` if its tables have no
    /// Arrow, or both refuse it.
    fn compare(layout: usize, tables: &[Table], sql: &str) -> Option<Result<(), String>> {
        let over_files = Arc::new(Tables::open(tables.to_vec()).ok()?);
        let held = tables
            .iter()
            .try_fold(Tables::open(Vec::new()).ok()?, |held, table| {
                let own = Arc::new(Tables::open(vec![table.clone()]).ok()?);
                let read = read(&own, &format!("SELECT * FROM {}", table.name)).ok()?;
                Some(with(held, &table.name, laid_out(&read, layout)).unwrap())
            });
        match (rows(&over_files, sql), rows(&Arc::new(held?), sql)) {
            (Ok(expected), Ok(got)) if unmarked(expected.clone()) == got => Some(Ok(())),
            (Err(_), Err(_)) => None,
            (expected, got) => Some(Err(format!(
                "layout {layout}: {sql}\n  {expected:?}\n  {got:?}"
            ))),
        }
    }
    let ended: Vec<Option<Result<(), String>>> = std::thread::scope(|scope| {
        let workers: Vec<_> = (cases.chunks(cases.len().div_ceil(4)))
            .map(|cases| {
                let run = |(at, (tables, sql)): (usize, &(Vec<Table>, String))| {
                    compare(at % LAYOUTS, tables, sql)
                };
                scope.spawn(move || cases.iter().enumerate().map(run).collect::<Vec<_>>())
            })
            .collect();
        (workers.into_iter())
            .flat_map(|worker| worker.join().unwrap())
            .collect()
    });
    let same = ended.iter().filter(|ended| **ended == Some(Ok(()))).count();
    println!("{same} of {} queries answered over Arrow", ended.len());
    let wrong: Vec<String> = ended
        .into_iter()
        .flatten()
        .filter_map(Result::err)
        .collect();
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    assert!(
        same > 1_500,
        "a third of the queries have an answer over Arrow"
    );
}

/// `array` with values under its NULLs, and rows before its first.
fn over_garbage(values: ArrayRef, valid: Vec<bool>) -> ArrayRef {
    let nulls = arrow_array::BooleanArray::from(valid).values().clone();
    let data = values.to_data().into_builder();
    make_array(data.nulls(Some(nulls.into())).build().unwrap()).slice(1, values.len() - 1)
}

#[test]
fn what_lies_under_a_null_is_not_read() {
    let valid = vec![true, true, false, true, false];
    let garbage = |values: ArrayRef| over_garbage(values, valid.clone());
    let units = PrimitiveArray::<Decimal128Type>::from(vec![9, 150, i128::MAX, 250, i128::MIN]);
    let keys = PrimitiveArray::<Int8Type>::from(vec![0, 1, 1, 0, 0]);
    let texts = Arc::new(StringArray::from(vec!["x", "yy"])) as ArrayRef;
    let keyed = DictionaryArray::new(keys, texts);
    let t = one(vec![batch(vec![
        (
            "i",
            garbage(Arc::new(Int32Array::from(vec![9, 1, 99, 3, -99]))),
        ),
        (
            "u",
            garbage(Arc::new(UInt64Array::from(vec![
                9,
                1,
                u64::MAX,
                3,
                u64::MAX,
            ]))),
        ),
        (
            "s",
            garbage(Arc::new(StringArray::from(vec![
                "z", "a", "garbage", "c", "zz",
            ]))),
        ),
        (
            "b",
            garbage(Arc::new(BooleanArray::from(vec![
                true, false, true, true, true,
            ]))),
        ),
        (
            "d",
            garbage(Arc::new(units.with_precision_and_scale(10, 2).unwrap())),
        ),
        ("k", garbage(Arc::new(keyed))),
    ])])
    .unwrap();
    for (sql, expected) in [
        (
            "SELECT SUM(i), MIN(i), MAX(i), COUNT(i), COUNT(*) FROM t",
            r#"[[4,1,3,2,4]]"#,
        ),
        (
            "SELECT SUM(u), MIN(u), MAX(u), COUNT(u) FROM t",
            r#"[[4,1,3,2]]"#,
        ),
        (
            "SELECT MIN(s), MAX(s), COUNT(DISTINCT s) FROM t",
            r#"[["a","c",2]]"#,
        ),
        (
            "SELECT s, COUNT(*) FROM t GROUP BY s ORDER BY s",
            r#"[["a",1],["c",1],[null,2]]"#,
        ),
        (
            "SELECT k, COUNT(*) FROM t GROUP BY k ORDER BY k",
            r#"[["x",1],["yy",1],[null,2]]"#,
        ),
        (
            "SELECT s, b, d, k FROM t ORDER BY i",
            r#"[["a",0,1.5,"yy"],["c",1,2.5,"x"],[null,null,null,null],[null,null,null,null]]"#,
        ),
        (
            "SELECT s FROM t WHERE s LIKE '%g%' OR i > 50 OR i < 0",
            "[]",
        ),
        (
            "SELECT s || '!' FROM t WHERE s IS NOT NULL ORDER BY 1",
            r#"[["a!"],["c!"]]"#,
        ),
    ] {
        let run = query(Arc::clone(&t), sql).json(0, Executor::Threads(Threads::new(1)));
        let answer: Value =
            serde_json::from_str(&run.unwrap_or_else(|why| panic!("{sql}: {why}")).json).unwrap();
        assert_eq!(answer["rows"].to_string(), expected, "{sql}");
    }
}

#[test]
fn a_dictionary_may_repeat_an_entry_and_hold_null() {
    let keys = PrimitiveArray::<Int8Type>::from(vec![Some(0), Some(1), Some(2), Some(3), None]);
    let entries = Arc::new(StringArray::from(vec![
        Some("a"),
        Some("a"),
        None,
        Some("b"),
    ]));
    let t = one(vec![batch(vec![(
        "k",
        Arc::new(DictionaryArray::new(keys, entries)) as ArrayRef,
    )])]);
    let answer = rows(&t.unwrap(), "SELECT k, COUNT(*) FROM t GROUP BY k").unwrap();
    assert_eq!(answer["rows"].to_string(), r#"[["a",2],["b",1],[null,2]]"#);
}

#[test]
fn a_dictionary_may_be_of_bytes_of_one_width() {
    let wide = |values: &[Option<[u8; 3]>]| {
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.iter().copied(), 3).unwrap()
    };
    let (a, b) = (Some(*b"aaa"), Some(*b"bbb"));
    let keys = Int8Array::from(vec![Some(1), Some(0), None, Some(2), Some(1)]);
    let keyed = DictionaryArray::new(keys, Arc::new(wide(&[a, b, None])));
    let plain = wide(&[b, a, None, None, b]);
    let of = |array: ArrayRef| one(vec![batch(vec![("s", array)]).slice(1, 4)]).unwrap();
    let (keyed, plain) = (of(Arc::new(keyed)), of(Arc::new(plain)));
    for sql in [
        "SELECT s FROM t",
        "SELECT s, COUNT(*) FROM t GROUP BY s",
        "SELECT MAX(s) FROM t",
    ] {
        assert_eq!(
            rows(&keyed, sql).unwrap()["rows"],
            rows(&plain, sql).unwrap()["rows"],
            "{sql}"
        );
    }
    let some = rows(&keyed, "SELECT COUNT(s), COUNT(*) FROM t").unwrap();
    assert_eq!(some["rows"].to_string(), "[[2,4]]");
}

/// Unsigned numbers are wider in WCOL, and one it cannot hold is refused, not wrapped.
#[test]
fn unsigned_numbers_keep_their_values() {
    let t = one(vec![batch(vec![
        (
            "a",
            Arc::new(UInt32Array::from(vec![u32::MAX, 1])) as ArrayRef,
        ),
        (
            "b",
            Arc::new(UInt64Array::from(vec![1 << 63, 1])) as ArrayRef,
        ),
    ])])
    .unwrap();
    let answer = rows(&t, "SELECT MAX(a) FROM t WHERE a > 5").unwrap();
    assert_eq!(answer["rows"].to_string(), "[[4294967295]]");
    let why = rows(&t, "SELECT MAX(b) FROM t").unwrap_err();
    assert_eq!(why.class(), ErrorClass::Refused);
    assert!(
        why.as_str()
            .contains("column b: it holds a number past 64 signed bits"),
        "{why}"
    );
}

/// A table of several batches, cut into parts that several scans claim, joined to one of a file.
#[test]
fn scans_share_a_large_table_and_join_it_to_a_file() {
    let numbers = |of: std::ops::Range<i64>| {
        let texts: Vec<String> = of.clone().map(|n| "x".repeat((n % 50) as usize)).collect();
        batch(vec![
            ("n", Arc::new(Int64Array::from_iter_values(of)) as ArrayRef),
            ("s", Arc::new(StringArray::from(texts)) as ArrayRef),
        ])
    };
    let batches = vec![
        numbers(0..300_000),
        numbers(300_000..300_000),
        numbers(300_000..400_000),
    ];
    let hits = files("hits", vec![root().join(HITS)]);
    let tables = Arc::new(with(Tables::open(vec![hits]).unwrap(), "t", batches).unwrap());
    let run = |sql: &str| {
        let query = Query {
            tables: Arc::clone(&tables),
            sql: sql.into(),
            limits: Limits {
                scans: 4,
                memory: 1 << 30,
            },
        };
        let run = query.json(0, Executor::Threads(Threads::new(4))).unwrap();
        let answer: Value = serde_json::from_str(&run.json).unwrap();
        answer["rows"].to_string()
    };
    assert_eq!(run("SELECT COUNT(*) FROM t"), "[[400000]]");
    assert_eq!(
        run("SELECT SUM(n), SUM(LENGTH(s)) FROM t"),
        r#"[[79999800000,9800000]]"#
    );
    assert_eq!(
        run("SELECT n FROM t ORDER BY n DESC LIMIT 2"),
        "[[399999],[399998]]"
    );
    assert_eq!(run("SELECT COUNT(DISTINCT n) FROM t"), "[[400000]]");
    let joined = run("SELECT COUNT(*) FROM hits JOIN t ON hits.RegionID = t.n");
    assert_eq!(
        joined,
        run("SELECT COUNT(*) FROM hits WHERE RegionID >= 0 AND RegionID < 400000")
    );
}

/// Every column of `hits` at once: what its scans hold is within the memory they are given.
#[test]
fn wide_rows_are_sorted_within_their_memory() {
    let hits = Tables::open(vec![files("hits", vec![root().join(HITS)])]).unwrap();
    let read = read(&Arc::new(hits), "SELECT * FROM hits LIMIT 50000").unwrap();
    let ids = |batches: &[RecordBatch]| -> Vec<i64> {
        let ids = batches
            .iter()
            .map(|batch| batch.column_by_name("WatchID").unwrap());
        ids.flat_map(|ids| ids.as_primitive::<Int64Type>().values().to_vec())
            .collect()
    };
    let mut all = ids(&read);
    all.sort_unstable();
    let held = with(Tables::open(Vec::new()).unwrap(), "hits", read.clone()).unwrap();
    let sorted = self::read(
        &Arc::new(held),
        "SELECT * FROM hits ORDER BY WatchID LIMIT 40",
    );
    let sorted = sorted.unwrap();
    assert_eq!(sorted[0].schema(), read[0].schema());
    assert_eq!(ids(&sorted), all[..40]);
}

/// Views of one array in many buffers, one of them of short text alone, and text that a view holds
/// whole: 12 bytes are the most.
#[test]
fn views_find_their_text_in_any_buffer() {
    let mut views = StringViewBuilder::new().with_fixed_block_size(64);
    let text = |row: usize| "né".repeat(row % 23);
    for row in 0..5_000 {
        views.append_option((row % 7 != 0).then(|| text(row)));
    }
    let views = views.finish();
    assert!(views.data_buffers().len() > 1_000);
    let long = |row: &usize| !row.is_multiple_of(7) && text(*row).len() > 12;
    let long = (0..5_000).filter(long).count();
    let id: ArrayRef = Arc::new(Int64Array::from_iter_values(0..5_000));
    let all = batch(vec![("s", Arc::new(views) as ArrayRef), ("id", id)]);
    let t = one(vec![all.slice(0, 11), all.slice(11, 4_989)]).unwrap();
    let counted = "SELECT COUNT(s) FROM t WHERE LENGTH(s) > 8";
    assert_eq!(
        rows(&t, counted).unwrap()["rows"].to_string(),
        format!("[[{long}]]")
    );
    let some = rows(&t, "SELECT id, s FROM t WHERE id IN (7, 6, 13, 4990)").unwrap();
    let expected = [4990, 13, 6].map(|row| serde_json::json!([row, text(row)]));
    for row in expected {
        assert!(some["rows"].as_array().unwrap().contains(&row), "{row}");
    }
    assert!(some["rows"].to_string().contains("[7,null]"));
}

/// A value longer than a batch's usual text comes whole, and the rest in batches that hold less.
#[test]
fn long_text_is_read_whole() {
    let long = "é".repeat(3 << 20);
    let mut texts = vec!["y".repeat(100_000); 60];
    texts.insert(30, long.clone());
    let t = one(vec![batch(vec![(
        "s",
        Arc::new(StringArray::from(texts)) as ArrayRef,
    )])])
    .unwrap();
    let answer = rows(&t, "SELECT COUNT(*), MAX(LENGTH(s)), MIN(LENGTH(s)) FROM t").unwrap();
    let expected = format!("[[61,{},100000]]", long.chars().count());
    assert_eq!(answer["rows"].to_string(), expected);
    let kept = rows(&t, "SELECT COUNT(*) FROM t WHERE s LIKE 'é%é'").unwrap();
    assert_eq!(kept["rows"].to_string(), "[[1]]");
}

#[test]
fn a_column_of_a_type_wcol_lacks_is_refused_only_if_read() {
    let item = Arc::new(Field::new("item", DataType::Int32, true));
    let numbers = DataType::Dictionary(DataType::Int32.into(), DataType::Int64.into());
    for (ty, named) in [
        (DataType::List(item), "a list"),
        (DataType::Null, "Null"),
        (DataType::Date64, "Date64"),
        (DataType::Time32(TimeUnit::Second), "Time32 in seconds"),
        (DataType::Duration(TimeUnit::Millisecond), "Duration"),
        (DataType::Decimal128(38, 0), "a decimal of more than 18"),
        (DataType::Decimal256(10, 2), "a decimal of 256 bits"),
        (numbers, "dictionary of other than text"),
    ] {
        let t = one(vec![batch(vec![
            ("n", Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef),
            ("l", new_null_array(&ty, 2)),
        ])])
        .unwrap();
        let sum = rows(&t, "SELECT SUM(n), COUNT(*) FROM t").unwrap();
        assert_eq!(sum["rows"].to_string(), "[[3,2]]");
        for sql in [
            "SELECT l FROM t",
            "SELECT SUM(l) FROM t",
            "SELECT COUNT(*) FROM t WHERE l IS NULL",
        ] {
            let why = rows(&t, sql).unwrap_err();
            assert_eq!(why.class(), ErrorClass::Refused);
            assert!(why.as_str().contains("column l is "), "{why}");
            assert!(why.as_str().contains(named), "{why}");
        }
    }
}

#[test]
fn a_decimal_of_128_bits_keeps_its_values() {
    let units = PrimitiveArray::<Decimal128Type>::from(vec![150, 250, 350, 450]);
    let units = units.with_precision_and_scale(10, 2).unwrap();
    let t = one(vec![batch(vec![("d", Arc::new(units) as ArrayRef)])]).unwrap();
    let sum = rows(&t, "SELECT SUM(d), MIN(d), MAX(d) FROM t").unwrap();
    assert_eq!(sum["rows"].to_string(), "[[12.0,1.5,4.5]]");
}

/// A stream that fails says why, and a table of no rows, or of a name taken, is no surprise.
#[test]
fn a_table_that_cannot_be_read_says_why() {
    let first = batch(vec![("n", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]);
    let failing = vec![
        Ok(first.clone()),
        Err(arrow_schema::ArrowError::ComputeError("it broke".into())),
    ];
    let failing = RecordBatchIterator::new(failing, first.schema());
    let why = wcol_arrow::table(failing).err().unwrap();
    assert!(why.as_str().contains("it broke"), "{why}");

    let none = one(vec![RecordBatch::new_empty(first.schema())]).unwrap();
    assert_eq!(
        rows(&none, "SELECT COUNT(*), SUM(n) FROM t").unwrap()["rows"].to_string(),
        "[[0,null]]"
    );
    assert_eq!(
        rows(&none, "SELECT n FROM t").unwrap()["rows"].to_string(),
        "[]"
    );

    let twice = with(
        with(Tables::open(Vec::new()).unwrap(), "t", vec![first.clone()]).unwrap(),
        "T",
        vec![first],
    );
    assert_eq!(twice.err().unwrap().class(), ErrorClass::BadInput);
}

/// Offsets below 0 are refused, those that rise to the last of them too.
#[test]
fn offsets_below_zero_are_refused() {
    /// `texts`, but where `offsets` says.
    fn moved(texts: &dyn Array, offsets: &dyn Array) -> ArrayRef {
        let (texts, offsets) = (texts.to_data(), offsets.to_data());
        let buffers = vec![offsets.buffers()[0].clone(), texts.buffers()[1].clone()];
        let moved = texts.into_builder().buffers(buffers);
        // SAFETY: of a maker at fault, as this tests: nothing but WCOL's checks reads it.
        make_array(unsafe { moved.build_unchecked() })
    }
    let texts = StringArray::from(vec!["0123", "456", "789"]);
    let long = cast(&texts, &DataType::LargeUtf8).unwrap();
    for offsets in [[-20, -15, -10, -5], [0, 5, 7, -1], [-5, 0, 5, 7]] {
        let short = Int32Array::from(offsets.to_vec());
        let wide = Int64Array::from(offsets.map(i64::from).to_vec());
        for array in [moved(&texts, &short), moved(&long, &wide)] {
            let why = one(vec![batch(vec![("a", array)])]).err().expect("refused");
            assert_eq!(why.class(), ErrorClass::BadInput);
            let said = "column a: an Arrow table with offsets out of order";
            assert!(why.as_str().contains(said), "{offsets:?}: {why}");
        }
    }
}

/// Its arrays are let go once nothing reads the table, and not before.
#[test]
fn a_table_holds_its_arrays_until_it_is_dropped() {
    let array = Arc::new(Int64Array::from((0..1000).collect::<Vec<i64>>()));
    let buffer = array.values().inner().clone();
    let held = || buffer.strong_count();
    let t = one(vec![batch(vec![("n", array as ArrayRef)])]).unwrap();
    let before = held();
    assert!(before > 1);
    let query = query(t, "SELECT n FROM t");
    let mut answer = wcol_arrow::record_batches(query, Threads::new(1), Arc::default()).unwrap();
    assert_eq!(answer.next().unwrap().unwrap().num_rows(), 1000);
    drop(answer);
    assert_eq!(held(), 1);
}

/// A reader of `schema` that gives `batches`, whatever they hold.
fn reader(
    schema: Schema,
    batches: Vec<Result<RecordBatch, ArrowError>>,
) -> impl RecordBatchReader + Send {
    RecordBatchIterator::new(batches, Arc::new(schema))
}

/// Nothing holds a reader to the schema it says it has.
#[test]
fn batches_of_another_schema_are_refused() {
    let says = |ty| Schema::new(vec![Field::new("a", ty, true)]);
    let narrow = Int8Array::from(vec![1; 1000]);
    let batches = || vec![Ok(batch(vec![("a", Arc::new(narrow.clone()) as ArrayRef)]))];
    for schema in [says(DataType::Int64), says(DataType::Utf8), Schema::empty()] {
        let why = wcol_arrow::table(reader(schema, batches())).err().unwrap();
        assert!(why.to_string().contains("other columns"), "{why}");
        assert_eq!(why.class(), ErrorClass::BadInput);
    }
    let table = wcol_arrow::table(reader(says(DataType::Int8), batches())).unwrap();
    assert_eq!(table.rows(), 1000);
}

/// Nor to its columns that are never NULL, whose NULL may be a dictionary's.
#[test]
fn nulls_in_a_column_said_to_have_none_are_refused() {
    let keys = Int32Array::from(vec![0, 1]);
    let entries: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None]));
    let keyed = DictionaryArray::new(keys, entries);
    let plain = Int32Array::from(vec![Some(1), None]);
    for array in [Arc::new(plain) as ArrayRef, Arc::new(keyed)] {
        let says =
            |nullable| Schema::new(vec![Field::new("a", array.data_type().clone(), nullable)]);
        let read = |nullable, rows| {
            let batch = batch(vec![("a", array.slice(0, rows))]);
            wcol_arrow::table(reader(says(nullable), vec![Ok(batch)]))
        };
        let why = read(false, 2).err().unwrap();
        assert!(why.to_string().contains("column a: "), "{why}");
        assert_eq!(why.class(), ErrorClass::BadInput);
        assert_eq!(read(true, 2).unwrap().rows(), 2);
    }
    let none = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
    let one = batch(vec![("a", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]);
    assert!(wcol_arrow::table(reader(none, vec![Ok(one)])).is_ok());
}

#[test]
fn a_reader_that_fails_says_why_whatever_it_says() {
    let failing = |why| {
        wcol_arrow::table(reader(Schema::empty(), vec![Err(why)]))
            .err()
            .unwrap()
    };
    let why = failing(ArrowError::ComputeError("bad value \0".into()));
    assert!(why.to_string().contains("bad value"), "{why}");
    assert_eq!(why.class(), ErrorClass::BadInput);
    for class in [
        ErrorClass::BadInput,
        ErrorClass::Refused,
        ErrorClass::Retryable,
        ErrorClass::Bug,
    ] {
        let why = failing(ArrowError::ExternalError(Box::new(WcolError::new(
            class, "no",
        ))));
        assert_eq!(why.class(), class);
    }
}

#[test]
fn a_reader_that_panics_unwinds() {
    let panics = std::iter::from_fn(|| -> Option<Result<RecordBatch, ArrowError>> { panic!("no") });
    let batches = RecordBatchIterator::new(panics, Arc::new(Schema::empty()));
    let table = std::panic::catch_unwind(AssertUnwindSafe(|| wcol_arrow::table(batches).is_ok()));
    assert!(table.is_err());
}
