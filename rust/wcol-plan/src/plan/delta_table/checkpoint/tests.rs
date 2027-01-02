use super::*;
use compact_parquet_thrift::{SliceSink, WireType, Writer};
use wcol_data::error::ErrorClass;

/// Whether a part of a schema is always there, may be NULL, or is there any number of times.
#[derive(Clone, Copy, PartialEq)]
enum Times {
    One,
    Maybe,
    Many,
}
use Times::{Many, Maybe, One};

struct Node {
    name: &'static str,
    times: Times,
    of: Of,
}

enum Of {
    Text,
    Int,
    Group(Vec<Node>),
}

fn text(name: &'static str, times: Times) -> Node {
    let of = Of::Text;
    Node { name, times, of }
}

fn int(name: &'static str) -> Node {
    Node {
        of: Of::Int,
        ..text(name, Maybe)
    }
}

fn group(name: &'static str, times: Times, nodes: Vec<Node>) -> Node {
    let of = Of::Group(nodes);
    Node { name, times, of }
}

fn list(name: &'static str, times: Times, element: Times) -> Node {
    let list = group("list", Many, vec![text("element", element)]);
    group(name, times, vec![list])
}

fn map(name: &'static str, times: Times) -> Node {
    let entry = vec![text("key", One), text("value", Maybe)];
    group(name, times, vec![group("key_value", Many, entry)])
}

/// The columns of a checkpoint as Spark writes them, but for those that WCOL has no use for.
fn schema() -> Vec<Node> {
    let vector = vec![
        text("storageType", Maybe),
        text("pathOrInlineDv", Maybe),
        int("offset"),
        int("sizeInBytes"),
        int("cardinality"),
    ];
    let add = vec![
        text("path", Maybe),
        map("partitionValues", Maybe),
        group("deletionVector", Maybe, vector),
        text("stats", Maybe),
    ];
    let metadata = vec![
        group("format", Maybe, vec![text("provider", Maybe)]),
        text("schemaString", Maybe),
        list("partitionColumns", Maybe, Maybe),
        map("configuration", Maybe),
    ];
    vec![
        group("txn", Maybe, vec![text("appId", Maybe), int("version")]),
        group("add", Maybe, add),
        group("remove", Maybe, vec![text("path", Maybe)]),
        group("metaData", Maybe, metadata),
        protocol(Maybe, Maybe),
    ]
}

fn protocol(features: Times, feature: Times) -> Node {
    let features = list("readerFeatures", features, feature);
    group("protocol", Maybe, vec![int("minReaderVersion"), features])
}

/// A leaf's greatest levels, its path and its pages' levels and PLAIN values.
struct Leaf {
    path: Vec<&'static str>,
    is_text: bool,
    max: (u8, u8),
    levels: Vec<(u8, u8)>,
    values: Vec<u8>,
}

fn leaves(nodes: &[Node], above: &[&'static str], (rep, def): (u8, u8)) -> Vec<Leaf> {
    let of_node = |node: &Node| {
        let path = [above, &[node.name]].concat();
        let max = match node.times {
            One => (rep, def),
            Maybe => (rep, def + 1),
            Many => (rep + 1, def + 1),
        };
        match &node.of {
            Of::Group(nodes) => leaves(nodes, &path, max),
            of => vec![Leaf {
                path,
                is_text: matches!(of, Of::Text),
                max,
                levels: Vec::new(),
                values: Vec::new(),
            }],
        }
    };
    nodes.iter().flat_map(of_node).collect()
}

/// How many leaves `node` has.
fn width(node: &Node) -> usize {
    match &node.of {
        Of::Group(nodes) => nodes.iter().map(width).sum(),
        _ => 1,
    }
}

/// Put `value`, of `node`, in its `leaves`, at the levels `at`, `repeated` groups being above it.
fn shred(node: &Node, value: &Json, leaves: &mut [Leaf], at: (u8, u8), repeated: u8) {
    let (rep, def) = at;
    let missing = |leaves: &mut [Leaf]| leaves.iter_mut().for_each(|leaf| leaf.levels.push(at));
    match node.times {
        One => within(node, value, leaves, at, repeated),
        Maybe if value.is_null() => missing(leaves),
        Maybe => within(node, value, leaves, (rep, def + 1), repeated),
        Many => match value.as_array().map(Vec::as_slice) {
            None | Some([]) => missing(leaves),
            Some(entries) => {
                for (place, entry) in entries.iter().enumerate() {
                    let rep = if place == 0 { rep } else { repeated + 1 };
                    within(node, entry, leaves, (rep, def + 1), repeated + 1);
                }
            }
        },
    }
}

fn within(node: &Node, value: &Json, mut leaves: &mut [Leaf], at: (u8, u8), repeated: u8) {
    let Of::Group(nodes) = &node.of else {
        leaves[0].levels.push(at);
        let plain = match value.as_str() {
            Some(text) => [&(text.len() as u32).to_le_bytes(), text.as_bytes()].concat(),
            None => value.as_i64().unwrap().to_le_bytes().to_vec(),
        };
        leaves[0].values.extend(plain);
        return;
    };
    for node in nodes {
        let (of_node, rest) = leaves.split_at_mut(width(node));
        shred(node, &value[node.name], of_node, at, repeated);
        leaves = rest;
    }
}

type Thrift<'a> = Writer<SliceSink<'a>>;

fn write_schema(w: &mut Thrift<'_>, nodes: &[Node]) -> compact_parquet_thrift::Result<()> {
    nodes.iter().try_for_each(|node| {
        w.structure(|w| {
            if !matches!(node.of, Of::Group(_)) {
                w.field_i32(1, if matches!(node.of, Of::Int) { 2 } else { 6 })?;
            }
            w.field_i32(3, node.times as i32)?;
            w.field_binary(4, node.name.as_bytes())?;
            match &node.of {
                Of::Group(nodes) => w.field_i32(5, nodes.len() as i32),
                _ => Ok(()),
            }
        })?;
        match &node.of {
            Of::Group(nodes) => write_schema(w, nodes),
            _ => Ok(()),
        }
    })
}

fn elements(nodes: &[Node]) -> u32 {
    let below = |node: &Node| match &node.of {
        Of::Group(nodes) => elements(nodes),
        _ => 0,
    };
    nodes.iter().map(|node| 1 + below(node)).sum()
}

/// A V1 page of a leaf, its levels a run each.
fn page(leaf: &Leaf) -> Vec<u8> {
    let run = |level: u8| [2, level];
    let levels = |max: u8, levels: Vec<u8>| match max {
        0 => Vec::new(),
        _ => [&(levels.len() as u32).to_le_bytes(), &levels[..]].concat(),
    };
    let repetition = leaf.levels.iter().flat_map(|level| run(level.0)).collect();
    let definition = leaf.levels.iter().flat_map(|level| run(level.1)).collect();
    let body = [
        levels(leaf.max.0, repetition),
        levels(leaf.max.1, definition),
        leaf.values.clone(),
    ]
    .concat();
    let mut buffer = [0; 64];
    let mut w = Writer::new(SliceSink::new(&mut buffer));
    w.structure(|w| {
        w.field_i32(1, 0)?;
        w.field_i32(2, body.len() as i32)?;
        w.field_i32(3, body.len() as i32)?;
        w.field_struct(5, |w| {
            w.field_i32(1, leaf.levels.len() as i32)?;
            w.field_i32(2, 0)?;
            w.field_i32(3, 3)?;
            w.field_i32(4, 3)
        })
    })
    .unwrap();
    [w.into_inner().as_written(), &body].concat()
}

/// A Parquet file of `schema` whose row groups are `groups`, each of these rows.
fn parquet(schema: Vec<Node>, groups: &[&[Json]]) -> Vec<u8> {
    let mut file = b"PAR1".to_vec();
    let rows = group("rows", One, schema);
    let Of::Group(columns) = &rows.of else {
        unreachable!("a group");
    };
    let mut chunks = Vec::new();
    for group in groups {
        let mut leaves = leaves(columns, &[], (0, 0));
        for row in *group {
            within(&rows, row, &mut leaves, (0, 0), 0);
        }
        for leaf in leaves {
            let page = page(&leaf);
            chunks.push((file.len(), page.len(), leaf));
            file.extend(page);
        }
    }
    let mut buffer = vec![0; 1 << 16];
    let mut w = Writer::new(SliceSink::new(&mut buffer));
    w.structure(|w| {
        w.field_header(2, WireType::List)?;
        w.list_header(WireType::Struct, 1 + elements(columns))?;
        w.structure(|w| {
            w.field_binary(4, b"rows")?;
            w.field_i32(5, columns.len() as i32)
        })?;
        write_schema(w, columns)?;
        w.field_i64(3, groups.iter().map(|group| group.len() as i64).sum())?;
        w.field_header(4, WireType::List)?;
        w.list_header(WireType::Struct, groups.len() as u32)?;
        let of_group = width(&rows);
        for (group, chunks) in groups.iter().zip(chunks.chunks(of_group)) {
            w.structure(|w| {
                w.field_header(1, WireType::List)?;
                w.list_header(WireType::Struct, chunks.len() as u32)?;
                for (start, len, leaf) in chunks {
                    w.structure(|w| {
                        w.field_struct(3, |w| {
                            w.field_i32(1, if leaf.is_text { 6 } else { 2 })?;
                            w.field_header(3, WireType::List)?;
                            w.list_header(WireType::Binary, leaf.path.len() as u32)?;
                            let mut names = leaf.path.iter();
                            names.try_for_each(|name| w.binary(name.as_bytes()))?;
                            w.field_i32(4, 0)?;
                            w.field_i64(5, leaf.levels.len() as i64)?;
                            w.field_i64(6, *len as i64)?;
                            w.field_i64(7, *len as i64)?;
                            w.field_i64(9, *start as i64)
                        })
                    })?;
                }
                w.field_i64(3, group.len() as i64)
            })?;
        }
        Ok(())
    })
    .unwrap();
    let metadata = w.into_inner().as_written().to_vec();
    let len = (metadata.len() as u32).to_le_bytes();
    [&file, &metadata, &len[..], b"PAR1"].concat()
}

/// The actions of a checkpoint of these files.
fn read(files: &[&[u8]]) -> WcolResult<Vec<Json>> {
    let files = files.iter().map(|&bytes| ("checkpoint", bytes));
    let text = actions(files, &mut { Room::WHOLE })?;
    Ok(text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect())
}

fn entries(entries: &[(&str, Option<&str>)]) -> Json {
    let entries = entries.iter();
    let entries = entries.map(|(key, value)| json!({"key": key, "value": value}));
    json!({"key_value": entries.collect::<Vec<_>>()})
}

fn elements_of(texts: &[&str]) -> Json {
    let texts = texts.iter().map(|text| json!({"element": text}));
    json!({"list": texts.collect::<Vec<_>>()})
}

#[test]
fn a_row_is_the_action_that_a_commit_would_have() {
    let metadata = |partitions: Json, configuration: Json| {
        json!({"metaData": {
            "format": {"provider": "parquet"}, "schemaString": "{}",
            "partitionColumns": partitions, "configuration": configuration,
        }})
    };
    let vector = json!({
        "storageType": "u", "pathOrInlineDv": "ab", "offset": 1, "sizeInBytes": 34,
        "cardinality": 3,
    });
    let add = |path: &str, partition: Json| json!({"path": path, "partitionValues": partition});
    let mut deleted = add("b", entries(&[]));
    deleted["deletionVector"] = vector.clone();
    deleted["stats"] = json!("{\"numRecords\":3}");
    let first = [
        json!({"protocol": {"minReaderVersion": 3, "readerFeatures": elements_of(&["x", "y"])}}),
        json!({"txn": {"appId": "a", "version": 2}}),
        metadata(
            elements_of(&["p", "q"]),
            entries(&[("k", Some("v")), ("l", None)]),
        ),
        json!({"remove": {"path": "gone"}}),
        json!({"add": add("a", entries(&[("p", Some("1")), ("q", None)]))}),
    ];
    let second = [
        json!({"add": deleted}),
        json!({"add": add("c é", Json::Null)}),
    ];
    let file = parquet(schema(), &[&first, &[], &second]);
    let expected = [
        json!({"protocol": {"minReaderVersion": 3, "readerFeatures": ["x", "y"]}}),
        json!({"txn": {}}),
        metadata(json!(["p", "q"]), json!({"k": "v", "l": null})),
        json!({"add": {"path": "a", "partitionValues": {"p": "1", "q": null}}}),
        json!({"add": {"path": "b", "partitionValues": {}, "deletionVector": vector}}),
        json!({"add": {"path": "c é"}}),
    ];
    assert_eq!(read(&[&file]).unwrap(), expected);
    assert_eq!(read(&[&file, &file]).unwrap().len(), 12);
}

/// A query of it reads no data file, and is given one of the log's in place of one.
#[test]
fn a_table_without_files_is_read_from_a_checkpoint_alone() {
    let fields = json!([{"name": "id", "type": "long", "nullable": true}]);
    let schema_string = json!({"type": "struct", "fields": fields}).to_string();
    let rows = [
        json!({"protocol": {"minReaderVersion": 1}}),
        json!({"metaData": {
            "format": {"provider": "parquet"}, "schemaString": schema_string,
            "partitionColumns": elements_of(&[]), "configuration": entries(&[]),
        }}),
    ];
    let name = "00000000000000000007.checkpoint.parquet".to_string();
    let file = parquet(schema(), &[&rows]);
    let read = super::super::read_table(std::slice::from_ref(&name), &[&file]).unwrap();
    let super::super::DeltaRead::Whole(table) = read else {
        panic!("the checkpoint is all there is");
    };
    assert_eq!(table.files().count(), 0);
    assert_eq!(table.log_file(), format!("_delta_log/{name}"));
    assert!(table.next_commit().ends_with("00000000000000000008.json"));
}

/// Taken for an empty list, one that is missing would say a table has no partitions.
#[test]
fn a_list_that_is_null_is_not_an_empty_one_however_a_schema_has_them() {
    for (times, element) in [(Maybe, Maybe), (Maybe, One), (One, Maybe), (One, One)] {
        let row = |features: Json| json!({"protocol": {"minReaderVersion": 1, "readerFeatures": features}});
        let rows = [
            row(json!({"list": []})),
            row(elements_of(&["a"])),
            row(Json::Null),
        ];
        let rows = &rows[..if times == One { 2 } else { 3 }];
        let read = read(&[&parquet(vec![protocol(times, element)], &[rows])]).unwrap();
        let of: Vec<_> = (read.iter())
            .map(|action| action["protocol"].get("readerFeatures").cloned())
            .collect();
        let all = [Some(json!([])), Some(json!(["a"])), None];
        assert_eq!(of, all[..rows.len()]);
    }
}

/// Each is given on, for the replay to refuse, as no file is to be passed over.
#[test]
fn an_action_that_is_not_understood_is_not_passed_over() {
    let of = |columns: Vec<Node>, row: Json| read(&[&parquet(columns, &[&[row]])]).unwrap();
    let sidecar = || group("sidecar", Maybe, vec![text("path", Maybe)]);
    let some = of(vec![sidecar()], json!({"sidecar": {"path": "a"}}));
    assert_eq!(some, [json!({"sidecar": {}})]);
    // Some writers give a column for each kind there is.
    assert!(of(vec![sidecar()], json!({})).is_empty());
    let named_otherwise = vec![group("add", Maybe, vec![text("Path", Maybe)])];
    let read = of(named_otherwise, json!({"add": {"Path": "a"}}));
    assert_eq!(read, [json!({"add": {}})]);
    let only_vector = group("deletionVector", Maybe, vec![text("storageType", Maybe)]);
    let read = of(
        vec![group("add", Maybe, vec![only_vector])],
        json!({"add": {}}),
    );
    assert_eq!(read, [json!({"add": null})]);
    let flat = of(vec![text("add", Maybe)], json!({"add": "a"}));
    assert_eq!(flat, [json!({"add": {}})]);
}

/// The only leaf read of such an action has as many entries in a row as its list or map does.
#[test]
fn an_action_that_is_not_understood_is_seen_in_its_own_row_whatever_it_holds() {
    let add = || group("add", Maybe, vec![text("path", Maybe)]);
    let (some, one) = (["a", "b", "c"], ["a"]);
    let map_of = |keys: &[&str]| {
        let keys: Vec<_> = keys.iter().map(|&key| (key, Some("v"))).collect();
        entries(&keys)
    };
    for (tags, some, one) in [
        (
            list("tags", Maybe, Maybe),
            elements_of(&some),
            elements_of(&one),
        ),
        (map("tags", Maybe), map_of(&some), map_of(&one)),
    ] {
        let rows = [
            json!({"new": {"tags": some}}),
            json!({"add": {"path": "a"}}),
            json!({"new": {"tags": one}}),
            json!({"add": {"path": "b"}}),
            json!({}),
            json!({"new": {"tags": null}}),
        ];
        let columns = vec![group("new", Maybe, vec![tags]), add()];
        // A list that is not there is NULL, and the action that lacks it is there.
        let expected = [
            json!({"new": {}}),
            json!({"add": {"path": "a"}}),
            json!({"new": {}}),
            json!({"add": {"path": "b"}}),
            json!({"new": {}}),
        ];
        assert_eq!(read(&[&parquet(columns, &[&rows])]).unwrap(), expected);
    }
}

#[test]
fn a_column_of_another_type_is_refused() {
    let in_add = |node: Node| vec![group("add", Maybe, vec![node])];
    let in_metadata = |node: Node| vec![group("metaData", Maybe, vec![node])];
    for columns in [
        in_add(group("path", Maybe, vec![text("a", Maybe)])),
        in_add(text("path", Many)),
        in_add(list("partitionValues", Maybe, Maybe)),
        in_metadata(map("partitionColumns", Maybe)),
        // As the oldest writers have a list, without a group for its entries.
        in_metadata(group("partitionColumns", Maybe, vec![text("array", Many)])),
        in_metadata(text("partitionColumns", Many)),
        in_metadata(text("configuration", Maybe)),
    ] {
        let why = read(&[&parquet(columns, &[])]).unwrap_err();
        assert_eq!(why.class(), ErrorClass::Refused, "{why}");
        assert!(why.to_string().contains("of another type"), "{why}");
    }
}

#[test]
fn a_map_with_a_key_twice_is_bad_input() {
    let twice = entries(&[("p", Some("1")), ("p", Some("2"))]);
    let row = json!({"add": {"path": "a", "partitionValues": twice}});
    let why = read(&[&parquet(schema(), &[&[row]])]).unwrap_err();
    assert_eq!(why.class(), ErrorClass::BadInput);
}

const WRITTEN: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/delta/dv-with-columnmapping/delta/_delta_log/",
    "00000000000000000010.checkpoint.parquet"
));

/// One that Spark wrote, cut short or with a byte of it changed, is an error or other actions.
#[test]
fn a_damaged_checkpoint_is_never_a_panic() {
    assert_eq!(read(&[WRITTEN]).unwrap().len(), 20);
    for len in (0..WRITTEN.len()).step_by(97) {
        let why = read(&[&WRITTEN[..len]]).unwrap_err();
        assert_eq!(why.class(), ErrorClass::BadInput);
        assert!(why.to_string().starts_with("checkpoint: "), "{why}");
    }
    for at in (0..WRITTEN.len()).step_by(13) {
        let mut damaged = WRITTEN.to_vec();
        damaged[at] ^= 1 << (at % 8);
        let _ = read(&[&damaged]);
    }
}
