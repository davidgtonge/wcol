//! An append to an Iceberg table: what its data files must hold ([`AppendTarget::write_as`]),
//! and, once they are written, their manifest and the commit that adds it
//! (`wcol_iceberg::append`). The host does the I/O, a step at a time ([`append_wire`]).

use crate::plan::refusal::{bad_input, refused};
use std::collections::HashSet;

use serde_json::{json, Value};
use wcol_data::catalog::PhysicalType;
use wcol_data::catalog::{Logical, TimeUnit};
use wcol_data::error::WcolResult;
use wcol_exec::tasks::finalise::coordinator::ExportColumn;
use wcol_iceberg::append::{
    commit_request, manifest, manifest_list, Added, FileColumn, Loaded, NewFile, Snapshot, Target,
};
use wcol_iceberg::{Column, ColumnType, Room};
use wcol_parquet::footer_plan::{plan_footer, Plan};

use crate::plan::execution_graph::ExecutionPlan;
use crate::plan::iceberg_table::classed;
use crate::plan::job_plan::take_byte_list;
use crate::plan::union_table::written_columns;

/// The table a job appends to, as its planner found it ([`append_wire`]'s `target`).
pub struct AppendTarget(Target);

impl AppendTarget {
    pub fn parse(text: &[u8]) -> WcolResult<Self> {
        let json: Value =
            serde_json::from_slice(text).map_err(|err| format!("a table is not JSON: {err}"))?;
        Ok(Self(Target::parse(&json).map_err(classed)?))
    }

    /// Make the files `exec`'s tasks write the table's: each column under its field id, and
    /// required where the table requires it, so that a NULL there fails the write. Refused if
    /// they are not columns the table can take: nothing is converted.
    pub(crate) fn write_as(&self, exec: &mut ExecutionPlan) -> WcolResult<()> {
        let columns = self.0.columns().map_err(classed)?;
        let written = written_columns(exec);
        if written.is_empty() {
            return Err(refused("this query's result cannot be appended"));
        }
        for file in written {
            self.check(&columns, file)?;
        }
        Ok(())
    }

    fn check(&self, columns: &[Column], file: &mut [ExportColumn]) -> WcolResult<()> {
        let mut named = HashSet::new();
        for written in file.iter_mut() {
            let name = &written.name;
            let column = columns.iter().find(|column| column.name == *name);
            let column = column.ok_or_else(|| {
                refused(format!(
                    "the table has no column {name}, which the result has"
                ))
            })?;
            if !named.insert(column.id) {
                return Err(refused(format!("the result has two columns called {name}")));
            }
            check_type(column, written)?;
            written.field_id = Some(column.id);
            written.optional = !column.required;
        }
        for column in columns.iter().filter(|column| !named.contains(&column.id)) {
            let name = &column.name;
            if column.required {
                return Err(refused(format!(
                    "the table requires column {name}, which the result lacks"
                )));
            }
            if self.has_default(column.id) {
                return Err(refused(format!(
                    "column {name} has a default, which WCOL does not write: select it"
                )));
            }
        }
        Ok(())
    }

    /// Whether column `id` is not NULL in a file without it: writers must give a write default,
    /// and readers take the initial default.
    fn has_default(&self, id: i32) -> bool {
        let fields = self.0.schema["fields"].as_array().into_iter().flatten();
        fields
            .into_iter()
            .filter(|field| field["id"] == id)
            .any(|field| !field["write-default"].is_null() || !field["initial-default"].is_null())
    }
}

/// Refuse `written` unless its values are `column`'s type's, stored as Iceberg stores them.
fn check_type(column: &Column, written: &ExportColumn) -> WcolResult<()> {
    use ColumnType as T;
    let (physical, logical) = (written.physical, written.logical);
    let plain = logical == Logical::None;
    let signed = matches!(
        logical,
        Logical::None | Logical::Integer { signed: true, .. }
    );
    let timestamp = |of: TimeUnit, zoned: bool| {
        physical == PhysicalType::Int64
            && logical
                == Logical::Timestamp {
                    unit: of,
                    utc: zoned,
                }
    };
    let (name, expected) = (&column.name, type_name(column.column_type));
    let fits = match column.column_type {
        T::Boolean => physical == PhysicalType::Boolean && plain,
        T::Int => physical == PhysicalType::Int32 && signed,
        T::Long => physical == PhysicalType::Int64 && signed,
        T::Float => physical == PhysicalType::Float && plain,
        T::Double => physical == PhysicalType::Double && plain,
        T::Date => physical == PhysicalType::Int32 && logical == Logical::Date,
        T::Timestamp => timestamp(TimeUnit::Micros, false),
        T::Timestamptz => timestamp(TimeUnit::Micros, true),
        T::TimestampNs => timestamp(TimeUnit::Nanos, false),
        T::TimestamptzNs => timestamp(TimeUnit::Nanos, true),
        T::String => {
            physical == PhysicalType::ByteArray
                && matches!(
                    logical,
                    Logical::None | Logical::String | Logical::Enum | Logical::Json
                )
        }
        T::Time | T::Decimal { .. } | T::Uuid | T::Fixed(_) | T::Binary | T::Other => {
            return Err(refused(format!(
                "column {name} is {expected}, which WCOL cannot write"
            )))
        }
    };
    if fits {
        return Ok(());
    }
    let physical = match physical {
        PhysicalType::Boolean => "BOOLEAN",
        PhysicalType::Int32 => "INT32",
        PhysicalType::Int64 => "INT64",
        PhysicalType::Float => "FLOAT",
        PhysicalType::Double => "DOUBLE",
        PhysicalType::ByteArray => "BYTE_ARRAY",
        _ => "FIXED_LEN_BYTE_ARRAY",
    };
    let logical = match plain {
        true => String::new(),
        false => format!(" {logical}"),
    };
    Err(refused(format!(
        "column {name} is {expected} in the table, and the result's is {physical}{logical}: \
         WCOL converts nothing"
    )))
}

fn type_name(column_type: ColumnType) -> String {
    use ColumnType as T;
    match column_type {
        T::Boolean => "boolean",
        T::Int => "int",
        T::Long => "long",
        T::Float => "float",
        T::Double => "double",
        T::Date => "date",
        T::Time => "time",
        T::Timestamp => "timestamp",
        T::Timestamptz => "timestamptz",
        T::TimestampNs => "timestamp_ns",
        T::TimestamptzNs => "timestamptz_ns",
        T::String => "string",
        T::Uuid => "uuid",
        T::Binary => "binary",
        T::Fixed(length) => return format!("fixed[{length}]"),
        T::Decimal { precision, scale } => return format!("decimal({precision},{scale})"),
        T::Other => "nested or of a type WCOL does not know",
    }
    .to_owned()
}

/// The data file of `length` bytes at `path`, as its footer describes it.
fn new_file(path: String, length: u64, footer: &[u8], columns: &[Column]) -> WcolResult<NewFile> {
    let plan = plan_footer(footer, length).map_err(|err| err.to_string())?;
    let leaves = plan.leaves.iter().zip(&plan.field_ids).enumerate();
    let columns = leaves
        .map(|(leaf, (described, id))| {
            let column = columns
                .iter()
                .find(|column| Some(column.id) == *id && column.name == described.name)
                .ok_or("a data file's column is not the table's")?;
            Ok(file_column(&plan, leaf as u32, column))
        })
        .collect::<WcolResult<_>>()?;
    let split_offsets = (0..plan.row_groups.len() as u32)
        .filter_map(|group| {
            let chunks = plan.chunks.iter().filter(|chunk| chunk.row_group == group);
            chunks.map(|chunk| chunk.pages.start).min()
        })
        .collect();
    Ok(NewFile {
        path,
        length,
        records: plan.rows,
        columns,
        split_offsets,
    })
}

/// What the footer says of leaf `leaf`, `column`'s: bounds only where every chunk with a value
/// has them, as the writer's footers do of booleans and integers.
fn file_column(plan: &Plan, leaf: u32, column: &Column) -> FileColumn {
    let chunks = || plan.chunks.iter().filter(move |chunk| chunk.leaf == leaf);
    let nulls: Option<u64> = chunks().map(|chunk| chunk.null_count).sum();
    let mut range: Option<(i64, i64)> = None;
    let mut known = true;
    for chunk in chunks() {
        match (chunk.min_i64, chunk.max_i64) {
            (Some(least), Some(most)) => {
                let (low, high) = range.unwrap_or((least, most));
                range = Some((low.min(least), high.max(most)));
            }
            _ => known &= chunk.null_count == Some(plan.row_groups[chunk.row_group as usize]),
        }
    }
    use ColumnType as T;
    let serialized = |value: i64| match column.column_type {
        T::Boolean => Some(vec![u8::from(value != 0)]),
        T::Int | T::Date => Some((value as i32).to_le_bytes().to_vec()),
        T::Long | T::Timestamp | T::Timestamptz | T::TimestampNs | T::TimestamptzNs => {
            Some(value.to_le_bytes().to_vec())
        }
        _ => None,
    };
    let bounds = range
        .filter(|_| known)
        .and_then(|(least, most)| Some((serialized(least)?, serialized(most)?)));
    FileColumn {
        field_id: column.id,
        size: chunks().map(|chunk| chunk.pages.len).sum(),
        nulls,
        bounds,
    }
}

/// One step of an append, from host input: a `u32` count of byte strings, each a `u32` length
/// then its bytes. The first is JSON naming the step in `op`:
///
/// - `target`, with a catalog's load-table answer: `{"target": text}`, the table the job appends
///   to, or why it cannot. The later steps take that text as it is.
/// - `manifest`, `{target, snapshotId, files: [{path, length}]}` with each file's footer:
///   `{"added": {..} | null, "empty": [..]}` and the manifest of those with rows. `empty` are
///   the places of those without, which the table is not given; `added` is null if all are.
/// - `head`, `{target, snapshotId}` with a load-table answer: `{"committed": true}` if the table
///   has the snapshot, else `{"committed": false, "manifestList": path | null, "state": text}` of
///   the snapshot a commit would build on. `state` differs once any branch has a new commit. A table no longer the target is an error.
/// - `commit`, `{target, snapshotId, added, manifestList, nowMs, jobId}` with the load-table
///   answer and that manifest list (empty if none): `{"request": text}`, the update-table
///   request's body, and the new manifest list to write at `manifestList` first.
///
/// Output: a `u32` length, that much JSON, then the file made, if any. Snapshot ids are decimal
/// strings, which a JSON number of the host's would round.
pub fn append_wire(input: &[u8]) -> WcolResult<Vec<u8>> {
    let mut cur = input;
    let parts = take_byte_list(&mut cur)?;
    let (step, rest) = parts.split_first().ok_or("no append step")?;
    let step: Value =
        serde_json::from_slice(step).map_err(|err| format!("an append step is not JSON: {err}"))?;
    let (answer, file) = match step["op"].as_str() {
        Some("target") => {
            let loaded = loaded(rest.first(), &mut Room::WHOLE.clone())?;
            let target = loaded.target().map_err(classed)?;
            (
                json!({ "target": target.to_json().to_string() }),
                Vec::new(),
            )
        }
        Some("manifest") => manifest_step(&step, rest)?,
        Some("head") => {
            let loaded = loaded(rest.first(), &mut Room::WHOLE.clone())?;
            (head_step(&step, &loaded)?, Vec::new())
        }
        Some("commit") => commit_step(&step, rest)?,
        _ => return Err("an unknown append step".into()),
    };
    let answer = answer.to_string();
    let length = u32::try_from(answer.len()).map_err(|_| "an append's answer is too large")?;
    Ok([&length.to_le_bytes()[..], answer.as_bytes(), &file].concat())
}

fn loaded(response: Option<&&[u8]>, room: &mut Room) -> WcolResult<Loaded> {
    Loaded::parse(response.ok_or("no answer of the catalog's")?, room).map_err(classed)
}

fn text<'a>(json: &'a Value, key: &str) -> WcolResult<&'a str> {
    let text = json[key].as_str();
    text.ok_or_else(|| format!("an append step without {key}").into())
}

fn number(json: &Value, key: &str) -> WcolResult<u64> {
    let number = json[key].as_u64();
    number.ok_or_else(|| format!("an append step without {key}").into())
}

fn target_of(step: &Value) -> WcolResult<Target> {
    Ok(AppendTarget::parse(text(step, "target")?.as_bytes())?.0)
}

fn snapshot_id(step: &Value) -> WcolResult<i64> {
    let id = text(step, "snapshotId")?.parse().ok();
    id.filter(|&id| id > 0)
        .ok_or_else(|| "a snapshot id is not a positive number".into())
}

fn manifest_step(step: &Value, footers: &[&[u8]]) -> WcolResult<(Value, Vec<u8>)> {
    let target = target_of(step)?;
    let columns = target.columns().map_err(classed)?;
    let named = step["files"].as_array().ok_or("an append without files")?;
    if named.len() != footers.len() {
        return Err("an append's files and footers differ in number".into());
    }
    let (mut files, mut empty) = (Vec::new(), Vec::new());
    for (at, (file, footer)) in named.iter().zip(footers).enumerate() {
        let path = text(file, "path")?.to_owned();
        let file = new_file(path, number(file, "length")?, footer, &columns)?;
        match file.records {
            0 => empty.push(at),
            _ => files.push(file),
        }
    }
    if files.is_empty() {
        return Ok((json!({ "added": null, "empty": empty }), Vec::new()));
    }
    let id = snapshot_id(step)?;
    let manifest = manifest(&target, id, &files).map_err(classed)?;
    let added = json!({
        "files": files.len(),
        "records": files.iter().map(|file| file.records).sum::<u64>(),
        "bytes": files.iter().map(|file| file.length).sum::<u64>(),
        "length": manifest.len(),
    });
    Ok((json!({ "added": added, "empty": empty }), manifest))
}

/// `loaded`'s head, if its table is still the step's target.
fn unchanged(target: &Target, loaded: &Loaded) -> WcolResult<()> {
    let now = loaded.target().map_err(classed)?;
    if now != *target {
        return Err(bad_input(
            "the table's schema, partitioning, sort order, location or identity changed while \
             the job ran: send the job again",
        ));
    }
    Ok(())
}

fn head_step(step: &Value, loaded: &Loaded) -> WcolResult<Value> {
    // Looked for first: a snapshot that is there was committed, whatever the table is now.
    if loaded.has_snapshot(snapshot_id(step)?) {
        return Ok(json!({ "committed": true }));
    }
    let target = target_of(step)?;
    unchanged(&target, loaded)?;
    let head = loaded.head().map_err(classed)?;
    Ok(json!({ "committed": false, "manifestList": head.manifest_list(), "state": head.state() }))
}

fn commit_step(step: &Value, rest: &[&[u8]]) -> WcolResult<(Value, Vec<u8>)> {
    let [response, base] = rest else {
        return Err("a commit takes the catalog's answer and the manifest list".into());
    };
    let mut room = Room::WHOLE;
    let loaded = loaded(Some(response), &mut room)?;
    let target = target_of(step)?;
    unchanged(&target, &loaded)?;
    let head = loaded.head().map_err(classed)?;
    let added = &step["added"];
    let added = Added {
        path: text(added, "path")?.to_owned(),
        length: number(added, "length")?,
        files: number(added, "files")?,
        records: number(added, "records")?,
        bytes: number(added, "bytes")?,
    };
    let id = snapshot_id(step)?;
    let base = Some(*base).filter(|base| !base.is_empty());
    let list = manifest_list(&target, &head, id, &added, base, room).map_err(classed)?;
    let now_ms = i64::try_from(number(step, "nowMs")?).map_err(|_| "a time past 63 bits")?;
    let snapshot = Snapshot {
        id,
        manifest_list: text(step, "manifestList")?,
        row_ids: list.row_ids,
        now_ms,
        summary: &[("wcol.job-id", text(step, "jobId")?)],
    };
    let request = commit_request(&target, &head, &added, &snapshot);
    Ok((json!({ "request": request }), list.file))
}

#[cfg(test)]
mod tests;
