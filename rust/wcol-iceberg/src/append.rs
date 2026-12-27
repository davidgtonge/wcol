//! Appending data files to a table of format version 2 or 3 that has no partitions and no sort
//! order. From a catalog's answer for the table ([`Loaded`]) come what the files must be
//! ([`Target`]) and what the commit builds on ([`Head`]); from the files, their manifest
//! ([`manifest`]); and on a head, the manifest list ([`manifest_list`]) and the update-table
//! request that asserts it ([`commit_request`]). The host does the I/O.

use serde_json::{json, Map, Value as Json};

use crate::room::{json_bytes, Room};
use crate::table::{columns, item, schema, snapshot, snapshot_id, Column};
use crate::Error::{self, Malformed, Unsupported};

mod list;
mod manifest;

pub use list::{manifest_list, ManifestList};
pub use manifest::{manifest, FileColumn, NewFile};

/// The format versions WCOL appends to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatVersion {
    V2,
    /// Every row has an id, given by the snapshot that adds it.
    V3,
}

impl FormatVersion {
    fn of(number: i64) -> Option<Self> {
        match number {
            2 => Some(Self::V2),
            3 => Some(Self::V3),
            _ => None,
        }
    }

    fn number(self) -> u8 {
        match self {
            Self::V2 => 2,
            Self::V3 => 3,
        }
    }
}

/// A table as an append writes to it. A commit holds only while the table is still this.
#[derive(Clone, Debug, PartialEq)]
pub struct Target {
    pub format_version: FormatVersion,
    pub uuid: String,
    pub location: String,
    /// Where new data files and metadata files go.
    pub data_path: String,
    pub metadata_path: String,
    pub schema_id: i64,
    pub spec_id: i64,
    pub sort_order_id: i64,
    /// The current schema, as the metadata holds it.
    pub schema: Json,
}

/// What a new snapshot of the main branch builds on.
#[derive(Clone, Debug, PartialEq)]
pub struct Head {
    /// The main branch's snapshot: none of an empty table.
    parent: Option<Parent>,
    /// The new snapshot's.
    sequence_number: i64,
    updated_ms: i64,
    /// The first of the ids its rows get: 0 in version 2, which has none.
    next_row_id: i64,
    /// The main branch's ref, whose retention settings a commit keeps.
    main: Map<String, Json>,
}

/// The snapshot another builds on, and the manifest list it has.
#[derive(Clone, Debug, PartialEq)]
struct Parent {
    id: i64,
    manifest_list: String,
    summary: Map<String, Json>,
}

/// A catalog's answer for a table.
#[derive(Clone, Debug)]
pub struct Loaded(Json);

impl Loaded {
    /// The answer to a REST catalog's load-table request, kept in `room`.
    pub fn parse(response: &[u8], room: &mut Room) -> Result<Self, Error> {
        *room = room.less(json_bytes(response))?;
        let mut answer: Json = serde_json::from_slice(response)
            .map_err(|_| Malformed("the catalog's answer is not JSON"))?;
        match answer.get_mut("metadata").map(Json::take) {
            Some(metadata @ Json::Object(_)) => Ok(Self(metadata)),
            _ => Err(Malformed("the catalog's answer has no table metadata")),
        }
    }

    /// Whether the table has the snapshot `id`, on any branch.
    pub fn has_snapshot(&self, id: i64) -> bool {
        item(&self.0, "snapshots", "snapshot-id", id).is_some()
    }

    fn number(&self, key: &str) -> Result<i64, Error> {
        let number = self.0[key].as_i64().filter(|&number| number >= 0);
        number.ok_or(Malformed("table metadata lacks a number it must have"))
    }

    fn text(&self, key: &str) -> Result<&str, Error> {
        let text = self.0[key].as_str().filter(|text| !text.is_empty());
        text.ok_or(Malformed("table metadata lacks a name it must have"))
    }

    fn format_version(&self) -> Result<FormatVersion, Error> {
        let version = self.number("format-version")?;
        FormatVersion::of(version).ok_or_else(|| {
            Unsupported(format!(
                "WCOL appends to tables of format version 2 or 3, not {version}"
            ))
        })
    }

    /// The table, if an append can write to it.
    pub fn target(&self) -> Result<Target, Error> {
        let format_version = self.format_version()?;
        let properties = &self.0["properties"];
        let encrypted = self.0["encryption-keys"]
            .as_array()
            .is_some_and(|keys| !keys.is_empty());
        if encrypted || !properties["encryption.key-id"].is_null() {
            return Err(Unsupported(
                "WCOL does not append to encrypted tables".into(),
            ));
        }
        let spec_id = self.number("default-spec-id")?;
        if !self.has_no_fields("partition-specs", "spec-id", spec_id)? {
            return Err(Unsupported(
                "WCOL does not append to a partitioned table".into(),
            ));
        }
        let sort_order_id = self.number("default-sort-order-id")?;
        if !self.has_no_fields("sort-orders", "order-id", sort_order_id)? {
            return Err(Unsupported(
                "WCOL does not append to a table with a sort order, as it would not sort by it"
                    .into(),
            ));
        }
        if self.0["refs"]["main"]["type"]
            .as_str()
            .is_some_and(|kind| kind != "branch")
        {
            return Err(Malformed("the ref main is not a branch"));
        }
        let schema_id = self.number("current-schema-id")?;
        let schema = schema(&self.0, schema_id)?;
        columns(schema)?;
        let location = self.text("location")?.trim_end_matches('/');
        let folder = |property: &str, name: &str| match properties[property].as_str() {
            Some(path) => path.trim_end_matches('/').to_owned(),
            None => format!("{location}/{name}"),
        };
        Ok(Target {
            format_version,
            uuid: self.text("table-uuid")?.to_owned(),
            location: location.to_owned(),
            data_path: folder("write.data.path", "data"),
            metadata_path: folder("write.metadata.path", "metadata"),
            schema_id,
            spec_id,
            sort_order_id,
            schema: schema.clone(),
        })
    }

    /// Whether the entry of `list` whose `key` is `id` has no fields: no partitions, or no sort.
    fn has_no_fields(&self, list: &str, key: &str, id: i64) -> Result<bool, Error> {
        let entry = item(&self.0, list, key, id)
            .ok_or(Malformed("a default that the table does not list"))?;
        let fields = entry["fields"].as_array();
        Ok(fields.ok_or(Malformed("a list without fields"))?.is_empty())
    }

    /// What a snapshot added now builds on.
    pub fn head(&self) -> Result<Head, Error> {
        let main = &self.0["refs"]["main"];
        let current = match snapshot_id(&main["snapshot-id"])? {
            None => snapshot_id(&self.0["current-snapshot-id"])?,
            current => current,
        };
        let parent = match current {
            None => None,
            Some(id) => {
                let (snapshot, list) = snapshot(&self.0, id)?;
                let summary = snapshot["summary"].as_object().cloned();
                Some(Parent {
                    id,
                    manifest_list: list.to_owned(),
                    summary: summary.unwrap_or_default(),
                })
            }
        };
        Ok(Head {
            parent,
            sequence_number: (self.number("last-sequence-number")?.checked_add(1))
                .ok_or(Malformed("a sequence number past 63 bits"))?,
            updated_ms: self.number("last-updated-ms")?,
            next_row_id: match self.format_version()? {
                FormatVersion::V2 => 0,
                FormatVersion::V3 => self.number("next-row-id")?,
            },
            main: main.as_object().cloned().unwrap_or_default(),
        })
    }
}

impl Head {
    /// What a commit takes from the table: another commit, on any branch, changes it.
    pub fn state(&self) -> String {
        let parent = match self.parent_id() {
            Some(id) => format!("Some({id})"),
            None => "None".to_owned(),
        };
        format!("{parent} {} {}", self.sequence_number, self.next_row_id)
    }

    /// The manifest list of the snapshot it builds on: none of an empty table.
    pub fn manifest_list(&self) -> Option<&str> {
        let parent = self.parent.as_ref()?;
        Some(&parent.manifest_list)
    }

    fn parent_id(&self) -> Option<i64> {
        self.parent.as_ref().map(|parent| parent.id)
    }
}

impl Target {
    /// Its columns.
    pub fn columns(&self) -> Result<Vec<Column>, Error> {
        columns(&self.schema)
    }

    /// As text, for [`Target::parse`].
    pub fn to_json(&self) -> Json {
        json!({
            "format-version": self.format_version.number(),
            "table-uuid": self.uuid,
            "location": self.location,
            "data-path": self.data_path,
            "metadata-path": self.metadata_path,
            "schema-id": self.schema_id,
            "spec-id": self.spec_id,
            "sort-order-id": self.sort_order_id,
            "schema": self.schema,
        })
    }

    /// The target [`Target::to_json`] gave.
    pub fn parse(json: &Json) -> Result<Self, Error> {
        const NOT_OURS: Error = Malformed("an append's table is not its planner's");
        let text = |key: &str| json[key].as_str().map(str::to_owned).ok_or(NOT_OURS);
        let number = |key: &str| json[key].as_i64().ok_or(NOT_OURS);
        Ok(Self {
            format_version: FormatVersion::of(number("format-version")?).ok_or(NOT_OURS)?,
            uuid: text("table-uuid")?,
            location: text("location")?,
            data_path: text("data-path")?,
            metadata_path: text("metadata-path")?,
            schema_id: number("schema-id")?,
            spec_id: number("spec-id")?,
            sort_order_id: number("sort-order-id")?,
            schema: json["schema"].clone(),
        })
    }
}

/// The manifest an append writes, as the manifest list names it. Its counts are of files the
/// commit no longer has: the host keeps them from when the manifest was written.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Added {
    pub path: String,
    pub length: u64,
    pub files: u64,
    pub records: u64,
    /// Of its data files.
    pub bytes: u64,
}

fn optional(id: i32, name: &str, of: Json) -> Json {
    json!({"name": name, "type": ["null", of], "default": null, "field-id": id})
}

fn required(id: i32, name: &str, of: Json) -> Json {
    json!({"name": name, "type": of, "field-id": id})
}

/// The sync marker of a file of snapshot `id`: readers only need it not to occur in a block by
/// chance.
fn sync_marker(id: i64) -> [u8; 16] {
    let mut sync = *b"wcol-sync-marker";
    sync.iter_mut()
        .zip(id.to_le_bytes().iter().cycle())
        .for_each(|(byte, of)| *byte ^= of);
    sync
}

fn long(value: u64) -> Result<i64, Error> {
    i64::try_from(value).map_err(|_| Malformed("a count past 63 bits"))
}

/// The snapshot's summary: what it added, and the totals after it where the parent's say what
/// they were before.
fn summary(head: &Head, added: &Added, more: &[(&str, &str)]) -> Map<String, Json> {
    let mut summary = Map::new();
    let mut set = |key: &str, value: String| summary.insert(key.to_owned(), Json::String(value));
    set("operation", "append".to_owned());
    set("added-data-files", added.files.to_string());
    set("added-records", added.records.to_string());
    set("added-files-size", added.bytes.to_string());
    set("changed-partition-count", "1".to_owned());
    for (total, adds) in [
        ("total-data-files", added.files),
        ("total-records", added.records),
        ("total-files-size", added.bytes),
        ("total-delete-files", 0),
        ("total-position-deletes", 0),
        ("total-equality-deletes", 0),
    ] {
        let before = match &head.parent {
            None => Some(0),
            Some(parent) => (parent.summary.get(total))
                .and_then(Json::as_str)
                .and_then(|text| text.parse::<u64>().ok()),
        };
        if let Some(before) = before {
            set(total, before.saturating_add(adds).to_string());
        }
    }
    for &(key, value) in more {
        set(key, value.to_owned());
    }
    summary
}

/// The rows a snapshot of a version 3 table gives ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowIds {
    /// The first id given.
    pub first: i64,
    /// How many were.
    pub added: i64,
}

/// What names a commit's snapshot.
pub struct Snapshot<'a> {
    pub id: i64,
    pub manifest_list: &'a str,
    pub row_ids: Option<RowIds>,
    pub now_ms: i64,
    /// Summary entries besides the standard ones.
    pub summary: &'a [(&'a str, &'a str)],
}

/// The body of the update-table request that adds `snapshot` to the main branch, if the table
/// is still `target` and the branch still at `head`.
pub fn commit_request(target: &Target, head: &Head, added: &Added, snapshot: &Snapshot) -> String {
    let mut new = json!({
        "snapshot-id": snapshot.id,
        "sequence-number": head.sequence_number,
        "timestamp-ms": snapshot.now_ms.max(head.updated_ms),
        "manifest-list": snapshot.manifest_list,
        "summary": summary(head, added, snapshot.summary),
        "schema-id": target.schema_id,
    });
    if let Some(parent) = head.parent_id() {
        new["parent-snapshot-id"] = parent.into();
    }
    if let Some(rows) = snapshot.row_ids {
        new["first-row-id"] = rows.first.into();
        new["added-rows"] = rows.added.into();
    }
    let mut main = head.main.clone();
    main.insert("type".into(), "branch".into());
    main.insert("snapshot-id".into(), snapshot.id.into());
    let mut set_ref = Json::Object(main);
    set_ref["action"] = "set-snapshot-ref".into();
    set_ref["ref-name"] = "main".into();
    json!({
        "requirements": [
            {"type": "assert-table-uuid", "uuid": target.uuid},
            {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": head.parent_id()},
            {"type": "assert-current-schema-id", "current-schema-id": target.schema_id},
            {"type": "assert-default-spec-id", "default-spec-id": target.spec_id},
            {"type": "assert-default-sort-order-id", "default-sort-order-id": target.sort_order_id},
        ],
        "updates": [{"action": "add-snapshot", "snapshot": new}, set_ref],
    })
    .to_string()
}

#[cfg(test)]
mod tests;
