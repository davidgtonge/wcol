//! The log: which of its files make a version, and the actions in them.

use std::collections::BTreeSet;

use serde_json::Value as Json;
use wcol_iceberg::{json_bytes, Room};

use crate::{malformed, unsupported, Error};

/// The folder of a table's log, within the table's own.
pub const LOG: &str = "_delta_log";

/// The digits of a version in the name of a file of the log.
const DIGITS: usize = 20;

/// A commit of the log, read.
#[derive(Clone, Copy, Debug)]
pub struct Commit<'a> {
    pub version: u64,
    pub bytes: &'a [u8],
}

/// The name, in the log, of the commit that made `version`.
pub fn commit_name(version: u64) -> String {
    format!("{version:0DIGITS$}.json")
}

/// The commits that make `version`, or the newest one, in order: `names` are those of all that the
/// log's folder holds.
pub fn commits<'a>(
    names: impl IntoIterator<Item = &'a str>,
    version: Option<u64>,
) -> Result<Vec<u64>, Error> {
    let (mut commits, mut checkpoints) = (BTreeSet::new(), BTreeSet::new());
    for name in names {
        match Kind::of(name) {
            Some((version, Kind::Commit)) => commits.insert(version),
            Some((version, Kind::Checkpoint)) => checkpoints.insert(version),
            None => continue,
        };
    }
    let newest = commits.last().max(checkpoints.last()).copied();
    let newest = newest.ok_or_else(|| malformed("its log has no commit"))?;
    let asked = version.unwrap_or(newest);
    if asked > newest {
        return Err(Error::NoVersion { asked, newest });
    }
    // Counted against the commits there are, as a version may be any number.
    let read: Vec<u64> = commits.range(..=asked).copied().collect();
    let missing = (0..).zip(&read).find(|(at, version)| at != *version);
    let missing = missing.map_or(read.len() as u64, |(at, _)| at);
    if missing > asked {
        return Ok(read);
    }
    Err(match checkpoints.range(missing..=asked).next_back() {
        Some(checkpoint) => unsupported(format!(
            "its log no longer has commit {missing}, so version {asked} needs the checkpoint of \
             version {checkpoint}, and WCOL does not read checkpoints yet"
        )),
        None => malformed(format!("its log lacks commit {missing}")),
    })
}

/// What a file of the log that names a version is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Commit,
    /// A version saved whole, or a part of one: of any of the three ways to name it.
    Checkpoint,
}

impl Kind {
    /// The version `name` is of, and what it is: none of a checksum, of commits compacted into one
    /// beside them, or of any other file, which no version needs.
    fn of(name: &str) -> Option<(u64, Self)> {
        let (digits, rest) = name.split_at_checked(DIGITS)?;
        if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let kind = match rest {
            ".json" => Self::Commit,
            _ if rest.starts_with(".checkpoint.") => Self::Checkpoint,
            _ => return None,
        };
        Some((digits.parse().ok()?, kind))
    }
}

/// A line of a commit: one action.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Line<'a> {
    pub version: u64,
    /// Counted from 1.
    pub number: usize,
    pub text: &'a [u8],
}

/// What an action does to a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Protocol,
    Metadata,
    Add,
    Remove,
    /// Says nothing of the table's rows: who committed, a stream's progress, rows as they changed
    /// beside the files that hold them, and settings of writers'.
    Other,
}

impl Action {
    fn named(name: &str) -> Option<Self> {
        Some(match name {
            "protocol" => Self::Protocol,
            "metaData" => Self::Metadata,
            "add" => Self::Add,
            "remove" => Self::Remove,
            "commitInfo" | "txn" | "cdc" | "domainMetadata" => Self::Other,
            _ => return None,
        })
    }
}

/// The lines of `commits`, in order.
pub(crate) fn lines<'a>(commits: &'a [Commit<'a>]) -> impl Iterator<Item = Line<'a>> {
    commits.iter().flat_map(|&Commit { version, bytes }| {
        let lines = (1..).zip(bytes.split(|&byte| byte == b'\n'));
        let lines = lines.map(move |(number, text)| Line {
            version,
            number,
            text,
        });
        lines.filter(|line| !line.text.trim_ascii().is_empty())
    })
}

impl Line<'_> {
    /// Its action and what that holds, which takes of `room` while it is looked at.
    pub fn action(&self, room: Room) -> Result<(Action, Json), Error> {
        take(room, json_bytes(self.text))?;
        let json: Json =
            serde_json::from_slice(self.text).map_err(|_| malformed("an action is not JSON"))?;
        let Json::Object(fields) = json else {
            return Err(malformed("an action is not a JSON object"));
        };
        let mut fields = fields.into_iter();
        let (Some((name, holds)), None) = (fields.next(), fields.next()) else {
            return Err(malformed("a line is not of one action"));
        };
        let action = Action::named(&name)
            .ok_or_else(|| unsupported(format!("an action WCOL does not know, {name:?}")))?;
        if !holds.is_object() {
            return Err(malformed(format!("{name} is not a JSON object")));
        }
        Ok((action, holds))
    }

    /// `error`, found in this line.
    pub fn of(&self, error: Error) -> Error {
        error.within(format_args!(
            "commit {}, line {}",
            self.version, self.number
        ))
    }
}

/// What `bytes` more leave of `room`.
pub(crate) fn take(room: Room, bytes: u64) -> Result<Room, Error> {
    room.less(bytes).map_err(|_| {
        let most = Room::MAX_BYTES >> 20;
        unsupported(format!(
            "its log takes more than {most} MiB of memory to read; compacting its files makes it \
             smaller"
        ))
    })
}

/// The text `json` holds as `field`.
pub(crate) fn text<'a>(json: &'a Json, field: &str) -> Result<&'a str, Error> {
    json[field]
        .as_str()
        .ok_or_else(|| malformed(format!("{field} is not text")))
}

/// The count `json` holds as `field`.
pub(crate) fn count(json: &Json, field: &str) -> Result<u64, Error> {
    json[field]
        .as_u64()
        .ok_or_else(|| malformed(format!("{field} is not a count")))
}

#[cfg(test)]
mod tests;
