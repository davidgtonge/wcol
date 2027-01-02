//! The log: which of its files make a version, and the actions in them.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use serde_json::Value as Json;
use wcol_iceberg::{json_bytes, Room};

use crate::{malformed, unsupported, Error};

/// The folder of a table's log, within the table's own.
pub const LOG: &str = "_delta_log";

/// The digits of a version in the name of a file of the log.
const DIGITS: usize = 20;

/// The digits of a part of a checkpoint, and of how many it has, in such a name.
const PART_DIGITS: usize = 10;

/// A commit of the log, read. A checkpoint is one too, the first: its actions, as a commit has
/// them, make its version from nothing.
#[derive(Clone, Copy, Debug)]
pub struct Commit<'a> {
    pub version: u64,
    pub bytes: &'a [u8],
}

/// The files of a log that make a version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Log {
    /// The newest version saved whole that is not after it, if any is.
    pub checkpoint: Option<Checkpoint>,
    /// The commits since, up to its own: all of them where there is no checkpoint.
    pub commits: Range<u64>,
}

impl Log {
    pub fn version(&self) -> u64 {
        self.commits.end - 1
    }
}

/// A version saved whole, in one file or in parts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Checkpoint {
    pub version: u64,
    parts: Option<u64>,
}

impl Checkpoint {
    /// The names of its files in the log, in order.
    pub fn names(&self) -> Vec<String> {
        let Self { version, parts } = *self;
        let Some(parts) = parts else {
            return vec![format!("{version:0DIGITS$}.checkpoint.parquet")];
        };
        let name = |part| {
            format!(
                "{version:0DIGITS$}.checkpoint.{part:0PART_DIGITS$}.{parts:0PART_DIGITS$}.parquet"
            )
        };
        (1..=parts).map(name).collect()
    }
}

/// The name, in the log, of the commit that made `version`.
pub fn commit_name(version: u64) -> String {
    format!("{version:0DIGITS$}.json")
}

/// What makes `version`, or the newest one: `names` are those of all that the log's folder holds.
pub fn log<'a>(
    names: impl IntoIterator<Item = &'a str>,
    version: Option<u64>,
) -> Result<Log, Error> {
    let mut commits = BTreeSet::new();
    // The parts there are of each.
    let mut checkpoints: BTreeMap<Checkpoint, BTreeSet<u64>> = BTreeMap::new();
    let mut not_read = BTreeSet::new();
    for name in names {
        match Kind::of(name) {
            Some((version, Kind::Commit)) => commits.insert(version),
            Some((version, Kind::Checkpoint { part, parts })) => {
                let checkpoint = Checkpoint { version, parts };
                checkpoints.entry(checkpoint).or_default().insert(part)
            }
            Some((version, Kind::OtherCheckpoint)) => not_read.insert(version),
            None => continue,
        };
    }
    let saved = checkpoints.keys().map(|checkpoint| checkpoint.version);
    let all = commits.iter().chain(&not_read).copied().chain(saved);
    let newest = all
        .max()
        .ok_or_else(|| malformed("its log has no commit"))?;
    let asked = version.unwrap_or(newest);
    if asked > newest {
        return Err(Error::NoVersion { asked, newest });
    }
    let of_it = checkpoints.iter().filter(|(of, _)| of.version <= asked);
    let is_whole = |(of, there): &(&Checkpoint, &BTreeSet<u64>)| {
        of.parts.is_none_or(|parts| there.len() as u64 == parts)
    };
    let checkpoint = of_it.clone().rfind(is_whole).map(|(of, _)| *of);
    let first = checkpoint.map_or(0, |checkpoint| checkpoint.version + 1);
    let log = Log {
        checkpoint,
        commits: first..asked + 1,
    };
    // Counted against the commits there are, as a version may be any number.
    let read = commits.range(log.commits.clone()).zip(first..);
    let missing = first + read.take_while(|(version, at)| *version == at).count() as u64;
    if missing > asked {
        return Ok(log);
    }
    if let Some(needed) = not_read.range(missing..=asked).next_back() {
        return Err(unsupported(format!(
            "its log does not have commit {missing}, so version {asked} needs the checkpoint of \
             version {needed}, which is of the kind named by a UUID (V2), and WCOL does not read \
             those yet"
        )));
    }
    Err(malformed(match of_it.map(|(of, _)| of.version).max() {
        Some(cut) if cut >= missing => {
            format!("its log lacks commit {missing}, and parts of the checkpoint of version {cut}")
        }
        _ => format!("its log lacks commit {missing}"),
    }))
}

/// What a file of the log that names a version is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Commit,
    /// A version saved whole, or `part`, from 1, of its `parts`.
    Checkpoint {
        part: u64,
        parts: Option<u64>,
    },
    /// A version saved whole as the feature `v2Checkpoint` has it.
    OtherCheckpoint,
}

impl Kind {
    /// The version `name` is of, and what it is: none of a checksum, of commits compacted into one
    /// beside them, or of any other file, which no version needs.
    fn of(name: &str) -> Option<(u64, Self)> {
        let (version, rest) = number(name, DIGITS)?;
        // A version is a signed 64-bit number.
        i64::try_from(version).ok()?;
        let kind = match rest {
            ".json" => Self::Commit,
            ".checkpoint.parquet" => Self::Checkpoint {
                part: 1,
                parts: None,
            },
            _ => match part(rest.strip_prefix(".checkpoint.")?) {
                Some((part, parts)) => Self::Checkpoint {
                    part,
                    parts: Some(parts),
                },
                None => Self::OtherCheckpoint,
            },
        };
        Some((version, kind))
    }
}

/// Which part, of how many, `rest` of a checkpoint's name says it is, if it is one.
fn part(rest: &str) -> Option<(u64, u64)> {
    let (part, rest) = number(rest, PART_DIGITS)?;
    let (parts, rest) = number(rest.strip_prefix('.')?, PART_DIGITS)?;
    (rest == ".parquet" && (1..=parts).contains(&part)).then_some((part, parts))
}

/// The number that the first `digits` of `text` are, and what is after it.
fn number(text: &str, digits: usize) -> Option<(u64, &str)> {
    let (number, rest) = text.split_at_checked(digits)?;
    let all_digits = number.bytes().all(|byte| byte.is_ascii_digit());
    all_digits.then(|| Some((number.parse().ok()?, rest)))?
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
            "the actions of version {}, line {}",
            self.version, self.number
        ))
    }
}

/// What `bytes` more leave of `room`.
pub(crate) fn take(room: Room, bytes: u64) -> Result<Room, Error> {
    room.less(bytes).map_err(|_| too_large())
}

/// Of a log that takes more than a [`Room`] has.
pub fn too_large() -> Error {
    let most = Room::MAX_BYTES >> 20;
    unsupported(format!(
        "its log takes more than {most} MiB of memory to read; compacting its files makes it \
         smaller"
    ))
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
