//! The tables a job's steps write for its later graphs to read: in memory while they fit a part of
//! the job's own, and in temporary files past that.

use std::fs::File;
use std::io::{self, Write};

use wcol_data::error::WcolResult;
use wcol_host::file_at::{temp_file, write_next};
use wcol_host::run_native::{RangeRead, Source};
use wcol_plan::plan::execution_graph::RootOutputKind;
use wcol_plan::plan::{ExecutionGraph, ExecutionPlan};

use super::Out;
use crate::footer::{footer_bytes, footer_of};

/// The part of a job's memory its steps' tables may hold: one in so many bytes.
const HELD_PART: u64 = 8;
/// The least memory of a job that has room for any: with less, a graph may need it all.
const HOLDS_FROM: u64 = 1 << 30;

/// The bytes of a chunk of a table in memory.
const CHUNK_BYTES: usize = 1 << 20;

/// The tables a job's steps wrote, a file for each object, in the order written: the job's graphs
/// read them after its own sources. They go when the job ends.
#[derive(Default)]
pub struct StepTables {
    files: Vec<StepFile>,
    /// The bytes of the rows that steps printed, which the job's memory holds beside them.
    printed: u64,
}

impl StepTables {
    /// How many files they are.
    pub(super) fn count(&self) -> usize {
        self.files.len()
    }

    /// The bytes they hold in memory, and the rows steps printed.
    pub(super) fn held(&self) -> u64 {
        self.printed + self.files.iter().map(StepFile::held).sum::<u64>()
    }

    /// Count `bytes` more of rows that a step printed.
    pub(super) fn print(&mut self, bytes: usize) {
        self.printed += bytes as u64;
    }

    /// The bytes that each of a step's `sinks` files may hold in memory, in a job of `memory`.
    pub(super) fn room(&self, sinks: usize, memory: u64) -> u64 {
        let all = match memory {
            ..HOLDS_FROM => 0,
            HOLDS_FROM.. => memory / HELD_PART,
        };
        all.saturating_sub(self.held()) / sinks.max(1) as u64
    }

    /// Keep the files that a table step's tasks wrote, in plan order.
    pub(super) fn keep(&mut self, outs: impl Iterator<Item = Out>) -> WcolResult<()> {
        for out in outs {
            match out {
                Out::Table(file) => self.files.push(file),
                Out::Rows { .. } => return Err("a table step that printed rows".into()),
            }
        }
        Ok(())
    }

    pub(super) fn sources(&self) -> impl Iterator<Item = Source<'_>> {
        self.files.iter().map(StepFile::source)
    }

    /// The files from `from` on, as the planner reads a table step's: their count, then each
    /// one's size and footer.
    pub(super) fn footers(&self, from: usize) -> WcolResult<Vec<u8>> {
        let files = &self.files[from..];
        let mut out = (files.len() as u32).to_le_bytes().to_vec();
        for file in files {
            let (size, footer) = file.footer()?;
            out.extend(size.to_le_bytes());
            out.extend((footer.len() as u32).to_le_bytes());
            out.extend(footer);
        }
        Ok(out)
    }
}

/// `exec`, a step's, if it writes a table: a graph that writes Parquet.
pub(super) fn table_graph(exec: &ExecutionPlan) -> Option<&ExecutionGraph> {
    match exec {
        ExecutionPlan::Graph(graph) if graph.root_output() == Ok(RootOutputKind::Parquet) => {
            Some(graph)
        }
        ExecutionPlan::Graph(_) | ExecutionPlan::Footer(_) => None,
    }
}

/// A file of a step's table.
#[derive(Debug)]
pub enum StepFile {
    /// In memory, with room for so many bytes more: a write of more moves it to a file.
    Held { bytes: Chunks, room: u64 },
    /// A temporary file, which goes with it ([`temp_file`]).
    File(File),
}

impl StepFile {
    /// An empty one, which holds at most `room` bytes in memory.
    pub(super) fn new(room: u64) -> Self {
        Self::Held {
            bytes: Chunks::default(),
            room,
        }
    }

    fn held(&self) -> u64 {
        match self {
            Self::Held { bytes, .. } => bytes.len as u64,
            Self::File(_) => 0,
        }
    }

    fn source(&self) -> Source<'_> {
        match self {
            Self::Held { bytes, .. } => Source::Remote(bytes),
            Self::File(file) => Source::File(file),
        }
    }

    /// Its size and footer bytes.
    fn footer(&self) -> WcolResult<(u64, Vec<u8>)> {
        match self {
            Self::Held { bytes, .. } => {
                let n = bytes.len as u64;
                Ok((n, footer_of(n, |buf, at| bytes.read_exact_at(buf, at))?))
            }
            Self::File(file) => footer_bytes(file),
        }
    }
}

impl Write for StepFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Self::Held { bytes, room } = self {
            if let Some(left) = room.checked_sub(buf.len() as u64) {
                bytes.push(buf);
                *room = left;
                return Ok(buf.len());
            }
            let mut file = temp_file()?;
            for chunk in &bytes.chunks {
                write_next(&mut file, chunk)?;
            }
            *self = Self::File(file);
        }
        if let Self::File(file) = self {
            write_next(file, buf)?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Held { .. } => Ok(()),
            Self::File(file) => file.flush(),
        }
    }
}

/// Bytes in chunks of [`CHUNK_BYTES`], the last of which may have fewer: none moves as more come,
/// but for those of the first, which grows, as many a table is small.
#[derive(Debug, Default)]
pub struct Chunks {
    chunks: Vec<Vec<u8>>,
    len: usize,
}

impl Chunks {
    fn push(&mut self, mut bytes: &[u8]) {
        self.len += bytes.len();
        while !bytes.is_empty() {
            let last = match self.chunks.pop() {
                Some(last) if last.len() < CHUNK_BYTES => last,
                Some(full) => {
                    self.chunks.push(full);
                    Vec::with_capacity(CHUNK_BYTES)
                }
                None => Vec::new(),
            };
            bytes = self.fill(last, bytes);
        }
    }

    /// Add `chunk` with as many of `bytes` as it has room for: the rest.
    fn fill<'b>(&mut self, mut chunk: Vec<u8>, bytes: &'b [u8]) -> &'b [u8] {
        let (now, rest) = bytes.split_at(bytes.len().min(CHUNK_BYTES - chunk.len()));
        chunk.extend_from_slice(now);
        self.chunks.push(chunk);
        rest
    }
}

impl RangeRead for Chunks {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        if start
            .checked_add(buf.len())
            .is_none_or(|end| end > self.len)
        {
            return Err(format!("a read at {offset}+{} past a step's table", buf.len()).into());
        }
        let (mut chunk, mut at) = (start / CHUNK_BYTES, start % CHUNK_BYTES);
        let mut left = buf;
        while !left.is_empty() {
            let from = &self.chunks[chunk][at..];
            let (now, rest) = left.split_at_mut(from.len().min(left.len()));
            now.copy_from_slice(&from[..now.len()]);
            (left, chunk, at) = (rest, chunk + 1, 0);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(room: u64, writes: &[&[u8]]) -> StepFile {
        let mut file = StepFile::new(room);
        for bytes in writes {
            file.write_all(bytes).unwrap();
        }
        file
    }

    fn read(file: &StepFile, offset: u64, len: usize) -> WcolResult<Vec<u8>> {
        let mut buf = vec![0; len];
        match file.source() {
            Source::Remote(bytes) => bytes.read_exact_at(&mut buf, offset)?,
            Source::File(file) => file.read_exact_at(&mut buf, offset)?,
            Source::Held(_) => return Err("a table of columns".into()),
            #[cfg(feature = "test-support")]
            Source::Memory(_) => return Err("a fixture".into()),
        }
        Ok(buf)
    }

    /// The same bytes come back from memory and from a file, across the ends of chunks, and none
    /// past the last.
    #[test]
    fn a_file_reads_as_it_was_written_in_memory_or_not() {
        let all: Vec<u8> = (0..3 * CHUNK_BYTES + 7)
            .map(|at| (at % 251) as u8)
            .collect();
        let writes = [&all[..5], &all[5..CHUNK_BYTES], &all[CHUNK_BYTES..]];
        let len = all.len() as u64;
        for (room, held) in [(len, len), (len - 1, 0), (5, 0), (0, 0)] {
            let file = written(room, &writes);
            assert_eq!(file.held(), held, "room {room}");
            for (from, to) in [
                (0, all.len()),
                (3, 9),
                (CHUNK_BYTES - 1, CHUNK_BYTES + 1),
                (CHUNK_BYTES, 2 * CHUNK_BYTES),
                (all.len(), all.len()),
            ] {
                let bytes = read(&file, from as u64, to - from).unwrap();
                assert!(bytes == all[from..to], "room {room}, {from}..{to}");
            }
            assert!(read(&file, len - 1, 2).is_err());
        }
    }

    /// An eighth of the memory, less what the tables before hold, by the step's files; none in
    /// less than a gibibyte.
    #[test]
    fn a_steps_files_share_the_room_left() {
        let mut tables = StepTables::default();
        assert_eq!(tables.room(4, HOLDS_FROM - 1), 0);
        assert_eq!(tables.room(4, HOLDS_FROM), HOLDS_FROM / 8 / 4);
        tables
            .keep([Out::Table(written(100, &[&[0; 64]]))].into_iter())
            .unwrap();
        assert_eq!(tables.held(), 64);
        assert_eq!(tables.room(1, HOLDS_FROM), HOLDS_FROM / 8 - 64);
        assert_eq!(tables.room(1, HOLDS_FROM - 1), 0);
    }
}
