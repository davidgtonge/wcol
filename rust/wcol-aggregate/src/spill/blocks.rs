//! Spilled blocks kept in memory ([`Blocks`]): where a run's next block goes, and keeping and
//! taking one.

use super::rebuild::{read_done, NO_REBUILD};
use crate::{vec_with, Error, Reducer, Run};

/// Spilled blocks kept in memory, in the order written, so by run and offset, each its own
/// length; the bytes they hold, and those the host granted to keep them and their list, which
/// stay with the reducer.
#[derive(Default)]
pub(crate) struct Blocks {
    kept: Vec<Kept>,
    held: usize,
    pub(crate) granted: usize,
    /// The host refused bytes for the run being written: the rest of it goes to the host.
    pub(crate) refused: bool,
}

/// A block kept in memory, and where it lies in its run.
type Kept = ((u64, u64), Box<[u8]>);

/// Where a run's next block goes.
#[derive(Clone, Copy)]
pub(super) enum Place {
    Memory,
    Host,
    /// Memory once the host grants these bytes more.
    Ask(usize),
}

/// [`Config::block_memory`] is shared by the blocks kept in memory and a table past the
/// config's size (`most_held`), a rebuild's or a receiving one's before its first spill, so
/// that the two stay within [`Reducer::bytes_for`] together: what it leaves the one when the
/// other holds `taken`.
///
/// [`Config::block_memory`]: crate::Config::block_memory
pub(crate) fn block_budget(r: &Reducer, taken: usize) -> usize {
    r.config.block_memory.saturating_sub(taken)
}

/// Where a run's next block goes: memory, while the bytes granted hold a spill block more and
/// the list's room for it ([`list_bytes`]); short of them, ask the host for twice what it
/// granted, as the table grows, up to what [`block_budget`] leaves past the table;
/// past that, or refused, the host. Nothing a spill does frees a kept block, and a refusal
/// holds for the rest of the run, so once a block goes to the host the rest of its run does:
/// the host holds a suffix of each run.
pub(super) fn place(r: &Reducer) -> Place {
    let most = block_budget(r, r.held.saturating_sub(r.dims.most_held));
    let (io, b) = (r.config.io_bytes, &r.blocks);
    let need = b
        .held
        .saturating_add(io)
        .saturating_add(list_bytes(&b.kept));
    if b.refused || need > most {
        return Place::Host;
    }
    match need <= b.granted {
        true => Place::Memory,
        false => Place::Ask(b.granted.max(io).min(most - b.granted)),
    }
}

/// The bytes the kept blocks and their list hold.
pub(crate) fn blocks_bytes(b: &Blocks) -> usize {
    b.held + b.kept.capacity() * size_of::<Kept>()
}

/// The bytes the host granted for blocks that the kept blocks and their list no longer hold:
/// those a rebuild read.
pub(crate) fn unused_grant(b: &Blocks) -> usize {
    b.granted.saturating_sub(blocks_bytes(b))
}

/// The bytes the list of kept blocks holds while it takes one more: its buffer, and when that
/// is full, the one it grows to ([`more_kept`]) beside it.
fn list_bytes(kept: &Vec<Kept>) -> usize {
    let (len, capacity) = (kept.len(), kept.capacity());
    let grown = match len < capacity {
        true => 0,
        false => capacity + more_kept(capacity),
    };
    (capacity + grown) * size_of::<Kept>()
}

/// Entries a full list of kept blocks of `capacity` grows by: it doubles, from 4.
fn more_kept(capacity: usize) -> usize {
    capacity.max(4)
}

/// Keep the block just written to `run`, `len` bytes of the spill block, in memory, in a buffer
/// of its length: a partition's last block of a spill is mostly short. `run` as the write
/// leaves it.
pub(super) fn keep(r: &mut Reducer, run: Run, len: usize) -> Result<Run, Error> {
    let mut block = vec_with(len).map_err(|_| Error::OutOfMemory)?;
    block.extend_from_slice(&r.ws.spill[..len]);
    // The list grows as [`place`] counted it.
    let kept = &mut r.blocks.kept;
    if kept.len() == kept.capacity() {
        let more = more_kept(kept.capacity());
        kept.try_reserve_exact(more)
            .map_err(|_| Error::OutOfMemory)?;
    }
    kept.push(((run.id, run.bytes), block.into_boxed_slice()));
    r.blocks.held += len;
    r.stats.spill.in_memory += len as u64;
    let len = len as u64;
    Ok(Run {
        bytes: run.bytes + len,
        memory: run.memory + len,
        ..run
    })
}

/// Read the block kept in memory at `at` of `run`: it becomes the read buffer, as a read the
/// host fills, and is freed with the buffer it replaces. A block is whole, so nothing is left
/// unread of the one before.
pub(super) fn take_block(r: &mut Reducer, run: u64, at: u64) -> Result<(), Error> {
    let kept = &mut r.blocks.kept;
    let missing = Error::Internal("a block kept in memory is missing");
    let i = kept.binary_search_by_key(&(run, at), |k| k.0);
    let (_, block) = kept.remove(i.map_err(|_| missing)?);
    let len = block.len();
    r.blocks.held -= len;
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    if b.cursor.pos != b.cursor.end {
        return Err(Error::Internal("a block in memory follows part of another"));
    }
    r.ws.read = block;
    read_done(b, 0, len);
    r.stats.spill.read.bytes += len as u64;
    Ok(())
}
