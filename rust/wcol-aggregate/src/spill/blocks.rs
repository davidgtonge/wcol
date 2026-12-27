//! Spilled blocks kept in memory ([`Blocks`]): where a run's next block goes, and keeping and
//! taking one.

use super::rebuild::read_done;
use super::Rebuild;
use crate::state::{Run, Setup};
use crate::{oom, vec_with, Config, Error};

/// Spilled blocks kept in memory, in the order written, so by run and offset, each its own
/// length; the bytes they hold, and those the host granted to keep them and their list, which
/// stay with the reducer.
#[derive(Default)]
pub(crate) struct Blocks {
    kept: Vec<Kept>,
    held: usize,
    pub(crate) granted: usize,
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
pub(crate) fn block_budget(config: &Config, taken: usize) -> usize {
    config.block_memory.saturating_sub(taken)
}

/// Where `run`'s next block goes, beside a table that may hold `held`: memory, while the bytes
/// granted hold a spill block more and the list's room for it ([`list_bytes`]); short of them,
/// ask the host for twice what it granted, as the table grows, up to what [`block_budget`]
/// leaves past the table; past that, or refused, the host. Nothing a spill does frees a kept
/// block, and a refusal holds for the rest of the run, so once a block goes to the host the rest
/// of its run does: the host holds a suffix of each run.
pub(super) fn place(setup: &Setup, held: usize, b: &Blocks, run: Run) -> Place {
    let most = block_budget(&setup.config, held.saturating_sub(setup.dims.most_held));
    let io = setup.config.io_bytes;
    let need = b
        .held
        .saturating_add(io)
        .saturating_add(list_bytes(&b.kept));
    if run.refused || need > most {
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

/// Keep the block just written to `run`, `filled`, in memory, in a buffer of its length: a
/// partition's last block of a spill is mostly short. `run` as the write leaves it.
pub(super) fn keep(blocks: &mut Blocks, run: Run, filled: &[u8]) -> Result<Run, Error> {
    let mut block = vec_with(filled.len()).map_err(oom)?;
    block.extend_from_slice(filled);
    // The list grows as [`place`] counted it.
    let kept = &mut blocks.kept;
    if kept.len() == kept.capacity() {
        let more = more_kept(kept.capacity());
        kept.try_reserve_exact(more).map_err(oom)?;
    }
    kept.push(((run.id, run.bytes), block.into_boxed_slice()));
    blocks.held += filled.len();
    let len = filled.len() as u64;
    Ok(Run {
        bytes: run.bytes + len,
        memory: run.memory + len,
        ..run
    })
}

/// Read the block kept in memory at `at` of the run of the segment `b` is in: it becomes the
/// read buffer `read`, as a read the host fills, and is freed with the buffer it replaces. A
/// block is whole, so nothing is left unread of the one before. Its length.
pub(super) fn take_block(
    blocks: &mut Blocks,
    b: &mut Rebuild,
    read: &mut Box<[u8]>,
    at: u64,
) -> Result<usize, Error> {
    let missing = Error::Internal("a block kept in memory is missing");
    let i = blocks
        .kept
        .binary_search_by_key(&(b.segment.run, at), |k| k.0);
    let (_, block) = blocks.kept.remove(i.map_err(|_| missing)?);
    let len = block.len();
    blocks.held -= len;
    if b.cursor.pos != b.cursor.end {
        return Err(Error::Internal("a block in memory follows part of another"));
    }
    *read = block;
    read_done(b, 0, len);
    Ok(len)
}

/// The kept blocks are in the order written, hold the bytes counted, and with their list no more
/// than was granted.
#[cfg(debug_assertions)]
pub(crate) fn check(b: &Blocks) {
    let lens = b.kept.iter().map(|(_, block)| block.len());
    assert_eq!(b.held, lens.sum::<usize>(), "kept bytes miscounted");
    assert!(b.kept.is_sorted_by_key(|k| k.0), "kept blocks out of order");
    assert!(
        b.held == 0 || blocks_bytes(b) <= b.granted,
        "kept past the grant"
    );
}
