//! Blocks of files, kept in one place on local disk. The OS's page cache keeps the hottest in memory.
//!
//! - **A block is fetched once,** however many readers want it: the first claims it, and the others
//!   wait. A reader fetches all it claimed before it waits, so no two wait for each other. One whose
//!   query stops waits no longer.
//! - **No lock is held while bytes move.** A reader notes its block's slot and that slot's version,
//!   reads, and then checks the version, which a slot changes before it is written again.
//! - **A failing disk fails no read.** A block that it does not take, or not give back, is fetched.
//! - **It starts empty:** what the disk holds is known only to the process that wrote it.

use std::collections::HashSet;
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

use ring::digest;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::{Until, LOOK};

use crate::s3fifo::S3Fifo;

pub const BLOCK_BYTES: u64 = 256 << 10;

/// Where blocks are kept: bytes that any thread reads and writes at an offset.
pub trait Disk: Send + Sync {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()>;
    fn write_all_at(&self, bytes: &[u8], offset: u64) -> io::Result<()>;
}

/// A file as its blocks are known by.
#[derive(Clone, Copy, Debug)]
pub struct File {
    /// Its name, hashed: 128 bits, so that no two are taken for one.
    id: [u8; 16],
    pub size: u64,
}

impl File {
    /// The file of `size` bytes that `name` stands for.
    pub fn new(name: &str, size: u64) -> Self {
        let hash = digest::digest(&digest::SHA256, name.as_bytes());
        let mut id = [0; 16];
        id.copy_from_slice(&hash.as_ref()[..16]);
        Self { id, size }
    }

    /// The bytes of `blocks`, the last of which may be short.
    fn bytes(&self, blocks: &Range<u64>) -> Range<u64> {
        blocks.start * BLOCK_BYTES..self.size.min(blocks.end * BLOCK_BYTES)
    }

    fn key(&self, block: u64) -> Key {
        Key { id: self.id, block }
    }
}

/// The blocks that hold `bytes`.
pub fn blocks_of(bytes: Range<u64>) -> Range<u64> {
    bytes.start / BLOCK_BYTES..bytes.end.div_ceil(BLOCK_BYTES)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Key {
    id: [u8; 16],
    block: u64,
}

/// What a cache gave, and could not keep.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    /// Blocks read from disk.
    pub hits: u64,
    /// Blocks that were fetched and could not be written: a full or failing disk.
    pub unwritten: u64,
    /// Blocks that were kept and could not be read: a failing disk.
    pub unread: u64,
}

pub struct Blocks {
    disk: Box<dyn Disk>,
    state: Mutex<State>,
    /// A claimed block was filled or given up.
    settled: Condvar,
    hits: AtomicU64,
    unwritten: AtomicU64,
    unread: AtomicU64,
}

struct State {
    policy: S3Fifo<Key>,
    /// Blocks being fetched, each by the one reader that claimed it.
    claimed: HashSet<Key>,
    /// Slots of no block. A slot being written is neither here nor in `policy`.
    free: Vec<u32>,
    /// Of each slot, how many times it was given away.
    versions: Vec<u32>,
}

/// A block that was kept when a reader looked.
struct Held {
    block: u64,
    slot: u32,
    /// The slot's, of when it held the block.
    version: u32,
}

/// Blocks a reader is to fetch. However it ends, others then stop waiting for them.
struct Claimed<'a> {
    cache: &'a Blocks,
    keys: Vec<Key>,
}

impl Drop for Claimed<'_> {
    fn drop(&mut self) {
        let mut state = self.cache.lock();
        self.keys.iter().for_each(|key| {
            state.claimed.remove(key);
        });
        drop(state);
        self.cache.settled.notify_all();
    }
}

impl Blocks {
    /// A cache of up to `bytes` on `disk`, which it writes from its start on.
    pub fn new(disk: impl Disk + 'static, bytes: u64) -> WcolResult<Self> {
        let slots = u32::try_from(bytes / BLOCK_BYTES)
            .map_err(|_| WcolError::new(ErrorClass::BadInput, "a cache of over 2^32 blocks"))?;
        Ok(Self {
            disk: Box::new(disk),
            state: Mutex::new(State {
                policy: S3Fifo::new(slots as usize),
                claimed: HashSet::new(),
                free: (0..slots).rev().collect(),
                versions: vec![0; slots as usize],
            }),
            settled: Condvar::new(),
            hits: AtomicU64::new(0),
            unwritten: AtomicU64::new(0),
            unread: AtomicU64::new(0),
        })
    }

    pub fn usage(&self) -> Usage {
        Usage {
            hits: self.hits.load(Ordering::Relaxed),
            unwritten: self.unwritten.load(Ordering::Relaxed),
            unread: self.unread.load(Ordering::Relaxed),
        }
    }

    /// Whether all of `blocks` are kept or being fetched.
    pub fn has(&self, file: &File, blocks: Range<u64>) -> bool {
        let state = self.lock();
        blocks
            .map(|block| file.key(block))
            .all(|key| state.policy.contains(&key) || state.claimed.contains(&key))
    }

    /// Fill `buf` with `file`'s bytes from `offset`, for `query`, from the blocks kept and, for
    /// the rest, `fetch`, which gives a range of the file. It waits for other readers `until` then.
    pub fn read(
        &self,
        file: &File,
        offset: u64,
        buf: &mut [u8],
        query: u32,
        until: &Until,
        fetch: impl Fn(Range<u64>) -> WcolResult<Vec<u8>>,
    ) -> WcolResult<()> {
        let end = offset.checked_add(buf.len() as u64);
        let Some(end) = end.filter(|&end| end <= file.size) else {
            let why = format!("read at {offset}+{} is out of range", buf.len());
            return Err(WcolError::new(ErrorClass::BadInput, why));
        };
        let wanted = offset..end;
        // Where the wanted bytes of `held`, a range of the file, go in `buf`, and lie in `held`.
        let places = |held: &Range<u64>| {
            let from = held.start.max(wanted.start);
            let to = held.end.min(wanted.end);
            let in_buf = (from - wanted.start) as usize..(to - wanted.start) as usize;
            (
                in_buf,
                (from - held.start) as usize..(to - held.start) as usize,
            )
        };

        let mut left: Vec<u64> = blocks_of(wanted.clone()).collect();
        while !left.is_empty() {
            let (mut held, mut mine, mut others) = (Vec::new(), Vec::new(), Vec::new());
            let mut state = self.lock();
            for block in left.drain(..) {
                let key = file.key(block);
                if let Some(slot) = state.policy.get(&key, query) {
                    let version = state.versions[slot as usize];
                    held.push(Held {
                        block,
                        slot,
                        version,
                    });
                } else if state.claimed.insert(key) {
                    mine.push(block);
                } else {
                    others.push(block);
                }
            }
            drop(state);
            let claimed = self.claimed(file, &mine);

            left.extend(self.read_held(file, &held, |held| {
                let (in_buf, in_block) = places(&file.bytes(&(held.block..held.block + 1)));
                let at = u64::from(held.slot) * BLOCK_BYTES + in_block.start as u64;
                self.disk.read_exact_at(&mut buf[in_buf], at)
            }));

            for run in runs(&mine, u64::MAX) {
                let bytes = file.bytes(&run);
                let fetched = fetched(&fetch, bytes.clone())?;
                let (in_buf, in_run) = places(&bytes);
                buf[in_buf].copy_from_slice(&fetched[in_run]);
                self.keep(file, run, &fetched, query);
            }
            drop(claimed);

            self.wait_for(file, &others, until)?;
            left.extend(others);
        }
        Ok(())
    }

    /// Have `read` read each of `held` from the disk, and return the blocks that it did not get:
    /// those whose slot was written again meanwhile, and those that the disk does not give.
    fn read_held(
        &self,
        file: &File,
        held: &[Held],
        mut read: impl FnMut(&Held) -> io::Result<()>,
    ) -> Vec<u64> {
        let unread: Vec<u64> = (held.iter())
            .filter(|held| read(held).is_err())
            .map(|held| held.block)
            .collect();
        let mut state = self.lock();
        let mut left = Vec::new();
        for &Held {
            block,
            slot,
            version,
        } in held
        {
            if state.versions[slot as usize] == version {
                if !unread.contains(&block) {
                    continue;
                }
                state.forget(&file.key(block), slot);
                self.unread.fetch_add(1, Ordering::Relaxed);
            }
            left.push(block);
        }
        drop(state);
        self.hits
            .fetch_add((held.len() - left.len()) as u64, Ordering::Relaxed);
        left
    }

    /// Fetch those of `blocks` that are neither kept nor being fetched, for `query`.
    pub fn fill(
        &self,
        file: &File,
        blocks: Range<u64>,
        query: u32,
        fetch: impl Fn(Range<u64>) -> WcolResult<Vec<u8>>,
    ) -> WcolResult<()> {
        let mut state = self.lock();
        let mine: Vec<u64> = blocks
            .filter(|&block| {
                let key = file.key(block);
                !state.policy.contains(&key) && state.claimed.insert(key)
            })
            .collect();
        drop(state);
        let _claimed = self.claimed(file, &mine);
        for run in runs(&mine, u64::MAX) {
            let fetched = fetched(&fetch, file.bytes(&run))?;
            self.keep(file, run, &fetched, query);
        }
        Ok(())
    }

    fn claimed(&self, file: &File, blocks: &[u64]) -> Claimed<'_> {
        Claimed {
            cache: self,
            keys: blocks.iter().map(|&block| file.key(block)).collect(),
        }
    }

    /// Keep `blocks`, claimed by this reader, whose bytes are `bytes`. A block the disk does not
    /// take is not kept, and counted: its reader has its bytes all the same.
    fn keep(&self, file: &File, blocks: Range<u64>, bytes: &[u8], query: u32) {
        for (block, bytes) in blocks.zip(bytes.chunks(BLOCK_BYTES as usize)) {
            let mut state = self.lock();
            // None where every slot is being written.
            let Some(slot) = state.free.pop().or_else(|| state.policy.evict()) else {
                continue;
            };
            state.versions[slot as usize] = state.versions[slot as usize].wrapping_add(1);
            drop(state);
            let written = (self.disk).write_all_at(bytes, u64::from(slot) * BLOCK_BYTES);
            let mut state = self.lock();
            match written {
                Ok(()) => state.policy.insert(file.key(block), slot, query),
                Err(_) => {
                    state.free.push(slot);
                    self.unwritten.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Wait until nobody is fetching any of `blocks`, or fail as `until` is over.
    fn wait_for(&self, file: &File, blocks: &[u64], until: &Until) -> WcolResult<()> {
        let mut state = self.lock();
        while (blocks.iter()).any(|&block| state.claimed.contains(&file.key(block))) {
            if until.is_over() {
                let why = "a block is no longer wanted";
                return Err(WcolError::new(ErrorClass::Retryable, why));
            }
            let waited = self.settled.wait_timeout(state, LOOK);
            (state, _) = waited.unwrap_or_else(PoisonError::into_inner);
        }
        Ok(())
    }

    /// The state, which every holder leaves whole.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    /// Forget block `key`, which `slot` does not give back. The slot is not used again: it would
    /// be the next to be written, and fail as this block did.
    fn forget(&mut self, key: &Key, slot: u32) {
        self.policy.remove(key);
        self.versions[slot as usize] = self.versions[slot as usize].wrapping_add(1);
    }
}

/// `bytes`, all of them, from `fetch`.
fn fetched(
    fetch: impl Fn(Range<u64>) -> WcolResult<Vec<u8>>,
    bytes: Range<u64>,
) -> WcolResult<Vec<u8>> {
    let length = bytes.end - bytes.start;
    let fetched = fetch(bytes)?;
    if fetched.len() as u64 != length {
        return Err("a fetch of another length than it was asked for".into());
    }
    Ok(fetched)
}

/// `blocks`, ascending, as runs of adjacent ones, each of at most `most`.
pub fn runs(blocks: &[u64], most: u64) -> Vec<Range<u64>> {
    let mut runs: Vec<Range<u64>> = Vec::new();
    for &block in blocks {
        match runs.last_mut() {
            Some(run) if run.end == block && run.end - run.start < most => run.end += 1,
            _ => runs.push(block..block + 1),
        }
    }
    runs
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::ops::Range;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Mutex;
    use std::thread;
    use std::time::Duration;

    use wcol_data::error::WcolResult;
    use wcol_data::stop::{Switch, Until};

    use super::{runs, Blocks, Disk, File, BLOCK_BYTES};

    /// A disk in memory with room for so many bytes, that holds what was written of them.
    struct Memory(usize, Mutex<Vec<u8>>);

    impl Disk for Memory {
        fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
            let (at, held) = (offset as usize, self.1.lock().unwrap());
            let held = held.get(at..at + buf.len());
            buf.copy_from_slice(held.ok_or(io::ErrorKind::UnexpectedEof)?);
            Ok(())
        }

        fn write_all_at(&self, bytes: &[u8], offset: u64) -> io::Result<()> {
            let (at, mut held) = (offset as usize, self.1.lock().unwrap());
            let end = at + bytes.len();
            if end > self.0 {
                return Err(io::ErrorKind::StorageFull.into());
            }
            let length = held.len().max(end);
            held.resize(length, 0);
            held[at..end].copy_from_slice(bytes);
            Ok(())
        }
    }

    fn memory(bytes: u64) -> Memory {
        Memory(bytes as usize, Mutex::default())
    }

    fn cache(blocks: u64) -> Blocks {
        let bytes = blocks * BLOCK_BYTES;
        Blocks::new(memory(bytes), bytes).unwrap()
    }

    /// The byte of object `of` at `at`.
    fn byte(of: u64, at: u64) -> u8 {
        ((at ^ (at >> 9) ^ (at >> 18)).wrapping_mul(31) + of * 7) as u8
    }

    fn bytes(of: u64, range: Range<u64>) -> Vec<u8> {
        range.map(|at| byte(of, at)).collect()
    }

    #[test]
    fn reads_across_blocks_and_fetches_each_once() {
        let cache = cache(8);
        let size = 3 * BLOCK_BYTES + 100;
        let object = File::new("a", size);
        let asked = AtomicU64::new(0);
        let fetch = |range: Range<u64>| {
            asked.fetch_add(range.end - range.start, Ordering::SeqCst);
            Ok(bytes(0, range))
        };
        let read = |offset: u64, length: usize| {
            let mut buf = vec![0; length];
            cache
                .read(&object, offset, &mut buf, 1, &Until::Never, fetch)
                .unwrap();
            assert_eq!(buf, bytes(0, offset..offset + length as u64));
        };
        read(BLOCK_BYTES + 10, 20);
        assert_eq!(asked.load(Ordering::SeqCst), BLOCK_BYTES);
        // On both sides of the block kept, to the object's end.
        read(5, size as usize - 5);
        assert_eq!(asked.load(Ordering::SeqCst), size);
        read(0, size as usize);
        read(0, 0);
        assert_eq!(asked.load(Ordering::SeqCst), size);
        assert_eq!(cache.usage().hits, 5);
        assert!(cache
            .read(&object, size - 1, &mut [0; 2], 1, &Until::Never, fetch)
            .is_err());
    }

    #[test]
    fn readers_at_once_share_a_fetch_and_a_failure_is_the_fetchers_own() {
        let cache = cache(8);
        let object = File::new("a", BLOCK_BYTES);
        let asked = AtomicU64::new(0);
        let fetch = |range: Range<u64>| -> WcolResult<Vec<u8>> {
            let first = asked.fetch_add(1, Ordering::SeqCst) == 0;
            thread::sleep(Duration::from_millis(20));
            if first {
                Err("lost".into())
            } else {
                Ok(bytes(0, range))
            }
        };
        let failed = thread::scope(|scope| {
            let readers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        cache
                            .read(&object, 0, &mut [0; 9], 1, &Until::Never, fetch)
                            .is_err()
                    })
                })
                .collect();
            readers
                .into_iter()
                .map(|reader| reader.join().unwrap())
                .filter(|failed| *failed)
                .count()
        });
        assert_eq!((failed, asked.load(Ordering::SeqCst)), (1, 2));
    }

    #[test]
    fn one_who_waits_for_another_waits_no_longer_than_it_wants_the_block() {
        let cache = cache(8);
        let object = File::new("a", BLOCK_BYTES);
        let switch = Switch::default();
        switch.set();
        let over = switch.until();
        let fetch = |range: Range<u64>| {
            // While this one fetches it.
            let none = |_| Err("it is fetched twice".into());
            let why = (cache.read(&object, 0, &mut [0; 9], 1, &over, none)).unwrap_err();
            assert_eq!(why.as_str(), "a block is no longer wanted");
            Ok(bytes(0, range))
        };
        (cache.read(&object, 0, &mut [0; 9], 1, &Until::Never, fetch)).unwrap();
    }

    /// Few slots, many readers and fillers: no reader may see another block's bytes.
    #[test]
    fn a_slot_given_away_is_never_read_as_the_old_block() {
        let cache = cache(3);
        let size = 4 * BLOCK_BYTES;
        let objects = [File::new("a", size), File::new("b", size)];
        thread::scope(|scope| {
            for reader in 0..8u64 {
                let (cache, objects) = (&cache, &objects);
                scope.spawn(move || {
                    let mut at = reader;
                    for query in 0..150 {
                        at = at
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1_442_695_040_888_963_407);
                        let of = (at >> 60) & 1;
                        let offset = (at >> 20) % (size - 70_000);
                        let fetch = |range| Ok(bytes(of, range));
                        let object = &objects[of as usize];
                        if reader == 0 {
                            let block = offset / BLOCK_BYTES;
                            cache.fill(object, block..block + 1, query, fetch).unwrap();
                        }
                        let mut buf = vec![0; 70_000];
                        cache
                            .read(object, offset, &mut buf, query, &Until::Never, fetch)
                            .unwrap();
                        let right = (offset..).zip(&buf).all(|(at, &got)| got == byte(of, at));
                        assert!(right, "object {of} at {offset}");
                    }
                });
            }
        });
        assert!(cache.usage().hits > 0);
    }

    /// Every reader has its bytes, whether or not the disk has room for them.
    #[test]
    fn a_full_disk_fails_no_read() {
        let cache = Blocks::new(memory(BLOCK_BYTES), 4 * BLOCK_BYTES).unwrap();
        let object = File::new("a", 3 * BLOCK_BYTES);
        for _ in 0..2 {
            let mut buf = vec![0; object.size as usize];
            let fetch = |range| Ok(bytes(0, range));
            cache
                .read(&object, 0, &mut buf, 1, &Until::Never, fetch)
                .unwrap();
            assert_eq!(buf, bytes(0, 0..object.size));
        }
        let usage = cache.usage();
        assert_eq!(usage.hits, 1, "the block there was room for");
        assert_eq!(usage.unwritten, 4);
    }

    /// A disk whose first slot cannot be read.
    struct Worn(Memory);

    impl Disk for Worn {
        fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
            match offset < BLOCK_BYTES {
                true => Err(io::Error::other("worn out")),
                false => self.0.read_exact_at(buf, offset),
            }
        }

        fn write_all_at(&self, bytes: &[u8], offset: u64) -> io::Result<()> {
            self.0.write_all_at(bytes, offset)
        }
    }

    /// Every reader has its bytes, whether or not the disk still has them.
    #[test]
    fn a_disk_that_cannot_be_read_fails_no_read() {
        let bytes_kept = 4 * BLOCK_BYTES;
        let cache = Blocks::new(Worn(memory(bytes_kept)), bytes_kept).unwrap();
        let object = File::new("a", 3 * BLOCK_BYTES);
        for _ in 0..3 {
            let mut buf = vec![0; object.size as usize];
            let fetch = |range| Ok(bytes(0, range));
            cache
                .read(&object, 0, &mut buf, 1, &Until::Never, fetch)
                .unwrap();
            assert_eq!(buf, bytes(0, 0..object.size));
        }
        let usage = cache.usage();
        assert_eq!(
            usage.unread, 1,
            "it goes to another slot, and is read there"
        );
        assert_eq!(usage.hits, 5);
    }

    #[test]
    fn runs_are_of_adjacent_blocks() {
        assert_eq!(runs(&[1, 2, 3, 5, 6], u64::MAX), [1..4, 5..7]);
        assert_eq!(runs(&[1, 2, 3, 5], 2), [1..3, 3..4, 5..6]);
        assert!(runs(&[], 2).is_empty());
    }
}
