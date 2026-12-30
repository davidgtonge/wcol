//! A scan's memory: what a [`Config`] reserves, part by part; the budgets and read window a
//! planner sizes from the footer alone; and the checks that a scan's settings and columns can
//! work.

use std::ops::Range;

use crate::arena::Arena;
use crate::codec::{Codec, Decompressor};
use crate::column::{ChunkReader, Dictionaries, IdRoom, Output};
use crate::encoding::{self, Encoding, Physical};
use crate::footer::{self, Footer, Unsupported};
use crate::schedule::{Buffer, Chunk};
use crate::window::Data;
use crate::{codec, fusion, Config, Error, Setting};

/// What [`Scanner::new`] allocates for `config`, exactly: the scan's whole memory.
pub fn bytes_for(footer: &Footer, config: &Config) -> Result<usize, Error> {
    reservation(footer, config).map(|r| r.total())
}

/// What [`Scanner::new`] allocates for `config`, by what holds it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Reservation {
    /// The page arena.
    pub pages: usize,
    /// A row group's dictionaries, their byte-array ends and their acceptance bytes.
    pub dictionaries: usize,
    /// The string buffer.
    pub strings: usize,
    /// Each column's batch of values, ids and present bytes, and the batch selection.
    pub outputs: usize,
    /// The read window's buffers.
    pub reads: usize,
    /// The page header buffer.
    pub header: usize,
    /// Per-column and per-row-group state.
    pub bookkeeping: usize,
    /// The decompressor's ZSTD stream, if a chunk is ZSTD.
    pub decompressor: usize,
}

impl Reservation {
    pub fn total(&self) -> usize {
        [
            self.pages,
            self.dictionaries,
            self.strings,
            self.outputs,
            self.reads,
            self.header,
            self.bookkeeping,
            self.decompressor,
        ]
        .into_iter()
        .fold(0, usize::saturating_add)
    }
}

/// [`bytes_for`], by part.
pub fn reservation(footer: &Footer, config: &Config) -> Result<Reservation, Error> {
    check(footer, config)?;
    let n = config.columns.len();
    let output = |&column: &usize| {
        let (physical, rows) = (physical(footer, column), config.batch_rows);
        Output::bytes_for(physical, rows, id_room(footer, column))
    };
    let sum = |parts: &[usize]| parts.iter().copied().fold(0, usize::saturating_add);
    Ok(Reservation {
        pages: Arena::bytes_for(config.page_bytes, n),
        dictionaries: Dictionaries::bytes_for(config.dictionary_bytes),
        strings: config.string_bytes,
        outputs: sum(&[
            config
                .columns
                .iter()
                .map(output)
                .fold(0, usize::saturating_add),
            // The selection, and the results of rows read past a batch.
            wcol_data::mask::words_for(config.batch_rows).saturating_mul(2 * size_of::<u32>()),
        ]),
        reads: sum(&[
            bytes::<Buffer>(config.window),
            bytes::<Data>(config.window),
            config.window.saturating_mul(config.read_bytes),
        ]),
        header: config.header_bytes,
        bookkeeping: sum(&[
            bytes::<Output>(n),
            bytes::<Range<usize>>(n),
            bytes::<ChunkReader>(n),
            bytes::<fusion::ColumnPlan>(n),
            // The fill order and the load queue.
            bytes::<usize>(n).saturating_mul(2),
            bytes::<Chunk>(n.saturating_mul(config.queued_row_groups)),
            bytes::<usize>(config.queued_row_groups),
        ]),
        decompressor: Decompressor::bytes_for(codecs(footer, &config.columns)),
    })
}

/// Column `column`'s output has room for dictionary ids if its footer says its pages may hold
/// them in a row group that is read: one of some rows.
pub(crate) fn id_room(footer: &Footer, column: usize) -> IdRoom {
    let ids = |g| footer.chunk(g, column).may_use(Encoding::Dictionary);
    match read_row_groups(footer).any(ids) {
        true => IdRoom::Rows,
        false => IdRoom::None,
    }
}

/// The row groups a scan reads: those of some rows.
fn read_row_groups(footer: &Footer) -> impl Iterator<Item = usize> + Clone + '_ {
    (0..footer.row_groups().len()).filter(|&g| footer.row_groups()[g] > 0)
}

fn bytes<T>(len: usize) -> usize {
    len.saturating_mul(size_of::<T>())
}

/// A planned column's physical type: [`check_columns`] found its layout supported.
pub(crate) fn physical(footer: &Footer, column: usize) -> Physical {
    footer.layout(column).expect("checked").physical
}

/// The page arena, dictionary and string budgets a scan of `columns` needs, from the footer
/// alone, as a planner sizes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Budgets {
    pub page_bytes: usize,
    pub dictionary_bytes: usize,
    /// `STRING_BYTES` if some column may claim the string buffer (`string_share`), else 0.
    pub string_bytes: usize,
}

impl Budgets {
    /// What the dictionaries take: their bytes, and an end and an acceptance byte an entry.
    pub fn dictionary_room(self) -> usize {
        Dictionaries::bytes_for(self.dictionary_bytes)
    }
}

/// A scan's string buffer, when it has one. Strings fill a batch before numbers, so a smaller
/// buffer only cuts batches short; it must still hold the longest value in each column's region,
/// which a column whose chunk is no larger than an equal part of it always does. 4 MiB is the rule
/// the examples measured with (`docs/scanner.md`); the footer gives no longest value to size it
/// from.
pub const STRING_BYTES: usize = 4 << 20;

/// A scan's header buffer, which holds a page header cut between two reads. A longer header is
/// an error, and statistics can make a header long, so it is far larger than the test files'
/// largest (70 bytes) and still small beside the rest of a scan.
pub const HEADER_BYTES: usize = 64 << 10;

/// The buffers a scan reads into.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadWindow {
    pub buffers: usize,
    /// The bytes of each.
    pub read_bytes: usize,
}

/// The read window a scan of `columns` needs, within `most`. A read never runs past a run of a
/// row group's chunks adjacent in the file (gaps of at most `gap_bytes`), so no buffer needs more
/// than the longest run, and the window needs no more buffers than all row groups' runs take
/// reads: reading ahead across row groups keeps its concurrency, and a scan with little to read
/// does not hold all of `window`. With nothing to read, one byte of one buffer.
pub fn fit_reads(
    footer: &Footer,
    columns: &[usize],
    most: ReadWindow,
    gap_bytes: u64,
) -> Result<ReadWindow, Error> {
    check_columns(footer, columns)?;
    let runs = |g: usize| {
        let mut spans: Vec<(u64, u64)> = columns
            .iter()
            .map(|&c| footer.chunk(g, c))
            .map(|chunk| (chunk.start, chunk.start.saturating_add(chunk.len)))
            .collect();
        spans.sort_unstable();
        let mut runs: Vec<(u64, u64)> = Vec::with_capacity(spans.len());
        for (start, end) in spans {
            match runs.last_mut() {
                Some(run) if start >= run.1 && start - run.1 <= gap_bytes => run.1 = end,
                _ => runs.push((start, end)),
            }
        }
        runs.into_iter().map(|(start, end)| end - start)
    };
    let longest = read_row_groups(footer).flat_map(runs).max().unwrap_or(1);
    let read_bytes = (most.read_bytes)
        .min(usize::try_from(longest).unwrap_or(usize::MAX))
        .max(1);
    let reads = |g: usize| {
        runs(g)
            .map(|len| usize::try_from(len.div_ceil(read_bytes as u64)).unwrap_or(usize::MAX))
            .fold(0, usize::saturating_add)
    };
    let total = read_row_groups(footer)
        .map(reads)
        .fold(0, usize::saturating_add);
    Ok(ReadWindow {
        buffers: most.buffers.min(total).max(1),
        read_bytes,
    })
}

/// The budgets a scan of `columns` needs in the row group that needs the most, from the footer
/// alone, so that any file the footer describes fits:
///
/// - each page at most its chunk's uncompressed size ([`footer::Chunk::largest_page`]), or twice
///   that where the column's type and the footer allow DELTA_BYTE_ARRAY, whose pages keep their
///   previous value beside them in the arena;
/// - each dictionary at most that size, and at most what its page on disk can decompress to
///   ([`dictionary_bound`]), times how many times its page's size the dictionary budget charges
///   it ([`entry_factor`]).
///
/// Row groups of no rows are not read, so need nothing.
///
/// A page cannot be bounded tighter than its chunk without reading the file, and a chunk holds
/// many pages, so the page budget is loose: a planner with a memory limit may give pages less
/// ([`Action::NeedRoom`](crate::Action::NeedRoom) if one does not fit).
pub fn footer_budgets(footer: &Footer, columns: &[usize]) -> Result<Budgets, Error> {
    budgets(footer, columns, |_| 0)
}

/// The most a scan's budgets may grow to: [`footer_budgets`], where a chunk may also begin with a
/// dictionary that its footer does not list, as Parquet.Net's do ([`Shortage::Ids`]).
///
/// [`Shortage::Ids`]: crate::column::Shortage::Ids
pub fn growth_budgets(footer: &Footer, columns: &[usize]) -> Result<Budgets, Error> {
    budgets(footer, columns, |size| size)
}

/// [`footer_budgets`], with `unlisted` the most a dictionary takes that the footer does not list,
/// in a chunk that decompresses to a size.
fn budgets(
    footer: &Footer,
    columns: &[usize],
    unlisted: impl Fn(usize) -> usize,
) -> Result<Budgets, Error> {
    check_columns(footer, columns)?;
    let mut most = (0usize, 0usize);
    for g in read_row_groups(footer) {
        let mut group = (0usize, 0usize);
        for &c in columns {
            let (chunk, physical) = (footer.chunk(g, c), physical(footer, c));
            let size = usize::try_from(chunk.largest_page()).unwrap_or(usize::MAX);
            let delta = Encoding::DeltaByteArray;
            let delta = encoding::supported(physical, delta) && chunk.may_use(delta);
            let page = size.saturating_mul(if delta { 2 } else { 1 });
            let dictionary = dictionary_bound(chunk, size).unwrap_or_else(|| unlisted(size));
            let dictionary = dictionary.saturating_mul(entry_factor(physical));
            group = (
                group.0.saturating_add(page),
                group.1.saturating_add(dictionary),
            );
        }
        most = (most.0.max(group.0), most.1.max(group.1));
    }
    let claims = |&c: &usize| read_row_groups(footer).any(|g| string_share(footer, g, c).is_some());
    Ok(Budgets {
        page_bytes: most.0,
        dictionary_bytes: most.1,
        string_bytes: if columns.iter().any(claims) {
            STRING_BYTES
        } else {
            0
        },
    })
}

/// The most a chunk's dictionary page can decompress to, given its chunk's decompressed `size`:
/// what its page on disk can decompress to where the footer places it. Without a dictionary
/// offset, a chunk whose data pages may use a dictionary may still begin with one (some writers
/// point the data page offset at it), so it may be the whole chunk; else `None`, as the footer
/// says that there is none.
fn dictionary_bound(chunk: &footer::Chunk, size: usize) -> Option<usize> {
    match chunk.dictionary {
        Some(page) => {
            let most = codec::Codec::from_code(chunk.codec)
                .and_then(|codec| codec.most_decompressed(page));
            Some(most.map_or(size, |most| {
                size.min(usize::try_from(most).unwrap_or(usize::MAX))
            }))
        }
        None => chunk.may_use(Encoding::Dictionary).then_some(size),
    }
}

/// How many times its page's size a dictionary's charge can be: the charge is the larger of
/// that size and 4 bytes an entry, and an entry takes a bit in a PLAIN boolean page, `n` bytes
/// for a fixed-length byte array of `n`, and at least 4 bytes for any other type.
fn entry_factor(physical: Physical) -> usize {
    match physical {
        Physical::Boolean => 32,
        Physical::FixedLenByteArray(n) => 4usize.div_ceil(n.max(1)),
        _ => 1,
    }
}

/// Column `column`'s claim on the string buffer in row group `row_group`: its chunk's
/// uncompressed size ([`footer::Chunk::largest_page`]), if its data pages may hold values that are
/// packed rather than lent, as the footer says: a byte array's DELTA_LENGTH_BYTE_ARRAY or
/// DELTA_BYTE_ARRAY values, or any fixed-length array's values. PLAIN byte arrays are lent from
/// their page, and dictionary ids stay ids, so neither claims. A footer that does not say claims.
/// A column with no claim gets no region; a scan in which no column claims any needs no
/// `string_bytes`. Panics if either index is out of range.
pub fn string_share(footer: &Footer, row_group: usize, column: usize) -> Option<u64> {
    let chunk = footer.chunk(row_group, column);
    let packed: &[Encoding] = match footer.layout(column).map(|l| l.physical) {
        Ok(Physical::ByteArray) => &[Encoding::DeltaLengthByteArray, Encoding::DeltaByteArray],
        Ok(Physical::FixedLenByteArray(_)) => &[Encoding::Plain, Encoding::DeltaByteArray],
        _ => &[],
    };
    let claims = packed.iter().any(|&e| chunk.may_use(e));
    claims.then(|| chunk.largest_page())
}

/// Split `bytes` into `regions`, one for each share, back to back: shares of `None` get none.
/// A share no larger than an equal part of `bytes` first gets all of its size: no value is
/// longer than its chunk, so that column always holds its values, however large the others'
/// chunks. The rest goes to every share in proportion to its size, so that their columns fill
/// about the same rows, and the last region ends at `bytes`. Larger shares get no floor, so a
/// file of no small chunks splits by size alone. Allocates nothing given room for every share.
pub(crate) fn split(
    bytes: usize,
    shares: impl Iterator<Item = Option<u64>> + Clone,
    regions: &mut Vec<Range<usize>>,
) {
    let equal = bytes
        .checked_div(shares.clone().flatten().count())
        .unwrap_or(0);
    let floor = |share: Option<u64>| {
        let size = share.and_then(|s| usize::try_from(s).ok());
        size.filter(|&size| size <= equal).unwrap_or(0)
    };
    // At most `bytes`, as each floor is at most an equal part of it.
    let rest = bytes - shares.clone().map(floor).sum::<usize>();
    let total: u128 = shares.clone().flatten().map(u128::from).sum();
    // Sums scaled to below 2^64, so that `rest` times one fits a u128.
    let scale = 64u32.saturating_sub(total.leading_zeros());
    let (mut sum, mut floors, mut start) = (0u128, 0, 0);
    regions.clear();
    regions.extend(shares.map(|share| {
        sum += u128::from(share.unwrap_or(0));
        floors += floor(share);
        // At most `rest`, as `sum` is at most `total`, and all of it at the last share.
        let fraction = (sum >> scale, total >> scale);
        let end = floors
            + (rest as u128 * fraction.0)
                .checked_div(fraction.1)
                .unwrap_or(0) as usize;
        let region = start..end;
        start = end;
        region
    }));
}

/// Check that `config` can work on `footer`'s file, and that every planned column and chunk
/// can be decoded.
pub(crate) fn check(footer: &Footer, config: &Config) -> Result<(), Error> {
    check_columns(footer, &config.columns)?;
    let fail = |setting| Err(Error::Config(setting));
    match config {
        Config { batch_rows: 0, .. } => return fail(Setting::BatchRows),
        Config { window: 0, .. } => return fail(Setting::Window),
        Config { ahead, window, .. } if ahead >= window => return fail(Setting::Ahead),
        Config { read_bytes: 0, .. } => return fail(Setting::ReadBytes),
        Config {
            header_bytes: 0, ..
        } => return fail(Setting::HeaderBytes),
        Config {
            queued_row_groups: 0,
            ..
        } => return fail(Setting::QueuedRowGroups),
        &Config { string_bytes, .. } if u32::try_from(string_bytes).is_err() => {
            return fail(Setting::StringBytes)
        }
        _ => {}
    }
    Ok(())
}

/// Check that this build decompresses every chunk of `columns`, which [`check_columns`] passed.
pub(crate) fn check_decodes(footer: &Footer, columns: &[usize]) -> Result<(), Error> {
    for row_group in 0..footer.row_groups().len() {
        for &column in columns {
            let codec = chunk_codec(footer, row_group, column);
            if !codec.decodes() {
                return Err(Error::Unsupported {
                    column,
                    row_group: Some(row_group),
                    why: Unsupported::NotBuilt(codec),
                });
            }
        }
    }
    Ok(())
}

/// The codecs of `columns`' chunks, which [`check_columns`] passed, in every row group.
pub(crate) fn codecs<'a>(
    footer: &'a Footer,
    columns: &'a [usize],
) -> impl Iterator<Item = Codec> + 'a {
    let row_groups = 0..footer.row_groups().len();
    row_groups.flat_map(move |g| columns.iter().map(move |&c| chunk_codec(footer, g, c)))
}

fn chunk_codec(footer: &Footer, row_group: usize, column: usize) -> Codec {
    Codec::from_code(footer.chunk(row_group, column).codec).expect("checked")
}

/// Check that `columns` are ascending, in the file, and can be decoded in some build, with
/// every chunk.
fn check_columns(footer: &Footer, columns: &[usize]) -> Result<(), Error> {
    let ascending = columns.windows(2).all(|w| w[0] < w[1]);
    if !ascending || columns.last().is_some_and(|&c| c >= footer.leaves().len()) {
        return Err(Error::Config(Setting::Columns));
    }
    for &column in columns {
        let unsupported = |row_group, why| Error::Unsupported {
            column,
            row_group,
            why,
        };
        footer
            .layout(column)
            .map_err(|why| unsupported(None, why))?;
        for row_group in 0..footer.row_groups().len() {
            footer
                .column_type(row_group, column)
                .map_err(|why| unsupported(Some(row_group), why))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
