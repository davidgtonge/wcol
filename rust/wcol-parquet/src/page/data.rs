//! A data page's rows, decoded into a batch, and a dictionary page's entries.

use super::{Data, Levels};
use crate::bytes::take;
use crate::decode;
use crate::delta::{DeltaBytes, DeltaInts, DeltaLengthBytes};
use crate::encoding::{plain, plain_bools, plain_bytes, Encoding, Ids, Physical, RleBools};
use crate::levels::Hybrid;
use crate::Malformed;
use wcol_predicate::mask::filter_word;

/// Where a read puts its rows' values: each slice holds at least the rows asked for. Numbers
/// keep their physical width, booleans a byte each (0 or 1): nothing widens them here.
pub enum Out<'a> {
    Int64(&'a mut [i64]),
    Int32(&'a mut [i32]),
    Bools(&'a mut [u8]),
    Double(&'a mut [f64]),
    Float(&'a mut [f32]),
    /// A dictionary-encoded page's dictionary ids.
    Ids(&'a mut [u32]),
    /// Byte arrays: each row's value appended to `data` after its first `*used` bytes, and its
    /// end there to `ends`. A NULL row is an empty value.
    Bytes {
        ends: &'a mut [u32],
        data: &'a mut [u8],
        used: &'a mut usize,
        /// The last value of a DELTA_BYTE_ARRAY page, kept from read to read for the page: see
        /// [`DeltaBytes::decode`]. The page's size is always enough: a value is a prefix of the
        /// value before it plus a suffix stored in the page, so no value is longer than all the
        /// page's suffixes together.
        previous: &'a mut [u8],
    },
}

/// Where decoding a data page is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DataPage {
    physical: Physical,
    /// Rows not yet read.
    rows: u32,
    definitions: Definitions,
    values: Values,
}

/// A data page's definition levels: which rows are present.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Definitions {
    /// None: the column is required, so every row is present.
    Required,
    V1(Hybrid),
    /// A V2 page's, which hold exactly `nulls` more NULLs.
    V2 {
        levels: Hybrid,
        nulls: u32,
    },
}

/// A page's value decoder.
// Held by value, so that starting a page allocates nothing: 472 bytes for DELTA_BYTE_ARRAY's
// two length buffers, once per column.
#[cfg_attr(
    target_pointer_width = "64",
    expect(
        clippy::large_enum_variant,
        reason = "boxing the large variant would allocate as a page starts"
    )
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Values {
    /// PLAIN fixed-width values or byte arrays, from `at` to `end`.
    Plain {
        at: usize,
        end: usize,
    },
    /// PLAIN booleans, from bit `bit` to byte `end`.
    PlainBools {
        bit: usize,
        end: usize,
    },
    Ids(Ids),
    RleBools(RleBools),
    DeltaInts(DeltaInts),
    DeltaLengthBytes(DeltaLengthBytes),
    DeltaBytes(DeltaBytes),
}

impl Values {
    fn plain(physical: Physical, at: usize, end: usize) -> Self {
        match physical {
            Physical::Boolean => Self::PlainBools { bit: at * 8, end },
            _ => Self::Plain { at, end },
        }
    }
}

impl DataPage {
    /// Begin decoding `page`, decompressed, whose header is `data`. `dictionary` is the
    /// chunk's dictionary size, if it has one.
    pub fn new(page: &[u8], data: Data, dictionary: Option<u32>) -> Result<Self, Malformed> {
        let end = page.len();
        let (definitions, start) = match data.levels {
            Levels::None => (Definitions::Required, data.repetition),
            Levels::V1 => {
                let (levels, stop) = Hybrid::length_prefixed(page, 0, end, 1)?;
                (Definitions::V1(levels), stop)
            }
            Levels::V2 { bytes, nulls } => {
                let end = data.repetition + bytes;
                let levels = Hybrid::new(data.repetition, end, 1)?;
                (Definitions::V2 { levels, nulls }, end)
            }
        };
        let values = match data.encoding {
            Encoding::Plain => Values::plain(data.physical, start, end),
            Encoding::Dictionary => {
                let entries = dictionary.ok_or(Malformed::NoDictionary)?;
                Values::Ids(Ids::new(page, start, end, entries)?)
            }
            Encoding::Rle => Values::RleBools(RleBools::new(page, start, end)?),
            Encoding::DeltaBinaryPacked => Values::DeltaInts(DeltaInts::new(page, start, end)?),
            Encoding::DeltaLengthByteArray => {
                Values::DeltaLengthBytes(DeltaLengthBytes::new(page, start, end)?)
            }
            Encoding::DeltaByteArray => Values::DeltaBytes(DeltaBytes::new(page, start, end)?),
        };
        Ok(Self {
            physical: data.physical,
            rows: data.rows,
            definitions,
            values,
        })
    }

    /// Rows not yet read.
    pub fn rows_left(&self) -> u32 {
        self.rows
    }

    /// Read the next rows, as many as `present` holds or the page has left: whether each is
    /// present (1) or NULL (0) to `present`, and its value to `out`, a NULL row's as zero or
    /// empty. Returns how many rows were read: all of them, except that byte arrays stop
    /// before a value that does not fit `data`.
    ///
    /// Panics if `out` is not what the page decodes to: [`Out::Ids`] for a dictionary-encoded
    /// page, otherwise the column's physical type.
    pub fn read(
        &mut self,
        page: &[u8],
        present: &mut [u8],
        mut out: Out<'_>,
    ) -> Result<usize, Malformed> {
        let rows = present.len().min(self.rows as usize);
        let before = self.definitions;
        let values = read_levels(&mut self.definitions, page, &mut present[..rows])?;
        let base = match &out {
            Out::Bytes { used, .. } => **used,
            _ => 0,
        };
        let decoded = decode(&mut self.values, self.physical, page, values, &mut out)?;
        let rows = if decoded == values {
            rows
        } else {
            // Only byte arrays stop early. Keep the rows before the first value that did not
            // fit, and read their levels again, so that the next read starts at that row.
            let rows = rows_before(&present[..rows], decoded);
            self.definitions = before;
            read_levels(&mut self.definitions, page, &mut present[..rows])?;
            rows
        };
        spread_out(&present[..rows], decoded, base, out);
        self.read_off(rows, decoded)
    }

    /// Pass over the next `rows` rows, as many as the page has left, decoding only what finding
    /// the row after them takes: their levels, and values whose positions are not fixed.
    /// Returns how many rows were passed over. `previous` is as for [`Self::read`]'s
    /// [`Out::Bytes`]: a DELTA_BYTE_ARRAY value may share the one before it.
    pub fn skip(
        &mut self,
        page: &[u8],
        rows: usize,
        previous: &mut [u8],
    ) -> Result<usize, Malformed> {
        let rows = rows.min(self.rows as usize);
        let present = match &mut self.definitions {
            Definitions::Required => rows,
            Definitions::V1(levels) | Definitions::V2 { levels, .. } => levels.skip(page, rows)?,
        };
        skip_values(&mut self.values, self.physical, page, present, previous)?;
        self.read_off(rows, present)
    }

    /// The next rows a consume reads, as many as `present` holds or the page has left: their
    /// levels into `present`. Returns how many rows, and how many of them are present.
    fn levels(&mut self, page: &[u8], present: &mut [u8]) -> Result<(usize, usize), Malformed> {
        let rows = present.len().min(self.rows as usize);
        let n_present = read_levels(&mut self.definitions, page, &mut present[..rows])?;
        Ok((rows, n_present))
    }

    /// Count off `rows` rows read, `decoded` of them present. A V2 page holds no more NULLs
    /// than its header declares as they are read, and no fewer by the end.
    fn read_off(&mut self, rows: usize, decoded: usize) -> Result<usize, Malformed> {
        self.rows -= rows as u32;
        if let Definitions::V2 { nulls, .. } = &mut self.definitions {
            *nulls = nulls
                .checked_sub((rows - decoded) as u32)
                .ok_or(Malformed::NullCount)?;
            if self.rows == 0 && *nulls != 0 {
                return Err(Malformed::NullCount);
            }
        }
        Ok(rows)
    }

    /// PLAIN integers of `W` bytes, tested by `pass` in the page: for each 32 rows, the last
    /// fewer, `emit` gets the first one, a word of which pass, a NULL failing, and how many.
    pub fn consume_plain_ints<const W: usize>(
        &mut self,
        page: &[u8],
        present: &mut [u8],
        pass: impl Fn([u8; W]) -> bool,
        mut emit: impl FnMut(usize, u32, u32),
    ) -> Result<usize, Malformed> {
        let (rows, n_present) = self.levels(page, present)?;
        let (at, end) = plain_values(&mut self.values);
        let (values, _) = take(page, at, end, n_present * W)?.as_chunks::<W>();
        let mut blocks = values.chunks(WORD).map(|block| filter_word(block, &pass));
        if n_present == rows {
            for (row, passed) in (0..rows).step_by(WORD).zip(blocks) {
                emit(row, passed, (rows - row).min(WORD) as u32);
            }
        } else {
            // The values' results, 32 at a time, are dealt out to the rows that have a value.
            let (mut passed, mut held) = (0u64, 0);
            for (row, present) in (0..rows).step_by(WORD).zip(present[..rows].chunks(WORD)) {
                let valued = filter_word(present, |p| p != 0);
                if held < valued.count_ones() {
                    passed |= u64::from(blocks.next().unwrap_or(0)) << held;
                    held += WORD as u32;
                }
                emit(row, deposit(passed as u32, valued), present.len() as u32);
                passed >>= valued.count_ones();
                held -= valued.count_ones();
            }
        }
        self.read_off(rows, n_present)
    }

    /// Dictionary ids: RLE runs, packed blocks, and (for optional columns) NULL rows.
    pub fn consume_dict(
        &mut self,
        page: &[u8],
        present: &mut [u8],
        scratch: &mut [u32],
        mut emit: impl FnMut(DictEmit<'_>),
    ) -> Result<usize, Malformed> {
        let (rows, n_present) = self.levels(page, present)?;
        let ids = match &mut self.values {
            Values::Ids(ids) => ids,
            _ => panic!("dictionary consume on a non-dictionary page"),
        };
        if n_present == rows {
            let mut row = 0usize;
            ids.consume(page, rows, scratch, |op| match op {
                crate::levels::RunEmit::Repeat { value, count } => {
                    emit(DictEmit::Run {
                        row,
                        id: value,
                        count,
                    });
                    row += count as usize;
                }
                crate::levels::RunEmit::Packed(block) => {
                    emit(DictEmit::Block { row, ids: block });
                    row += block.len();
                }
            })?;
        } else {
            let mut dense = 0usize;
            let mut row = 0usize;
            while dense < n_present {
                let take_n = (n_present - dense).min(scratch.len());
                ids.decode(page, &mut scratch[..take_n])?;
                let mut i = 0;
                while i < take_n {
                    while row < rows && present[row] == 0 {
                        emit(DictEmit::Null { row });
                        row += 1;
                    }
                    let start = row;
                    let begin = i;
                    while i < take_n && row < rows && present[row] != 0 {
                        i += 1;
                        row += 1;
                    }
                    emit(DictEmit::Block {
                        row: start,
                        ids: &scratch[begin..i],
                    });
                }
                dense += take_n;
            }
            while row < rows {
                emit(DictEmit::Null { row });
                row += 1;
            }
        }
        self.read_off(rows, n_present)
    }

    /// Whether values are PLAIN BYTE_ARRAY that can be lent from this page.
    /// FIXED_LEN_BYTE_ARRAY stays packed: its decoder is width-based, not length-prefixed.
    pub fn lends_bytes(&self) -> bool {
        self.physical == Physical::ByteArray && matches!(self.values, Values::Plain { .. })
    }

    /// PLAIN BYTE_ARRAY rows as `(row, Option<&[u8]>)` borrowed from the page.
    pub fn consume_plain_bytes(
        &mut self,
        page: &[u8],
        present: &mut [u8],
        mut emit: impl FnMut(usize, Option<&[u8]>),
    ) -> Result<usize, Malformed> {
        let (rows, n_present) = self.levels(page, present)?;
        let (at, end) = plain_values(&mut self.values);
        if matches!(self.definitions, Definitions::Required) {
            let mut row = 0usize;
            decode::plain::byte_arrays(page, at, end, rows, |slice| {
                emit(row, Some(slice));
                row += 1;
            })?;
        } else {
            let mut row = 0usize;
            decode::plain::byte_arrays(page, at, end, n_present, |slice| {
                while row < rows && present[row] == 0 {
                    emit(row, None);
                    row += 1;
                }
                emit(row, Some(slice));
                row += 1;
            })?;
            while row < rows {
                emit(row, None);
                row += 1;
            }
        }
        self.read_off(rows, n_present)
    }
}

/// The rows of a mask word.
const WORD: usize = 32;

/// `bits`, one for each set bit of `valued` in order, moved to those bits, the rest clear: each
/// NULL moves those from its place on up by one, so rows with few NULLs take few steps.
fn deposit(mut bits: u32, valued: u32) -> u32 {
    let mut nulls = !valued;
    while nulls != 0 {
        let null = nulls & nulls.wrapping_neg();
        bits = bits.wrapping_add(bits & null.wrapping_neg());
        nulls ^= null;
    }
    bits
}

/// A PLAIN page's next value and its end. Panics on another encoding: a consume is chosen for
/// its page's encoding.
fn plain_values(values: &mut Values) -> (&mut usize, usize) {
    match values {
        Values::Plain { at, end } => (at, *end),
        _ => unreachable!("a PLAIN consume on a page of another encoding"),
    }
}

/// Dense dictionary-id events. Packed ids are borrowed from the consume scratch.
#[derive(Clone, Copy, Debug)]
pub enum DictEmit<'a> {
    Run { row: usize, id: u32, count: u32 },
    Block { row: usize, ids: &'a [u32] },
    Null { row: usize },
}

/// Decode a dictionary page of `entries` PLAIN values of `physical` type into `out`, whole:
/// byte arrays that do not all fit `data` are `ValueTooLong`. Its size is always enough.
pub fn dictionary(
    page: &[u8],
    physical: Physical,
    entries: u32,
    mut out: Out<'_>,
) -> Result<(), Malformed> {
    let (mut values, n) = (Values::plain(physical, 0, page.len()), entries as usize);
    match decode(&mut values, physical, page, n, &mut out)? {
        decoded if decoded == n => Ok(()),
        _ => Err(Malformed::ValueTooLong),
    }
}

/// Decode the levels of `present.len()` rows into `present`, returning how many are present.
fn read_levels(
    definitions: &mut Definitions,
    page: &[u8],
    present: &mut [u8],
) -> Result<usize, Malformed> {
    match definitions {
        Definitions::Required => present.fill(1),
        Definitions::V1(levels) | Definitions::V2 { levels, .. } => {
            levels.decode_bytes(page, present)?
        }
    }
    Ok(present.iter().map(|&p| usize::from(p)).sum())
}

/// Decode the next `n` values densely into the start of `out`, returning how many: fewer only
/// for byte arrays that do not fit.
fn decode(
    values: &mut Values,
    physical: Physical,
    page: &[u8],
    n: usize,
    out: &mut Out<'_>,
) -> Result<usize, Malformed> {
    use Physical as P;
    match (values, out) {
        (Values::Plain { at, end }, Out::Int32(o)) if physical == P::Int32 => {
            plain(page, at, *end, &mut o[..n], i32::from_le_bytes)?
        }
        (Values::Plain { at, end }, Out::Int64(o)) if physical == P::Int64 => {
            plain(page, at, *end, &mut o[..n], i64::from_le_bytes)?
        }
        (Values::Plain { at, end }, Out::Float(o)) if physical == P::Float => {
            plain(page, at, *end, &mut o[..n], f32::from_le_bytes)?
        }
        (Values::Plain { at, end }, Out::Double(o)) if physical == P::Double => {
            plain(page, at, *end, &mut o[..n], f64::from_le_bytes)?
        }
        (
            Values::Plain { at, end },
            Out::Bytes {
                ends, data, used, ..
            },
        ) if matches!(physical, P::ByteArray | P::FixedLenByteArray(_)) => {
            return plain_bytes(physical, page, at, *end, &mut ends[..n], data, used)
        }
        (Values::PlainBools { bit, end }, Out::Bools(o)) => {
            plain_bools(page, bit, *end, &mut o[..n])?
        }
        (Values::RleBools(d), Out::Bools(o)) => d.decode(page, &mut o[..n])?,
        (Values::Ids(d), Out::Ids(o)) => d.decode(page, &mut o[..n])?,
        // Deltas wrap, so truncating the 64-bit result gives the 32-bit value.
        (Values::DeltaInts(d), Out::Int32(o)) if physical == P::Int32 => {
            d.decode(page, &mut o[..n], |v| v as i32)?
        }
        (Values::DeltaInts(d), Out::Int64(o)) if physical == P::Int64 => {
            d.decode(page, &mut o[..n], std::convert::identity)?
        }
        (
            Values::DeltaLengthBytes(d),
            Out::Bytes {
                ends, data, used, ..
            },
        ) => return d.decode(page, &mut ends[..n], data, used),
        (
            Values::DeltaBytes(d),
            Out::Bytes {
                ends,
                data,
                used,
                previous,
            },
        ) => return d.decode(page, &mut ends[..n], data, used, previous),
        _ => panic!("a page's values cannot go to this output"),
    }
    Ok(n)
}

/// Pass over the next `n` values: fixed-width ones by their width, the rest by decoding what
/// locates the value after them.
fn skip_values(
    values: &mut Values,
    physical: Physical,
    page: &[u8],
    n: usize,
    previous: &mut [u8],
) -> Result<(), Malformed> {
    let fixed = |at: &mut usize, end: usize, width: usize| {
        let len = n.checked_mul(width).ok_or(Malformed::Truncated)?;
        crate::bytes::take(page, at, end, len).map(drop)
    };
    match values {
        Values::Plain { at, end } => match physical {
            Physical::Int32 | Physical::Float => fixed(at, *end, 4),
            Physical::Int64 | Physical::Double => fixed(at, *end, 8),
            Physical::FixedLenByteArray(width) => fixed(at, *end, width),
            Physical::ByteArray => decode::plain::byte_arrays(page, at, *end, n, |_| {}).map(drop),
            Physical::Boolean => unreachable!("PLAIN booleans are bits"),
        },
        Values::PlainBools { bit, end } => {
            let last = *bit + n;
            crate::bytes::take(page, &mut 0, *end, last.div_ceil(8))?;
            *bit = last;
            Ok(())
        }
        Values::Ids(ids) => ids.skip(page, n),
        Values::RleBools(bools) => bools.skip(page, n),
        Values::DeltaInts(ints) => ints.skip(page, n),
        Values::DeltaLengthBytes(bytes) => bytes.skip(page, n),
        Values::DeltaBytes(bytes) => bytes.skip(page, n, previous),
    }
}

/// The rows before the present row whose value is the `k`th (from 0); all of them if there is
/// none.
fn rows_before(present: &[u8], k: usize) -> usize {
    present
        .iter()
        .enumerate()
        .filter(|(_, &p)| p != 0)
        .nth(k)
        .map_or(present.len(), |(row, _)| row)
}

/// Spread the `dense` values at the start of `out` among the rows `present` gives.
fn spread_out(present: &[u8], dense: usize, base: usize, out: Out<'_>) {
    match out {
        Out::Int64(o) => spread(present, o, dense, |_| 0),
        Out::Int32(o) => spread(present, o, dense, |_| 0),
        Out::Bools(o) => spread(present, o, dense, |_| 0),
        Out::Double(o) => spread(present, o, dense, |_| 0.0),
        Out::Float(o) => spread(present, o, dense, |_| 0.0),
        Out::Ids(o) => spread(present, o, dense, |_| 0),
        // A NULL value is empty: it ends where the value before it does. The data buffer is
        // the caller's and bounded by a page, so its offsets fit a `u32`.
        Out::Bytes { ends, .. } => spread(present, ends, dense, |last| last.unwrap_or(base as u32)),
    }
}

/// Move the `dense` values at the start of `values` to their rows, in place: the rows where
/// `present` is 1. A NULL row gets `null` of the last value before it, if any.
///
/// Walking back from the last row, a row's value comes from at or before it, which has not yet
/// been written.
pub(super) fn spread<T: Copy>(
    present: &[u8],
    values: &mut [T],
    dense: usize,
    null: impl Fn(Option<T>) -> T,
) {
    let mut j = dense;
    for row in (0..present.len()).rev() {
        // Every row up to this one is present, so is already in place.
        if j == row + 1 {
            break;
        }
        if present[row] != 0 {
            j -= 1;
            values[row] = values[j];
        } else {
            values[row] = null(j.checked_sub(1).map(|k| values[k]));
        }
    }
}
