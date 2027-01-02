//! Text and binary values, decoded as offsets into the bytes of the rows.

use std::ops::Range;

use wcol_data::error::WcolResult;

use super::{usize_of, Cache, Decoder, Keep, Room, Shape};
use crate::proto::{Message, Scalar};
use crate::segment::{Encoding, Node};
use crate::types::PType;
use crate::{damaged, refused};

/// A view: its value's length, then the value itself if no longer than this, else its first
/// four bytes, its buffer and its place there.
const VIEW: usize = 16;
const INLINED: usize = 12;
/// FSST's code before a byte that no symbol stands for, and so the most symbols there are.
const ESCAPE: u8 = 255;
/// Rows dropped together whose codes are passed over: of about 20 codes each, they are more than
/// the block of 1,024 that is unpacked whole.
const CODES_GAP: usize = 64;

/// Decoded rows: row `r` is `bytes[offsets[r]..offsets[r + 1]]`.
pub(crate) struct Text {
    pub offsets: Vec<u32>,
    pub bytes: Vec<u8>,
    pub present: Vec<u8>,
}

impl Default for Text {
    fn default() -> Self {
        Self {
            offsets: vec![0],
            bytes: Vec::new(),
            present: Vec::new(),
        }
    }
}

impl Text {
    pub fn clear(&mut self) {
        self.offsets.truncate(1);
        self.bytes.clear();
        self.present.clear();
    }

    /// Takes room for `more` bytes of values, which the caller is to append.
    fn reserve(&mut self, more: u64, room: &Room) -> WcolResult<()> {
        let more = usize::try_from(more).unwrap_or(usize::MAX);
        room.take(more, "text")?;
        self.bytes.reserve(more);
        Ok(())
    }

    /// Ends a row, whose bytes are those appended since the last.
    fn end(&mut self, present: bool) -> WcolResult<()> {
        let end = u32::try_from(self.bytes.len())
            .map_err(|_| refused("more than 4 GiB of text at once"))?;
        self.offsets.push(end);
        self.present.push(u8::from(present));
        Ok(())
    }

    fn push(&mut self, value: Option<&[u8]>, room: &Room) -> WcolResult<()> {
        if let Some(value) = value {
            self.reserve(value.len() as u64, room)?;
            self.bytes.extend_from_slice(value);
        }
        self.end(value.is_some())
    }

    pub fn row(&self, row: usize) -> Option<&[u8]> {
        (self.present[row] != 0)
            .then(|| &self.bytes[self.offsets[row] as usize..self.offsets[row + 1] as usize])
    }

    /// Appends `source`'s rows that `rows` names, NULL where `valid` says so or `keep` drops them.
    pub fn gather<T: Copy + Into<u64>>(
        &mut self,
        source: &Text,
        rows: &[T],
        valid: Option<&[u8]>,
        keep: Keep<'_>,
        room: &Room,
    ) -> WcolResult<()> {
        for (i, &row) in rows.iter().enumerate() {
            if !keep.has(i) || valid.is_some_and(|valid| valid[i] == 0) {
                self.push(None, room)?;
                continue;
            }
            let row = usize_of(row.into())?;
            if row >= source.present.len() {
                return Err(damaged("a code past its dictionary"));
            }
            self.push(source.row(row), room)?;
        }
        Ok(())
    }
}

/// The codes of a `vortex.dict` of text.
pub(crate) struct Coded<'a> {
    pub codes: Node<'a>,
    pub ptype: PType,
    pub shape: Shape,
    /// The dictionary's entries.
    len: usize,
}

impl<'a> Coded<'a> {
    pub fn of(decoder: Decoder<'a>, node: Node<'a>, shape: Shape) -> WcolResult<Self> {
        let metadata = Message(node.metadata);
        let ptype = PType::from_code(metadata.uint(2)?)?;
        if !ptype.is_unsigned() {
            return Err(refused("a dictionary of signed codes"));
        }
        let nullable = metadata.field(3)?.map_or(Ok(shape.nullable), |_| {
            metadata.uint(3).map(|flag| flag != 0)
        })?;
        Ok(Self {
            codes: decoder.child(node, 0)?,
            ptype,
            shape: Shape {
                len: shape.len,
                nullable,
            },
            len: usize_of(metadata.uint(1)?)?,
        })
    }

    /// The entries of `node`, whose codes these are, decoded once into `cache`.
    pub fn entries<'c>(
        &self,
        decoder: Decoder<'a>,
        node: Node<'a>,
        shape: Shape,
        cache: &'c mut Cache<Text>,
    ) -> WcolResult<&'c Text> {
        if !cache.contains_key(&node.key()) {
            // An offset and a presence for each entry, before its bytes.
            let len = self.len;
            let fixed = len.saturating_mul(5);
            decoder.room.take(fixed, "a dictionary")?;
            let mut values = Text::default();
            let of = Shape { len, ..shape };
            let child = decoder.child(node, 1)?;
            text(decoder, child, of, 0..len, Keep::ALL, &mut values, cache)?;
            cache.insert(node.key(), values);
        }
        Ok(&cache[&node.key()])
    }
}

/// The sum of the decoded lengths of the rows kept.
fn total(lengths: &[u64], keep: Keep<'_>) -> u64 {
    let kept = lengths.iter().enumerate().filter(|&(i, _)| keep.has(i));
    kept.fold(0, |sum, (_, &len)| sum.saturating_add(len))
}

/// Appends rows `range` of the array `node` to `out`. Those that `keep` drops are NULL, and their
/// text is not decoded.
pub(crate) fn text<'a>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    shape: Shape,
    range: Range<usize>,
    keep: Keep<'_>,
    out: &mut Text,
    cache: &mut Cache<Text>,
) -> WcolResult<()> {
    if range.start > range.end || range.end > shape.len {
        return Err(damaged("rows past an array's end"));
    }
    match node.encoding {
        Encoding::VarBin => var_bin(decoder, node, shape, range, keep, out),
        Encoding::VarBinView => views(decoder, node, shape, range, keep, out),
        Encoding::Fsst => fsst(decoder, node, shape, range, keep, out),
        Encoding::OnPair => on_pair(decoder, node, shape, range, keep, out, cache),
        Encoding::Constant => {
            let value = match decoder.scalar(decoder.buffer(node, 0)?)? {
                Scalar::Bytes(bytes) => Some(bytes),
                Scalar::Null if shape.nullable => None,
                _ => return Err(damaged("a constant of another type than its array")),
            };
            (0..range.len()).try_for_each(|i| out.push(value.filter(|_| keep.has(i)), decoder.room))
        }
        Encoding::Dict => {
            let coded = Coded::of(decoder, node, shape)?;
            let mut codes = super::Out::<u64>::default();
            super::numbers(
                decoder,
                coded.codes,
                coded.ptype,
                coded.shape,
                range,
                &mut codes,
                &mut Cache::new(),
            )?;
            let entries = coded.entries(decoder, node, shape, cache)?;
            out.gather(
                entries,
                &codes.values,
                Some(&codes.present),
                keep,
                decoder.room,
            )
        }
        Encoding::RunEnd => {
            let (runs, lengths) = decoder.runs(node, range)?;
            let rows = lengths.iter().enumerate();
            let rows = rows.flat_map(|(run, &rows)| std::iter::repeat_n(run as u32, rows));
            let rows: Vec<u32> = rows.collect();
            let len = usize_of(Message(node.metadata).uint(2)?)?;
            let mut values = Text::default();
            let child = decoder.child(node, 1)?;
            text(
                decoder,
                child,
                Shape { len, ..shape },
                runs,
                Keep::ALL,
                &mut values,
                cache,
            )?;
            out.gather(&values, &rows, None, keep, decoder.room)?;
            decoder.room.give(values.bytes.len());
            Ok(())
        }
        Encoding::Sparse => {
            let metadata = Message(node.metadata)
                .message(1)?
                .ok_or_else(|| damaged("a sparse array without patches"))?;
            let fill = match decoder.scalar(decoder.buffer(node, 0)?)? {
                Scalar::Bytes(bytes) => Some(bytes),
                Scalar::Null if shape.nullable => None,
                _ => return Err(damaged("a fill of another type than its array")),
            };
            let rows = range.len();
            let patches = decoder.patches(node, 0, metadata, shape, range)?;
            let mut values = Text::default();
            let of = Shape {
                len: patches.len,
                ..shape
            };
            let child = decoder.child(node, patches.values)?;
            text(
                decoder,
                child,
                of,
                patches.which,
                Keep::ALL,
                &mut values,
                cache,
            )?;
            let mut next = 0;
            for row in 0..rows {
                let value = if patches.rows.get(next) == Some(&row) {
                    next += 1;
                    values.row(next - 1)
                } else {
                    fill
                };
                out.push(value.filter(|_| keep.has(row)), decoder.room)?;
            }
            if next != patches.rows.len() {
                return Err(damaged("patches out of order"));
            }
            decoder.room.give(values.bytes.len());
            Ok(())
        }
        _ => Err(damaged("text held as numbers")),
    }
}

fn views<'a>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    shape: Shape,
    range: Range<usize>,
    keep: Keep<'_>,
    out: &mut Text,
) -> WcolResult<()> {
    // The buffers of the long values, then the views.
    let data = node.buffers().checked_sub(1);
    let data = data.ok_or_else(|| damaged("views without a buffer"))?;
    let views = decoder.buffer(node, data)?;
    if shape.len.checked_mul(VIEW) != Some(views.len()) {
        return Err(damaged("a buffer of another length than its array"));
    }
    let valid = decoder.validity(node, 0, shape, range.clone())?;
    let word = |view: &[u8], at: usize| {
        u32::from_le_bytes([view[at], view[at + 1], view[at + 2], view[at + 3]]) as usize
    };
    for (i, view) in views[range.start * VIEW..range.end * VIEW]
        .chunks_exact(VIEW)
        .enumerate()
    {
        if !keep.has(i) || valid.as_ref().is_some_and(|valid| valid[i] == 0) {
            out.push(None, decoder.room)?;
            continue;
        }
        let len = word(view, 0);
        let value = if len <= INLINED {
            &view[4..4 + len]
        } else {
            let (buffer, offset) = (word(view, 8), word(view, 12));
            if buffer >= data {
                return Err(damaged("a view of no buffer"));
            }
            offset
                .checked_add(len)
                .and_then(|end| decoder.buffer(node, buffer).ok()?.get(offset..end))
                .ok_or_else(|| damaged("a view past its buffer"))?
        };
        out.push(Some(value), decoder.room)?;
    }
    Ok(())
}

/// A range of the rows' places in a stream of codes: one more offset than rows.
fn code_offsets<'a>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    child: usize,
    ptype: PType,
    shape: Shape,
    range: Range<usize>,
) -> WcolResult<Vec<u64>> {
    let len = shape
        .len
        .checked_add(1)
        .ok_or_else(|| damaged("too many rows"))?;
    let child = decoder.child(node, child)?;
    let offsets = decoder.indices(child, ptype, len, range.start..range.end + 1)?;
    if offsets.windows(2).any(|pair| pair[0] > pair[1]) {
        return Err(damaged("offsets out of order"));
    }
    Ok(offsets)
}

/// Offsets into one buffer of bytes.
fn var_bin<'a>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    shape: Shape,
    range: Range<usize>,
    keep: Keep<'_>,
    out: &mut Text,
) -> WcolResult<()> {
    let bytes = decoder.buffer(node, 0)?;
    let ptype = PType::from_code(Message(node.metadata).uint(1)?)?;
    let len = shape
        .len
        .checked_add(1)
        .ok_or_else(|| damaged("too many rows"))?;
    // The offsets may be signed: none is negative.
    let mut offsets = super::Out::<u64>::default();
    let of = Shape {
        len,
        nullable: false,
    };
    let child = decoder.child(node, 0)?;
    super::numbers(
        decoder,
        child,
        ptype,
        of,
        range.start..range.end + 1,
        &mut offsets,
        &mut Cache::new(),
    )?;
    let valid = decoder.validity(node, 1, shape, range)?;
    for (i, place) in offsets.values.windows(2).enumerate() {
        if !keep.has(i) || valid.as_ref().is_some_and(|valid| valid[i] == 0) {
            out.push(None, decoder.room)?;
            continue;
        }
        let value = usize_of(place[0])
            .ok()
            .zip(usize_of(place[1]).ok())
            .and_then(|(from, to)| bytes.get(from..to))
            .ok_or_else(|| damaged("offsets past their buffer"))?;
        out.push(Some(value), decoder.room)?;
    }
    Ok(())
}

fn fsst<'a>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    shape: Shape,
    range: Range<usize>,
    keep: Keep<'_>,
    out: &mut Text,
) -> WcolResult<()> {
    // The older form keeps the codes in a child, with two buffers here.
    if node.buffers() != 3 {
        return Err(refused("FSST of other than three buffers"));
    }
    let symbols = decoder.buffer(node, 0)?;
    let widths = decoder.buffer(node, 1)?;
    let codes = decoder.buffer(node, 2)?;
    // The count first: the widths are looked through in each batch.
    if widths.len() > usize::from(ESCAPE)
        || symbols.len() != 8 * widths.len()
        || widths.iter().any(|&width| !(1..=8).contains(&width))
    {
        return Err(damaged("a symbol table of the wrong shape"));
    }
    let metadata = Message(node.metadata);
    let lengths_ptype = PType::from_code(metadata.uint(1)?)?;
    let lengths = decoder.child(node, 0)?;
    // Writers give the lengths as signed or unsigned; none is negative.
    let mut decoded = super::Out::<u64>::default();
    let of = Shape {
        len: shape.len,
        nullable: false,
    };
    super::numbers(
        decoder,
        lengths,
        lengths_ptype,
        of,
        range.clone(),
        &mut decoded,
        &mut Cache::new(),
    )?;
    let offsets_ptype = PType::from_code(metadata.uint(2)?)?;
    let offsets = code_offsets(decoder, node, 1, offsets_ptype, shape, range.clone())?;
    let valid = decoder.validity(node, 2, shape, range)?;
    out.reserve(total(&decoded.values, keep), decoder.room)?;
    for (i, place) in offsets.windows(2).enumerate() {
        if !keep.has(i) || valid.as_ref().is_some_and(|valid| valid[i] == 0) {
            out.push(None, decoder.room)?;
            continue;
        }
        let mut row = usize_of(place[0])
            .ok()
            .zip(usize_of(place[1]).ok())
            .and_then(|(from, to)| codes.get(from..to))
            .ok_or_else(|| damaged("codes past their buffer"))?;
        let end = usize_of(decoded.values[i])
            .ok()
            .and_then(|len| out.bytes.len().checked_add(len))
            .ok_or_else(|| damaged("a value too long"))?;
        while let Some((&code, rest)) = row.split_first() {
            if code == ESCAPE {
                let (&byte, rest) = rest
                    .split_first()
                    .ok_or_else(|| damaged("an escape without its byte"))?;
                out.bytes.push(byte);
                row = rest;
            } else {
                let code = usize::from(code);
                let width = *widths
                    .get(code)
                    .ok_or_else(|| damaged("a code past the symbol table"))?;
                out.bytes
                    .extend_from_slice(&symbols[8 * code..8 * code + usize::from(width)]);
                row = rest;
            }
            if out.bytes.len() > end {
                break;
            }
        }
        if out.bytes.len() != end {
            return Err(damaged("a value of another length than said"));
        }
        out.end(true)?;
    }
    Ok(())
}

/// What a token is copied as, if it is no longer: the most that the writer's are.
const TOKEN: usize = 16;

/// The tokens of an OnPair array as texts, with [`TOKEN`] bytes held from the start of each on.
fn tokens<'a>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    ptype: PType,
    count: usize,
) -> WcolResult<Text> {
    let held = decoder.buffer(node, 0)?;
    let taken = held.len().saturating_add(TOKEN).saturating_add(5 * count);
    decoder.room.take(taken, "text")?;
    let places = decoder.indices(decoder.child(node, 0)?, ptype, count + 1, 0..count + 1)?;
    if places.windows(2).any(|pair| pair[0] > pair[1])
        || places.last().is_some_and(|&end| end > held.len() as u64)
    {
        return Err(damaged("tokens past their buffer"));
    }
    let place = |place| u32::try_from(place).map_err(|_| refused("more than 4 GiB of tokens"));
    let mut bytes = Vec::with_capacity(held.len() + TOKEN);
    bytes.extend_from_slice(held);
    bytes.resize(held.len() + TOKEN, 0);
    Ok(Text {
        offsets: places.into_iter().map(place).collect::<WcolResult<_>>()?,
        bytes,
        present: vec![1; count],
    })
}

fn on_pair<'a>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    shape: Shape,
    range: Range<usize>,
    keep: Keep<'_>,
    out: &mut Text,
    cache: &mut Cache<Text>,
) -> WcolResult<()> {
    let metadata = Message(node.metadata);
    let ptype = |number| PType::from_code(metadata.uint(number)?);
    // A token's number is 16 bits.
    let count = usize_of(metadata.uint(3)?)?;
    if count > 1 << 16 {
        return Err(damaged("too many tokens"));
    }
    let tokens = match cache.remove(&node.key()) {
        Some(tokens) => tokens,
        None => tokens(decoder, node, ptype(5)?, count)?,
    };
    let whole = range.len() == shape.len;
    on_pair_rows(decoder, node, shape, range, keep, &tokens, out)?;
    if whole {
        decoder.room.give(tokens.bytes.len() + 5 * count);
    } else {
        cache.insert(node.key(), tokens);
    }
    Ok(())
}

fn on_pair_rows<'a>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    shape: Shape,
    range: Range<usize>,
    keep: Keep<'_>,
    tokens: &Text,
    out: &mut Text,
) -> WcolResult<()> {
    let metadata = Message(node.metadata);
    let ptype = |number| PType::from_code(metadata.uint(number)?);
    let offsets = code_offsets(decoder, node, 2, ptype(7)?, shape, range.clone())?;
    let mut lengths = super::Out::<u64>::default();
    let of = Shape {
        len: shape.len,
        nullable: false,
    };
    super::numbers(
        decoder,
        decoder.child(node, 3)?,
        ptype(1)?,
        of,
        range.clone(),
        &mut lengths,
        &mut Cache::new(),
    )?;
    let valid = decoder.validity(node, 4, shape, range)?;

    let count = usize_of(metadata.uint(4)?)?;
    let codes_ptype = ptype(6)?;
    if !matches!(codes_ptype, PType::U8 | PType::U16) {
        return Err(damaged("codes wider than a token's number"));
    }
    let of = Shape {
        len: count,
        nullable: false,
    };
    let stream = decoder.child(node, 1)?;
    // The rows' bytes, and what the last token's copy may write past them.
    let text = total(&lengths.values, keep);
    out.reserve(text, decoder.room)?;
    let (mut at, rows) = (out.bytes.len(), out.present.len());
    let most = at + usize_of(text)?;
    if u32::try_from(most).is_err() {
        return Err(refused("more than 4 GiB of text at once"));
    }
    out.bytes.resize(most + TOKEN, 0);
    let mut codes = super::Out::<u16>::default();
    for run in keep.runs(lengths.values.len(), CODES_GAP) {
        out.offsets.resize(rows + run.start + 1, at as u32);
        out.present.resize(rows + run.start, 0);
        let (from, to) = (offsets[run.start], offsets[run.end]);
        // No token is empty, so rows have no more codes than bytes.
        if to > count as u64 || to - from > total(&lengths.values[run.clone()], Keep::ALL) {
            return Err(damaged("more codes than the values can hold"));
        }
        // A value and a presence for each code while they are turned into their tokens.
        let held = usize_of(to - from)?.saturating_mul(3);
        decoder.room.take(held, "text")?;
        codes.clear();
        super::numbers(
            decoder,
            stream,
            codes_ptype,
            of,
            usize_of(from)?..usize_of(to)?,
            &mut codes,
            &mut Cache::new(),
        )?;
        for i in run {
            let present = keep.has(i) && valid.as_ref().is_none_or(|valid| valid[i] != 0);
            if present {
                // `text` counts each row kept, so its end is within the bytes.
                let end = at + usize_of(lengths.values[i])?;
                let row = (offsets[i] - from) as usize..(offsets[i + 1] - from) as usize;
                at = join(
                    &codes.values[row],
                    tokens,
                    &mut out.bytes[..end + TOKEN],
                    at,
                )?;
                if at != end {
                    return Err(damaged("a value of another length than said"));
                }
            }
            out.offsets.push(at as u32);
            out.present.push(u8::from(present));
        }
        decoder.room.give(held);
    }
    out.offsets
        .resize(rows + lengths.values.len() + 1, at as u32);
    out.present.resize(rows + lengths.values.len(), 0);
    out.bytes.truncate(at);
    Ok(())
}

/// Writes the tokens of `codes` to `out` from `at` on, up to [`TOKEN`] bytes before its end, and
/// returns where they end. A call to copy so few bytes takes longer than to copy them, so a token is
/// copied as [`TOKEN`] bytes, of which the next overwrites those past its end.
fn join(codes: &[u16], tokens: &Text, out: &mut [u8], mut at: usize) -> WcolResult<usize> {
    let end = out.len() - TOKEN;
    for &code in codes {
        let code = usize::from(code);
        let Some(&[from, to]) = tokens.offsets.get(code..code + 2) else {
            return Err(damaged("a code past the tokens"));
        };
        let (from, len) = (from as usize, (to - from) as usize);
        if len > end - at {
            return Err(damaged("a value of another length than said"));
        }
        if len <= TOKEN {
            out[at..at + TOKEN].copy_from_slice(&tokens.bytes[from..from + TOKEN]);
        } else {
            out[at..at + len].copy_from_slice(&tokens.bytes[from..from + len]);
        }
        at += len;
    }
    Ok(at)
}
