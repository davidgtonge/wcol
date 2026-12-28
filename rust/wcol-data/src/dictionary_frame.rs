//! WCS1 dictionary payloads: a dictionary sent as bounded chunks, each appending entries
//! `[start_index, start_index + count)` to the receiver's table for `(scope, column)`.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use crate::catalog::PhysicalType;
use crate::error::{ErrorClass, WcolError, WcolResult};
use crate::{DictEntries, Entries};

/// Type tag at byte 12. Tags 0 and 1 were whole-dictionary payloads nothing sends any more.
const DICT_TAG_AT: usize = 12;
const DICT_PAYLOAD_BYTES: u8 = 2;
const DICT_PAYLOAD_NUMERIC: u8 = 3;
/// String body starts here: scope, column, start_index, tag, count.
const DICT_HEADER: usize = 17;
/// Before each text of a string body: its length.
const DICT_TEXT_LEN: usize = 4;
const DICT_NUMERIC_BODY: usize = 19;

/// The column of a scope that a dictionary on the wire is of: its frames name both.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ScopedColumn {
    pub scope: u32,
    pub column: u32,
}

/// The dictionaries a stream's frames have given its reader.
pub(crate) type Dictionaries = HashMap<ScopedColumn, DictEntries>;

/// A dictionary chunk laid out: the entries it holds and its payload's length.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Chunk {
    pub entries: Range<usize>,
    pub bytes: usize,
}

/// Whether a chunk of at most `max_payload` holds each of `entries` from entry `from`. It reads
/// nothing but their ends, in vector lanes, as it asks of every entry a scan sends.
pub(crate) fn chunks_hold(entries: Entries<'_>, from: usize, max_payload: usize) -> bool {
    let Entries::Bytes(ends, _) = entries else {
        return true;
    };
    let first = if from == 0 { ends.first() } else { None };
    let longest = ends[from.saturating_sub(1)..]
        .windows(2)
        .map(|ends| ends[1].wrapping_sub(ends[0]))
        .fold(first.map_or(0, |&end| end), u32::max);
    longest as usize <= max_payload.saturating_sub(DICT_HEADER + DICT_TEXT_LEN)
}

/// The chunk of `dict`, `of`'s, from entry `from` that holds as many entries as fit
/// `max_payload`. A dictionary is at least one chunk, as a batch is at least one frame: the
/// receiver decodes ids against it, so an empty one goes as a chunk of no entries. An entry no
/// chunk holds is a fatal error.
pub(crate) fn dictionary_chunk(
    of: ScopedColumn,
    dict: &DictEntries,
    from: usize,
    max_payload: usize,
) -> WcolResult<Chunk> {
    let entries = dict.as_entries();
    let total = entries.len();
    if from > total {
        return Err(WcolError::from("dictionary from_entry out of range"));
    }
    // An entry no frame holds is WCOL's limit on valid data.
    let too_large = |entry: usize| {
        let entry = format!(
            "a value of column {} takes {entry} bytes, more than the {max_payload} WCOL can send \
             in one frame",
            of.column
        );
        WcolError::new(ErrorClass::Refused, entry)
    };
    let (end, bytes) = match numeric(entries) {
        Some((_, width, _)) => {
            let fit = max_payload.saturating_sub(DICT_NUMERIC_BODY) / width;
            if fit == 0 {
                return Err(too_large(DICT_NUMERIC_BODY + width));
            }
            let end = total.min(from + fit);
            (end, DICT_NUMERIC_BODY + (end - from) * width)
        }
        None => {
            let (mut end, mut bytes) = (from, DICT_HEADER);
            while end < total {
                let entry = DICT_TEXT_LEN + entries.held_bytes(end)?.len();
                if bytes + entry > max_payload {
                    break;
                }
                (end, bytes) = (end + 1, bytes + entry);
            }
            if end == from && from < total {
                return Err(too_large(
                    DICT_HEADER + DICT_TEXT_LEN + entries.held_bytes(from)?.len(),
                ));
            }
            (end, bytes)
        }
    };
    Ok(Chunk {
        entries: from..end,
        bytes,
    })
}

/// Write `entries` of `dict`, `of`'s, as one chunk filling `out`, numbered from
/// `entries.start + base`: a partition stream sends a subset of the scan's dictionary as chunks
/// of its own numbering.
pub(crate) fn write_dictionary_chunk(
    of: ScopedColumn,
    dict: &DictEntries,
    entries: Range<usize>,
    base: usize,
    out: &mut [u8],
) -> WcolResult<()> {
    let start = u32::try_from(entries.start + base)
        .map_err(|_| WcolError::from("dictionary start index overflow"))?;
    out[0..4].copy_from_slice(&of.scope.to_le_bytes());
    out[4..8].copy_from_slice(&of.column.to_le_bytes());
    out[8..12].copy_from_slice(&start.to_le_bytes());
    // Within a payload.
    out[13..17].copy_from_slice(&(entries.len() as u32).to_le_bytes());
    let all = dict.as_entries();
    match numeric(all) {
        Some((physical, width, raw)) => {
            out[DICT_TAG_AT] = DICT_PAYLOAD_NUMERIC;
            out[17] = physical.code() as u8;
            out[18] = width as u8;
            out[DICT_NUMERIC_BODY..]
                .copy_from_slice(&raw[entries.start * width..entries.end * width]);
        }
        None => {
            out[DICT_TAG_AT] = DICT_PAYLOAD_BYTES;
            let mut at = DICT_HEADER;
            for index in entries {
                let value = all.held_bytes(index)?;
                out[at..at + 4].copy_from_slice(&(value.len() as u32).to_le_bytes());
                out[at + 4..at + 4 + value.len()].copy_from_slice(value);
                at += 4 + value.len();
            }
        }
    }
    Ok(())
}

/// A numeric dictionary's Parquet physical type, width and entries: numbers travel at their
/// Parquet width. `None` for byte entries.
fn numeric(entries: Entries<'_>) -> Option<(PhysicalType, usize, &[u8])> {
    match entries {
        Entries::Bytes(..) => None,
        Entries::Bools(raw) => Some((PhysicalType::Boolean, 1, raw)),
        Entries::Int32(raw) => Some((PhysicalType::Int32, 4, raw)),
        Entries::Int64(raw) => Some((PhysicalType::Int64, 8, raw)),
        Entries::Float(raw) => Some((PhysicalType::Float, 4, raw)),
        Entries::Double(raw) => Some((PhysicalType::Double, 8, raw)),
    }
}

/// Apply one dictionary frame payload into `dicts`.
pub(crate) fn apply_dictionary_payload(dicts: &mut Dictionaries, payload: &[u8]) -> WcolResult<()> {
    let chunk = decode_dictionary_chunk(payload)?;
    match dicts.get_mut(&chunk.of) {
        None => {
            if chunk.start_index != 0 {
                return Err(WcolError::from("wcs: dictionary chunk gap at stream start"));
            }
            dicts.insert(chunk.of, chunk.entries);
        }
        Some(existing) => merge_dictionary_chunk(existing, &chunk)?,
    }
    Ok(())
}

/// Parsed dictionary payload before merge into a stream-scoped table.
struct DictionaryChunk {
    of: ScopedColumn,
    start_index: u32,
    entries: DictEntries,
}

fn merge_dictionary_chunk(existing: &mut DictEntries, chunk: &DictionaryChunk) -> WcolResult<()> {
    if chunk.start_index as usize != existing.as_entries().len() {
        return Err(WcolError::from("wcs: dictionary chunk gap"));
    }
    let append = |into: &mut Arc<Vec<u8>>, from: &[u8]| {
        let into = Arc::make_mut(into);
        reserve_doubling(into, from.len());
        into.extend_from_slice(from);
    };
    match (existing, &chunk.entries) {
        (DictEntries::Bools(into), DictEntries::Bools(from))
        | (DictEntries::Int32(into), DictEntries::Int32(from))
        | (DictEntries::Int64(into), DictEntries::Int64(from))
        | (DictEntries::Float(into), DictEntries::Float(from))
        | (DictEntries::Double(into), DictEntries::Double(from)) => append(into, from),
        (
            DictEntries::Bytes { ends, bytes },
            DictEntries::Bytes {
                ends: chunk_ends,
                bytes: chunk_bytes,
            },
        ) => {
            let base = u32::try_from(bytes.len()).map_err(|_| "dictionary too large")?;
            let ends = Arc::make_mut(ends);
            reserve_doubling(ends, chunk_ends.len());
            for &end in chunk_ends.iter() {
                ends.push(base.checked_add(end).ok_or("dictionary too large")?);
            }
            append(bytes, chunk_bytes);
        }
        _ => return Err(WcolError::from("dictionary chunk type mismatch")),
    }
    Ok(())
}

/// Room in `table` for `more` entries: twice its room, or exactly enough if that is more. As
/// `Vec` grows, but stated, so a table's room is at most twice what it holds, which its reader
/// counts ([`crate::RowBatchWcsIngress::dictionary_bytes`]).
fn reserve_doubling<T>(table: &mut Vec<T>, more: usize) {
    let needed = table.len() + more;
    if needed > table.capacity() {
        table.reserve_exact(needed.max(2 * table.capacity()) - table.len());
    }
}

/// The chunk a dictionary frame's `payload` holds: its header, the same for both kinds, then
/// its entries as its tag says they are.
fn decode_dictionary_chunk(payload: &[u8]) -> WcolResult<DictionaryChunk> {
    let (numeric, cut) = match payload.get(DICT_TAG_AT) {
        None => return Err(WcolError::from("truncated dictionary payload")),
        Some(&DICT_PAYLOAD_BYTES) => (false, "truncated dictionary payload"),
        Some(&DICT_PAYLOAD_NUMERIC) => (true, "truncated numeric dictionary"),
        Some(_) => return Err(WcolError::from("unsupported dictionary payload tag")),
    };
    let (header, body) = payload.split_first_chunk::<DICT_HEADER>().ok_or(cut)?;
    let word = |at: usize| u32::from_le_bytes([0, 1, 2, 3].map(|byte| header[at + byte]));
    let count = word(DICT_TAG_AT + 1) as usize;
    Ok(DictionaryChunk {
        of: ScopedColumn {
            scope: word(0),
            column: word(4),
        },
        start_index: word(8),
        entries: match numeric {
            true => decode_numeric_entries(body, count)?,
            false => decode_byte_entries(body, count)?,
        },
    })
}

fn decode_byte_entries(payload: &[u8], count: usize) -> WcolResult<DictEntries> {
    // Every entry has a four-byte length, so the payload bounds the count before allocating.
    if count > payload.len() / 4 {
        return Err(WcolError::from("truncated dictionary string"));
    }
    let mut ends = Vec::with_capacity(count);
    let mut bytes = Vec::new();
    let mut rest = payload;
    for _ in 0..count {
        let entry = rest
            .split_first_chunk()
            .and_then(|(len, after)| after.split_at_checked(u32::from_le_bytes(*len) as usize));
        let Some((entry, after)) = entry else {
            return Err(WcolError::from("truncated dictionary string"));
        };
        bytes.extend_from_slice(entry);
        rest = after;
        ends.push(u32::try_from(bytes.len()).map_err(|_| "dictionary too large")?);
    }
    if !rest.is_empty() {
        return Err(WcolError::from("dictionary payload has trailing bytes"));
    }
    Ok(DictEntries::Bytes {
        ends: Arc::new(ends),
        bytes: Arc::new(bytes),
    })
}

/// Numbers at their Parquet width, as the page held them: the payload is the entries.
fn decode_numeric_entries(payload: &[u8], count: usize) -> WcolResult<DictEntries> {
    if payload.len() < 2 {
        return Err(WcolError::from("truncated numeric dictionary"));
    }
    let physical = PhysicalType::from_code(payload[0].into());
    let width = payload[1] as usize;
    let raw = &payload[2..];
    let wrap: fn(Arc<Vec<u8>>) -> DictEntries = match (physical, width) {
        (Some(PhysicalType::Boolean), 1) => DictEntries::Bools,
        (Some(PhysicalType::Int32), 4) => DictEntries::Int32,
        (Some(PhysicalType::Int64), 8) => DictEntries::Int64,
        (Some(PhysicalType::Float), 4) => DictEntries::Float,
        (Some(PhysicalType::Double), 8) => DictEntries::Double,
        _ => return Err(WcolError::from("unsupported numeric dictionary type")),
    };
    if raw.len()
        != count
            .checked_mul(width)
            .ok_or("numeric dictionary overflow")?
    {
        return Err(WcolError::from("numeric dictionary length mismatch"));
    }
    Ok(wrap(Arc::new(raw.to_vec())))
}

#[cfg(test)]
mod dictionary_frame_tests {
    use super::*;

    const OF: ScopedColumn = ScopedColumn {
        scope: 1,
        column: 7,
    };

    fn encode_dictionary_frames(
        dict: &DictEntries,
        from: usize,
        max_payload: usize,
    ) -> WcolResult<Vec<Vec<u8>>> {
        let mut frames = Vec::new();
        let mut at = from;
        while frames.is_empty() || at < dict.as_entries().len() {
            let chunk = dictionary_chunk(OF, dict, at, max_payload)?;
            let mut frame = vec![0; chunk.bytes];
            write_dictionary_chunk(OF, dict, chunk.entries.clone(), 0, &mut frame)?;
            frames.push(frame);
            at = chunk.entries.end;
        }
        Ok(frames)
    }

    #[test]
    fn chunked_dictionary_round_trips_many_short_strings() {
        let strings: Vec<String> = (0..100_000).map(|index| format!("k{index:06}")).collect();
        let refs: Vec<&str> = strings.iter().map(String::as_str).collect();
        let dict = DictEntries::byte_arrays(&refs);
        let frames = encode_dictionary_frames(&dict, 0, crate::wcs::WCS_MAX_PAYLOAD).unwrap();
        assert!(
            frames.len() > 1,
            "expected multiple frames, got {}",
            frames.len()
        );
        for payload in &frames {
            assert!(payload.len() <= crate::wcs::WCS_MAX_PAYLOAD);
        }
        let mut dicts = Dictionaries::new();
        for payload in frames {
            apply_dictionary_payload(&mut dicts, &payload).unwrap();
        }
        let installed = dicts.get(&OF).unwrap();
        assert_eq!(installed.as_entries().len(), 100_000);
    }

    #[test]
    fn dictionary_extension_chunks_append() {
        let dict = DictEntries::byte_arrays(&["a", "b", "c", "d"]);
        let first = encode_dictionary_frames(&dict, 0, 24).unwrap();
        assert!(first.len() >= 2);
        let mut dicts = Dictionaries::new();
        apply_dictionary_payload(&mut dicts, &first[0]).unwrap();
        assert!(dicts.get(&OF).unwrap().as_entries().len() < 4);
        for payload in &first[1..] {
            apply_dictionary_payload(&mut dicts, payload).unwrap();
        }
        assert_eq!(dicts.get(&OF).unwrap().as_entries().len(), 4);
    }

    /// Every physical width travels as it is, split across frames and appended back.
    #[test]
    fn numeric_dictionaries_round_trip_at_their_width() {
        let bytes = |n: usize| Arc::new((0..n as u8).collect::<Vec<u8>>());
        let cases = [
            DictEntries::Bools(Arc::new((0..40).map(|i| i % 2).collect())),
            DictEntries::Int32(bytes(4 * 9)),
            DictEntries::Int64(bytes(8 * 9)),
            DictEntries::Float(bytes(4 * 9)),
            DictEntries::Double(bytes(8 * 9)),
        ];
        for dict in cases {
            // Room for a few entries a frame, so every dictionary takes several.
            let frames = encode_dictionary_frames(&dict, 0, DICT_NUMERIC_BODY + 16).unwrap();
            assert!(frames.len() > 1);
            let mut dicts = Dictionaries::new();
            for frame in &frames {
                apply_dictionary_payload(&mut dicts, frame).unwrap();
            }
            assert_eq!(dicts[&OF], dict);
        }
    }

    #[test]
    fn tag_is_byte_12_and_whole_dictionary_tags_are_rejected() {
        let dict = DictEntries::byte_arrays(&["ab", "cd"]);
        let mut frame = encode_dictionary_frames(&dict, 0, 64).unwrap().remove(0);
        assert_eq!(frame[DICT_TAG_AT], DICT_PAYLOAD_BYTES);
        for retired in [0, 1] {
            frame[DICT_TAG_AT] = retired;
            assert!(decode_dictionary_chunk(&frame).is_err());
        }
    }

    #[test]
    fn a_count_beyond_the_payload_is_an_error_not_an_allocation() {
        for tag in [DICT_PAYLOAD_BYTES, DICT_PAYLOAD_NUMERIC] {
            let mut frame = vec![0u8; DICT_NUMERIC_BODY];
            frame[DICT_TAG_AT] = tag;
            frame[13..17].copy_from_slice(&u32::MAX.to_le_bytes());
            frame[17] = 2;
            frame[18] = 8;
            assert!(decode_dictionary_chunk(&frame).is_err(), "tag {tag}");
        }
    }

    #[test]
    fn an_entry_no_chunk_holds_is_refused_and_foreseen() {
        const MOST: usize = 64;
        let fits = "x".repeat(MOST - DICT_HEADER - DICT_TEXT_LEN);
        let long = format!("{fits}x");
        let dict = DictEntries::byte_arrays(&["a", &long, &fits]);
        let holds = |from| chunks_hold(dict.as_entries(), from, MOST);
        assert_eq!([0, 1, 2, 3].map(holds), [false, false, true, true]);
        assert_eq!(encode_dictionary_frames(&dict, 2, MOST).unwrap().len(), 1);
        let refused = encode_dictionary_frames(&dict, 0, MOST).unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused);
        assert_eq!(
            refused.as_str(),
            "a value of column 7 takes 65 bytes, more than the 64 WCOL can send in one frame"
        );
    }

    #[test]
    fn a_chunk_of_entries_whose_ends_pass_their_bytes_is_an_error() {
        let dict = DictEntries::Bytes {
            ends: std::sync::Arc::new(vec![9]),
            bytes: std::sync::Arc::new(b"abc".to_vec()),
        };
        let error = dictionary_chunk(OF, &dict, 0, crate::wcs::WCS_MAX_PAYLOAD).unwrap_err();
        assert_eq!(error.class(), ErrorClass::Bug);
        assert_eq!(error.as_str(), "dictionary entry 0 lies outside its bytes");
    }
}
