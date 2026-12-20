//! WCS1 dictionary payloads: a dictionary sent as bounded chunks, each appending entries
//! `[start_index, start_index + count)` to the receiver's table for `(scope, column)`.

use std::ops::Range;
use std::sync::Arc;

use crate::error::{ErrorClass, WcolError, WcolResult};
use crate::{DictEntries, DictionaryValues, Entries};

/// Type tag at byte 12. Tags 0 and 1 were whole-dictionary payloads nothing sends any more.
const DICT_TAG_AT: usize = 12;
const DICT_PAYLOAD_BYTES: u8 = 2;
const DICT_PAYLOAD_NUMERIC: u8 = 3;
/// String body starts here: scope, column, start_index, tag, count.
const DICT_HEADER: usize = 17;
const DICT_NUMERIC_BODY: usize = 19;

/// A dictionary chunk laid out: the entries it holds and its payload's length.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub entries: Range<usize>,
    pub bytes: usize,
}

/// The chunk of `dict` from entry `from` that holds as many entries as fit `max_payload`. A
/// dictionary is at least one chunk, as a batch is at least one frame: the receiver decodes
/// ids against it, so an empty one goes as a chunk of no entries. An entry no chunk holds is a
/// fatal error.
pub fn dictionary_chunk(
    dict: &DictionaryValues,
    from: usize,
    max_payload: usize,
) -> WcolResult<Chunk> {
    let total = dict.entry_count();
    if from > total {
        return Err(WcolError::from("dictionary from_entry out of range"));
    }
    // An entry no frame holds is WCOL's limit on valid data.
    let too_large = || {
        WcolError::new(
            ErrorClass::Refused,
            format!(
            "wcs: dictionary_entry_too_large (scope={} column={} index={from} max={max_payload})",
            dict.scope, dict.column
        ),
        )
    };
    let entries = dict.as_entries();
    let (end, bytes) = match numeric(entries) {
        Some((_, width, _)) => {
            let fit = max_payload.saturating_sub(DICT_NUMERIC_BODY) / width;
            if fit == 0 {
                return Err(too_large());
            }
            let end = total.min(from + fit);
            (end, DICT_NUMERIC_BODY + (end - from) * width)
        }
        None => {
            let (mut end, mut bytes) = (from, DICT_HEADER);
            while end < total {
                let entry = 4 + entries.bytes(end).unwrap_or_default().len();
                if bytes + entry > max_payload {
                    break;
                }
                (end, bytes) = (end + 1, bytes + entry);
            }
            if end == from && from < total {
                return Err(too_large());
            }
            (end, bytes)
        }
    };
    Ok(Chunk {
        entries: from..end,
        bytes,
    })
}

/// Write `entries` of `dict` as one chunk filling `out`, numbered from `entries.start + base`:
/// a partition stream sends a subset of the scan's dictionary as chunks of its own numbering.
pub fn write_dictionary_chunk(
    dict: &DictionaryValues,
    entries: Range<usize>,
    base: usize,
    out: &mut [u8],
) -> WcolResult<()> {
    let start = u32::try_from(entries.start + base)
        .map_err(|_| WcolError::from("dictionary start index overflow"))?;
    out[0..4].copy_from_slice(&dict.scope.to_le_bytes());
    out[4..8].copy_from_slice(&dict.column.to_le_bytes());
    out[8..12].copy_from_slice(&start.to_le_bytes());
    // Within a payload.
    out[13..17].copy_from_slice(&(entries.len() as u32).to_le_bytes());
    let all = dict.as_entries();
    match numeric(all) {
        Some((physical, width, raw)) => {
            out[DICT_TAG_AT] = DICT_PAYLOAD_NUMERIC;
            out[17] = physical;
            out[18] = width as u8;
            out[DICT_NUMERIC_BODY..]
                .copy_from_slice(&raw[entries.start * width..entries.end * width]);
        }
        None => {
            out[DICT_TAG_AT] = DICT_PAYLOAD_BYTES;
            let mut at = DICT_HEADER;
            for index in entries {
                let value = all.bytes(index).unwrap_or_default();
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
fn numeric(entries: Entries<'_>) -> Option<(u8, usize, &[u8])> {
    match entries {
        Entries::Bytes(..) => None,
        Entries::Bools(raw) => Some((0, 1, raw)),
        Entries::Int32(raw) => Some((1, 4, raw)),
        Entries::Int64(raw) => Some((2, 8, raw)),
        Entries::Float(raw) => Some((4, 4, raw)),
        Entries::Double(raw) => Some((5, 8, raw)),
    }
}

/// Apply one dictionary frame payload into `dicts`.
pub fn apply_dictionary_payload(
    dicts: &mut std::collections::HashMap<(u32, u32), DictionaryValues>,
    payload: &[u8],
) -> WcolResult<()> {
    let chunk = decode_dictionary_chunk(payload)?;
    let key = (chunk.scope, chunk.column);
    match dicts.get_mut(&key) {
        None => {
            if chunk.start_index != 0 {
                return Err(WcolError::from("wcs: dictionary chunk gap at stream start"));
            }
            dicts.insert(key, chunk.into_values()?);
        }
        Some(existing) => merge_dictionary_chunk(existing, &chunk)?,
    }
    Ok(())
}

/// Parsed dictionary payload before merge into a stream-scoped table.
pub struct DictionaryChunk {
    pub scope: u32,
    pub column: u32,
    pub start_index: u32,
    pub entries: DictEntries,
}

impl DictionaryChunk {
    pub(crate) fn into_values(self) -> WcolResult<DictionaryValues> {
        Ok(DictionaryValues {
            scope: self.scope,
            column: self.column,
            entries: self.entries,
        })
    }
}

pub fn merge_dictionary_chunk(
    existing: &mut DictionaryValues,
    chunk: &DictionaryChunk,
) -> WcolResult<()> {
    if existing.scope != chunk.scope || existing.column != chunk.column {
        return Err(WcolError::from("dictionary chunk scope mismatch"));
    }
    let start = chunk.start_index as usize;
    let current = existing.entry_count();
    if start != current {
        return Err(WcolError::from("wcs: dictionary chunk gap"));
    }
    let append = |into: &mut Arc<Vec<u8>>, from: &[u8]| {
        let into = Arc::make_mut(into);
        reserve_doubling(into, from.len());
        into.extend_from_slice(from);
    };
    match (&mut existing.entries, &chunk.entries) {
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

pub fn decode_dictionary_chunk(payload: &[u8]) -> WcolResult<DictionaryChunk> {
    match payload.get(DICT_TAG_AT) {
        None => Err(WcolError::from("truncated dictionary payload")),
        Some(&DICT_PAYLOAD_BYTES) => decode_byte_dictionary(payload),
        Some(&DICT_PAYLOAD_NUMERIC) => decode_numeric_dictionary(payload),
        Some(_) => Err(WcolError::from("unsupported dictionary payload tag")),
    }
}

fn decode_byte_dictionary(payload: &[u8]) -> WcolResult<DictionaryChunk> {
    if payload.len() < DICT_HEADER {
        return Err(WcolError::from("truncated dictionary payload"));
    }
    let scope = u32::from_le_bytes(payload[0..4].try_into().unwrap());
    let column = u32::from_le_bytes(payload[4..8].try_into().unwrap());
    let start_index = u32::from_le_bytes(payload[8..12].try_into().unwrap());
    let count = u32::from_le_bytes(payload[13..17].try_into().unwrap()) as usize;
    let entries = decode_byte_entries(&payload[DICT_HEADER..], count)?;
    Ok(DictionaryChunk {
        scope,
        column,
        start_index,
        entries,
    })
}

fn decode_numeric_dictionary(payload: &[u8]) -> WcolResult<DictionaryChunk> {
    if payload.len() < DICT_HEADER + 2 {
        return Err(WcolError::from("truncated numeric dictionary"));
    }
    let scope = u32::from_le_bytes(payload[0..4].try_into().unwrap());
    let column = u32::from_le_bytes(payload[4..8].try_into().unwrap());
    let start_index = u32::from_le_bytes(payload[8..12].try_into().unwrap());
    let count = u32::from_le_bytes(payload[13..17].try_into().unwrap()) as usize;
    let entries = decode_numeric_entries(&payload[17..], count)?;
    Ok(DictionaryChunk {
        scope,
        column,
        start_index,
        entries,
    })
}

fn decode_byte_entries(payload: &[u8], count: usize) -> WcolResult<DictEntries> {
    // Every entry has a four-byte length, so the payload bounds the count before allocating.
    if count > payload.len() / 4 {
        return Err(WcolError::from("truncated dictionary string"));
    }
    let mut ends = Vec::with_capacity(count);
    let mut bytes = Vec::new();
    let mut at = 0usize;
    for _ in 0..count {
        if payload.len() - at < 4 {
            return Err(WcolError::from("truncated dictionary string"));
        }
        let len = u32::from_le_bytes(payload[at..at + 4].try_into().unwrap()) as usize;
        at += 4;
        if payload.len() - at < len {
            return Err(WcolError::from("truncated dictionary string"));
        }
        bytes.extend_from_slice(&payload[at..at + len]);
        at += len;
        ends.push(u32::try_from(bytes.len()).map_err(|_| "dictionary too large")?);
    }
    if at != payload.len() {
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
    let (physical, width) = (payload[0], payload[1] as usize);
    let raw = &payload[2..];
    let wrap: fn(Arc<Vec<u8>>) -> DictEntries = match (physical, width) {
        (0, 1) => DictEntries::Bools,
        (1, 4) => DictEntries::Int32,
        (2, 8) => DictEntries::Int64,
        (4, 4) => DictEntries::Float,
        (5, 8) => DictEntries::Double,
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

    fn encode_dictionary_frames(
        dict: &DictionaryValues,
        from: usize,
        max_payload: usize,
    ) -> WcolResult<Vec<Vec<u8>>> {
        let mut frames = Vec::new();
        let mut at = from;
        while frames.is_empty() || at < dict.entry_count() {
            let chunk = dictionary_chunk(dict, at, max_payload)?;
            let mut frame = vec![0; chunk.bytes];
            write_dictionary_chunk(dict, chunk.entries.clone(), 0, &mut frame)?;
            frames.push(frame);
            at = chunk.entries.end;
        }
        Ok(frames)
    }

    fn byte_dict(values: &[&str]) -> DictionaryValues {
        DictionaryValues {
            scope: 1,
            column: 7,
            entries: DictEntries::byte_arrays(values),
        }
    }

    #[test]
    fn chunked_dictionary_round_trips_many_short_strings() {
        let strings: Vec<String> = (0..100_000).map(|index| format!("k{index:06}")).collect();
        let refs: Vec<&str> = strings.iter().map(String::as_str).collect();
        let dict = byte_dict(&refs);
        let frames = encode_dictionary_frames(&dict, 0, crate::wcs::MAX_WCS_PAYLOAD).unwrap();
        assert!(
            frames.len() > 1,
            "expected multiple frames, got {}",
            frames.len()
        );
        for payload in &frames {
            assert!(payload.len() <= crate::wcs::MAX_WCS_PAYLOAD);
        }
        let mut dicts = std::collections::HashMap::new();
        for payload in frames {
            apply_dictionary_payload(&mut dicts, &payload).unwrap();
        }
        let installed = dicts.get(&(1, 7)).unwrap();
        assert_eq!(installed.entry_count(), 100_000);
    }

    #[test]
    fn dictionary_extension_chunks_append() {
        let dict = byte_dict(&["a", "b", "c", "d"]);
        let first = encode_dictionary_frames(&dict, 0, 24).unwrap();
        assert!(first.len() >= 2);
        let mut dicts = std::collections::HashMap::new();
        apply_dictionary_payload(&mut dicts, &first[0]).unwrap();
        assert!(dicts.get(&(1, 7)).unwrap().entry_count() < 4);
        for payload in &first[1..] {
            apply_dictionary_payload(&mut dicts, payload).unwrap();
        }
        assert_eq!(dicts.get(&(1, 7)).unwrap().entry_count(), 4);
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
        for entries in cases {
            let dict = DictionaryValues {
                scope: 1,
                column: 7,
                entries,
            };
            // Room for a few entries a frame, so every dictionary takes several.
            let frames = encode_dictionary_frames(&dict, 0, DICT_NUMERIC_BODY + 16).unwrap();
            assert!(frames.len() > 1);
            let mut dicts = std::collections::HashMap::new();
            for frame in &frames {
                apply_dictionary_payload(&mut dicts, frame).unwrap();
            }
            assert_eq!(dicts[&(1, 7)], dict);
        }
    }

    #[test]
    fn tag_is_byte_12_and_whole_dictionary_tags_are_rejected() {
        let dict = byte_dict(&["ab", "cd"]);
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
    fn oversized_dictionary_entry_is_explicit() {
        let huge = vec![b'x'; crate::wcs::MAX_WCS_PAYLOAD];
        let dict = byte_dict(&[std::str::from_utf8(&huge).unwrap()]);
        let err = encode_dictionary_frames(&dict, 0, crate::wcs::MAX_WCS_PAYLOAD).unwrap_err();
        assert!(
            err.as_str().contains("dictionary_entry_too_large"),
            "{}",
            err
        );
    }
}
