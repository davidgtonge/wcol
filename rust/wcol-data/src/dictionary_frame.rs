//! WCS1 dictionary payloads: a dictionary sent as bounded chunks, each appending entries
//! `[start_index, start_index + count)` to the receiver's table for `(scope, column)`.

use std::sync::Arc;

use crate::error::{WcolError, WcolResult};
use crate::{DictEntries, DictionaryValues, Entries};

/// Type tag at byte 12. Tags 0 and 1 were whole-dictionary payloads nothing sends any more.
const DICT_TAG_AT: usize = 12;
const DICT_PAYLOAD_STRING_V2: u8 = 2;
const DICT_PAYLOAD_NUMERIC_V2: u8 = 3;
/// String body starts here: scope, column, start_index, tag, count.
const DICT_HEADER_V2: usize = 17;
const DICT_V2_NUMERIC_BODY: usize = 19;

/// Encode dictionary entries `[from_entry..)` into one or more bounded v2 payloads.
pub fn encode_dictionary_frames(
    dict: &DictionaryValues,
    from_entry: usize,
    max_payload: usize,
) -> WcolResult<Vec<Vec<u8>>> {
    let mut frames = Vec::new();
    let mut at = from_entry;
    while let Some((frame, next)) = encode_one_dictionary_frame(dict, at, max_payload)? {
        if next <= at {
            return Err(WcolError::from("wcs: dictionary frame did not advance"));
        }
        frames.push(frame);
        at = next;
    }
    Ok(frames)
}

/// Next dictionary payload and the entry index that follows it.
/// `None` means `from_entry` is already at the end of the dictionary.
pub fn encode_one_dictionary_frame(
    dict: &DictionaryValues,
    from_entry: usize,
    max_payload: usize,
) -> WcolResult<Option<(Vec<u8>, usize)>> {
    if from_entry > dict.entry_count() {
        return Err(WcolError::from("dictionary from_entry out of range"));
    }
    if from_entry == dict.entry_count() {
        return Ok(None);
    }
    if max_payload < DICT_HEADER_V2 + 4 {
        return Err(WcolError::from(
            "wcs: dictionary_chunk_too_large (max_payload too small)",
        ));
    }
    let (scope, column) = (dict.scope, dict.column);
    // Numbers travel at their Parquet width, under their Parquet physical type.
    let numbers = |physical: u8, width: usize, raw: &[u8]| {
        encode_one_numeric_frame(scope, column, physical, width, raw, from_entry, max_payload)
    };
    match dict.as_entries() {
        entries @ Entries::Bytes(..) => {
            encode_one_byte_frame(scope, column, entries, from_entry, max_payload)
        }
        Entries::Bools(raw) => numbers(0, 1, raw),
        Entries::Int32(raw) => numbers(1, 4, raw),
        Entries::Int64(raw) => numbers(2, 8, raw),
        Entries::Float(raw) => numbers(4, 4, raw),
        Entries::Double(raw) => numbers(5, 8, raw),
    }
}

/// Apply one dictionary frame payload into `dicts` (supports v1 full install and v2 chunks).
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

fn encode_one_byte_frame(
    dict_scope: u32,
    dict_id: u32,
    entries: Entries<'_>,
    start: usize,
    max_payload: usize,
) -> WcolResult<Option<(Vec<u8>, usize)>> {
    let total = entries.len();
    if start > total {
        return Err(WcolError::from("dictionary from_entry out of range"));
    }
    if start == total {
        return Ok(None);
    }
    let entry = |index: usize| entries.bytes(index).unwrap_or_default();
    let mut chunk_count = 0usize;
    let mut size = DICT_HEADER_V2;
    while start + chunk_count < total {
        let entry_size = 4 + entry(start + chunk_count).len();
        if chunk_count > 0 && size + entry_size > max_payload {
            break;
        }
        if chunk_count == 0 && size + entry_size > max_payload {
            return Err(WcolError::fatal(format!(
                "wcs: dictionary_entry_too_large (scope={dict_scope} column={dict_id} index={start} encoded={entry_size} max={max_payload})"
            )));
        }
        size += entry_size;
        chunk_count += 1;
    }
    let mut out = vec![0u8; size];
    write_v2_header(
        &mut out,
        dict_scope,
        dict_id,
        start,
        chunk_count,
        DICT_PAYLOAD_STRING_V2,
    );
    let mut at = DICT_HEADER_V2;
    for index in start..start + chunk_count {
        let value = entry(index);
        out[at..at + 4].copy_from_slice(&(value.len() as u32).to_le_bytes());
        at += 4;
        out[at..at + value.len()].copy_from_slice(value);
        at += value.len();
    }
    Ok(Some((out, start + chunk_count)))
}

/// Entries `[start..)` of `raw`, `width` bytes each, under Parquet physical type `physical`,
/// as many as fit `max_payload`.
fn encode_one_numeric_frame(
    dict_scope: u32,
    dict_id: u32,
    physical: u8,
    width: usize,
    raw: &[u8],
    start: usize,
    max_payload: usize,
) -> WcolResult<Option<(Vec<u8>, usize)>> {
    let total_entries = raw.len() / width;
    if start > total_entries {
        return Err(WcolError::from("dictionary from_entry out of range"));
    }
    if start == total_entries {
        return Ok(None);
    }
    if DICT_V2_NUMERIC_BODY + width > max_payload {
        return Err(WcolError::fatal(format!(
            "wcs: dictionary_entry_too_large (scope={dict_scope} column={dict_id} index={start})"
        )));
    }
    let chunk_count = ((max_payload - DICT_V2_NUMERIC_BODY) / width).min(total_entries - start);
    let mut out = vec![0u8; DICT_V2_NUMERIC_BODY + chunk_count * width];
    write_v2_header(
        &mut out,
        dict_scope,
        dict_id,
        start,
        chunk_count,
        DICT_PAYLOAD_NUMERIC_V2,
    );
    out[17] = physical;
    out[18] = width as u8;
    out[DICT_V2_NUMERIC_BODY..].copy_from_slice(&raw[start * width..(start + chunk_count) * width]);
    Ok(Some((out, start + chunk_count)))
}

/// Shift an encoded v2 dictionary chunk's `start_index` by `base`. A partition stream sends
/// a subset of the scan's dictionary as chunks of its own, partition-local, numbering.
pub fn rebase_dictionary_frame(payload: &mut [u8], base: usize) -> WcolResult<()> {
    let field = payload
        .get_mut(8..12)
        .ok_or_else(|| WcolError::from("truncated dictionary frame"))?;
    let start = u32::from_le_bytes(field.try_into().unwrap()) as usize;
    let rebased = u32::try_from(start + base)
        .map_err(|_| WcolError::from("dictionary start index overflow"))?;
    field.copy_from_slice(&rebased.to_le_bytes());
    Ok(())
}

fn write_v2_header(out: &mut [u8], scope: u32, column: u32, start: usize, count: usize, tag: u8) {
    out[0..4].copy_from_slice(&scope.to_le_bytes());
    out[4..8].copy_from_slice(&column.to_le_bytes());
    out[8..12].copy_from_slice(&(start as u32).to_le_bytes());
    out[12] = tag;
    out[13..17].copy_from_slice(&(count as u32).to_le_bytes());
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
    let append = |into: &mut Arc<Vec<u8>>, from: &[u8]| Arc::make_mut(into).extend_from_slice(from);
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
            for &end in chunk_ends.iter() {
                ends.push(base.checked_add(end).ok_or("dictionary too large")?);
            }
            append(bytes, chunk_bytes);
        }
        _ => return Err(WcolError::from("dictionary chunk type mismatch")),
    }
    Ok(())
}

pub fn decode_dictionary_chunk(payload: &[u8]) -> WcolResult<DictionaryChunk> {
    match payload.get(DICT_TAG_AT) {
        None => Err(WcolError::from("truncated dictionary payload")),
        Some(&DICT_PAYLOAD_STRING_V2) => decode_string_dictionary_v2(payload),
        Some(&DICT_PAYLOAD_NUMERIC_V2) => decode_numeric_dictionary_v2(payload),
        Some(_) => Err(WcolError::from("unsupported dictionary payload tag")),
    }
}

fn decode_string_dictionary_v2(payload: &[u8]) -> WcolResult<DictionaryChunk> {
    if payload.len() < DICT_HEADER_V2 {
        return Err(WcolError::from("truncated dictionary payload"));
    }
    let scope = u32::from_le_bytes(payload[0..4].try_into().unwrap());
    let column = u32::from_le_bytes(payload[4..8].try_into().unwrap());
    let start_index = u32::from_le_bytes(payload[8..12].try_into().unwrap());
    let count = u32::from_le_bytes(payload[13..17].try_into().unwrap()) as usize;
    let entries = decode_byte_entries(&payload[DICT_HEADER_V2..], count)?;
    Ok(DictionaryChunk {
        scope,
        column,
        start_index,
        entries,
    })
}

fn decode_numeric_dictionary_v2(payload: &[u8]) -> WcolResult<DictionaryChunk> {
    if payload.len() < DICT_HEADER_V2 + 2 {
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
            let frames = encode_dictionary_frames(&dict, 0, DICT_V2_NUMERIC_BODY + 16).unwrap();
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
        assert_eq!(frame[DICT_TAG_AT], DICT_PAYLOAD_STRING_V2);
        for retired in [0, 1] {
            frame[DICT_TAG_AT] = retired;
            assert!(decode_dictionary_chunk(&frame).is_err());
        }
    }

    #[test]
    fn a_count_beyond_the_payload_is_an_error_not_an_allocation() {
        for tag in [DICT_PAYLOAD_STRING_V2, DICT_PAYLOAD_NUMERIC_V2] {
            let mut frame = vec![0u8; DICT_V2_NUMERIC_BODY];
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
