//! Reading the reducer's frames (`wcol-aggregate/docs/native-frames.md`): a frame's groups
//! decoded, their keys canonical.

use std::borrow::Cow;

use wcol_aggregate::frame;
use wcol_aggregate::frame::{DecodeError, Header};
use wcol_aggregate::pack::{Packing, MAX_FIXED};
use wcol_aggregate::schema::Schema;
use wcol_aggregate::table::Batch;

/// A partial frame, opened and its rows decoded: the one way a task reads a frame's groups.
pub(crate) struct Decoded<'p> {
    payload: &'p [u8],
    pub(crate) header: Header,
    offsets: Vec<u32>,
    /// The frame's keys, or, when it packs them, their canonical keys.
    keys: Cow<'p, [u8]>,
    hashes: Vec<u64>,
    rows: Vec<u64>,
}

/// `payload`, a partial frame of `schema`, checked whole and decoded.
pub(crate) fn decode<'p>(schema: &Schema, payload: &'p [u8]) -> Result<Decoded<'p>, DecodeError> {
    let header = frame::open(payload, schema)?;
    let (n, row_words) = (header.rows, schema.row_words());
    let (mut offsets, mut hashes) = (vec![0; n + 1], vec![0; n]);
    let mut rows = vec![0; n * row_words];
    frame::decode_rows(
        payload,
        schema,
        &header,
        0..n,
        &mut offsets,
        &mut hashes,
        &mut rows,
    );
    let keys = canonical_keys(header.packing(schema), header.keys(payload), &mut offsets);
    Ok(Decoded {
        payload,
        header,
        offsets,
        keys,
        hashes,
        rows,
    })
}

/// `keys`, stored as `packing` says at `offsets`, as canonical keys, and `offsets` moved to
/// where those lie. A combiner's frame packs its keys; tasks other than reducers read few.
fn canonical_keys<'p>(packing: &Packing, keys: &'p [u8], offsets: &mut [u32]) -> Cow<'p, [u8]> {
    if *packing == Packing::Canonical {
        return Cow::Borrowed(keys);
    }
    let (mut canonical, mut key) = (Vec::new(), [0; MAX_FIXED]);
    let mut start = 0;
    for end in &mut offsets[1..] {
        let stored = &keys[start..*end as usize];
        canonical.extend_from_slice(packing.unpack(stored, &mut key));
        // Far below `u32::MAX`: a frame's rows times the longest key with no string part.
        (start, *end) = (*end as usize, canonical.len() as u32);
    }
    Cow::Owned(canonical)
}

impl Decoded<'_> {
    /// Its groups: keys and sketches where they lie in the frame, rows of the schema decoded.
    pub(crate) fn groups(&self) -> Batch<'_> {
        Batch {
            key_offsets: &self.offsets,
            keys: &self.keys,
            hashes: &self.hashes,
            rows: &self.rows,
            sketches: self.header.sketches(self.payload),
        }
    }
}
