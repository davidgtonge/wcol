//! Reading the reducer's frames (`wcol-aggregate/docs/native-frames.md`): a frame's groups
//! decoded, their keys as the schema's tables store them ([`Schema::packing`]).

use wcol_aggregate::frame;
use wcol_aggregate::frame::{DecodeError, Header, Origin};
use wcol_aggregate::schema::Schema;
use wcol_aggregate::table::Batch;

/// A partial frame, opened and its rows decoded: the one way a task reads a frame's groups.
pub(crate) struct Decoded<'p> {
    payload: &'p [u8],
    pub(crate) header: Header,
    offsets: Vec<u32>,
    hashes: Vec<u64>,
    rows: Vec<u64>,
}

/// `payload`, a partial frame of `schema` from `origin`, checked as [`frame::open`] checks it
/// and decoded.
pub(crate) fn decode<'p>(
    schema: &Schema,
    payload: &'p [u8],
    origin: Origin,
) -> Result<Decoded<'p>, DecodeError> {
    let header = frame::open(payload, schema, origin)?;
    let (n, row_words) = (header.rows, schema.row_words());
    let (mut offsets, mut hashes) = (vec![0; n + 1], vec![0; n]);
    let mut rows = vec![0; n * row_words];
    frame::decode_rows(
        payload,
        schema,
        &header,
        0..n,
        frame::RowsOut {
            key_offsets: &mut offsets,
            hashes: &mut hashes,
            states: &mut rows,
        },
    );
    Ok(Decoded {
        payload,
        header,
        offsets,
        hashes,
        rows,
    })
}

impl Decoded<'_> {
    /// Its groups: keys and sketches where they lie in the frame, rows of the schema decoded.
    pub(crate) fn groups(&self) -> Batch<'_> {
        Batch {
            key_offsets: &self.offsets,
            keys: self.header.keys(self.payload),
            hashes: &self.hashes,
            rows: &self.rows,
            sketches: self.header.sketches(self.payload),
        }
    }
}
