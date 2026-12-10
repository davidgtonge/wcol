//! Reading the reducer's frames (`wcol-aggregate/docs/native-frames.md`): a frame's groups
//! decoded.

use wcol_aggregate::frame;
use wcol_aggregate::frame::{DecodeError, Header};
use wcol_aggregate::schema::Schema;

/// A partial frame, opened and its rows decoded: the one way a task reads a frame's groups.
pub(crate) struct Decoded<'p> {
    payload: &'p [u8],
    pub(crate) header: Header,
    row_words: usize,
    offsets: Vec<u32>,
    rows: Vec<u64>,
}

/// `payload`, a partial frame of `schema`, checked whole and decoded.
pub(crate) fn decode<'p>(schema: &Schema, payload: &'p [u8]) -> Result<Decoded<'p>, DecodeError> {
    let header = frame::open(payload, schema)?;
    let (n, row_words) = (header.rows, schema.row_words());
    let (mut offsets, mut rows) = (vec![0; n + 1], vec![0; n * row_words]);
    frame::decode_rows(payload, schema, &header, 0..n, &mut offsets, &mut rows);
    Ok(Decoded {
        payload,
        header,
        row_words,
        offsets,
        rows,
    })
}

impl<'p> Decoded<'p> {
    pub(crate) fn len(&self) -> usize {
        self.header.rows
    }

    /// Row `i`'s encoded key.
    pub(crate) fn key(&self, i: usize) -> &'p [u8] {
        let keys = self.header.keys(self.payload);
        &keys[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }

    /// Row `i`'s state words.
    pub(crate) fn row(&self, i: usize) -> &[u64] {
        &self.rows[i * self.row_words..][..self.row_words]
    }

    /// The frame's sketch bytes, which rows' sketch spans index.
    pub(crate) fn sketches(&self) -> &'p [u8] {
        self.header.sketches(self.payload)
    }
}
