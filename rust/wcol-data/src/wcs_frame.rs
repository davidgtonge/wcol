//! What every WCS1 reader shares, the aggregate stream (`wcol_aggregate::stream`) and the row
//! stream's ingress: reading a frame header, and carrying a frame an input's end cuts until
//! the inputs that follow complete it. Whole frames are read where they lie.

use std::collections::TryReserveError;

use crate::error::{ErrorClass, WcolError, WcolResult};
use crate::wcs::{WCS_HEADER_BYTES, WCS_MAGIC, WCS_MAX_PAYLOAD, WCS_VERSION};

/// The longest frame, header included.
pub const WCS_MAX_FRAME: usize = WCS_HEADER_BYTES + WCS_MAX_PAYLOAD;

/// What a frame header says: the frame's type, its partition and its payload's length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub frame_type: u8,
    pub partition: u32,
    pub payload: usize,
}

impl Header {
    /// The frame's length, header included.
    pub fn whole(self) -> usize {
        WCS_HEADER_BYTES + self.payload
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderError {
    BadMagic,
    BadVersion(u8),
    PayloadTooLarge(usize),
}

/// The header that starts a frame.
pub fn read_header(header: &[u8; WCS_HEADER_BYTES]) -> Result<Header, HeaderError> {
    let word = |at: usize| {
        u32::from_le_bytes([header[at], header[at + 1], header[at + 2], header[at + 3]])
    };
    if word(0) != WCS_MAGIC {
        return Err(HeaderError::BadMagic);
    }
    if header[4] != WCS_VERSION {
        return Err(HeaderError::BadVersion(header[4]));
    }
    let payload = word(8) as usize;
    if payload > WCS_MAX_PAYLOAD {
        return Err(HeaderError::PayloadTooLarge(payload));
    }
    Ok(Header {
        frame_type: header[5],
        partition: word(12),
        payload,
    })
}

/// The start of a frame an input's end cut, kept until the inputs that follow complete it:
/// the only bytes a reader copies. Empty between frames. Its storage, one longest frame, is
/// reserved the first time a frame is cut, so a reader of whole frames never allocates it.
#[derive(Default)]
pub struct Carry {
    bytes: Vec<u8>,
    copied: u64,
}

impl Carry {
    /// A carry in `storage`, cleared: one already a longest frame long never allocates.
    pub fn with_storage(mut storage: Vec<u8>) -> Self {
        storage.clear();
        Self {
            bytes: storage,
            copied: 0,
        }
    }

    /// The frame carried: its start, or all of it once complete.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Bytes copied into the carry.
    pub fn copied(&self) -> u64 {
        self.copied
    }

    /// Forget the frame carried, once it has been read.
    pub fn clear(&mut self) {
        self.bytes.clear();
    }

    /// Keep `cut`, the start of a frame an input's end cuts, in an empty carry.
    pub fn keep(&mut self, cut: &[u8]) -> Result<(), TryReserveError> {
        debug_assert!(self.bytes.is_empty() && cut.len() < WCS_MAX_FRAME);
        // A cut frame grows to at most this, so completing it never reallocates.
        self.bytes.try_reserve_exact(WCS_MAX_FRAME)?;
        self.bytes.extend_from_slice(cut);
        self.copied += cut.len() as u64;
        Ok(())
    }

    /// Copy from `input` what the frame carried lacks, as far as `input` has it: its header,
    /// then the payload the header gives, and nothing past a bad header. The bytes taken.
    pub fn complete(&mut self, input: &[u8]) -> usize {
        let mut taken = 0;
        while let n @ 1.. = self.lacks().min(input.len() - taken) {
            self.bytes.extend_from_slice(&input[taken..taken + n]);
            taken += n;
        }
        self.copied += taken as u64;
        taken
    }

    /// The bytes the frame carried lacks: to its header's end while that is cut, else to its
    /// payload's. Zero when nothing is carried, the frame is whole, or its header is bad.
    fn lacks(&self) -> usize {
        match self.bytes.first_chunk() {
            _ if self.bytes.is_empty() => 0,
            None => WCS_HEADER_BYTES - self.bytes.len(),
            Some(header) => read_header(header).map_or(0, |h| h.whole() - self.bytes.len()),
        }
    }
}

/// Pass each frame `input` completes, in order, to `frame` as its header and payload: one the
/// carry completes, then each whole one where it lies. Then carry the start of the frame
/// `input`'s end cuts.
pub(crate) fn feed(
    carry: &mut Carry,
    mut input: &[u8],
    mut frame: impl FnMut(Header, &[u8]) -> WcolResult<()>,
) -> WcolResult<()> {
    if !carry.is_empty() {
        input = &input[carry.complete(input)..];
        let Some(header) = whole(carry.bytes())? else {
            return Ok(());
        };
        frame(header, &carry.bytes()[WCS_HEADER_BYTES..header.whole()])?;
        carry.clear();
    }
    while let Some(header) = whole(input)? {
        frame(header, &input[WCS_HEADER_BYTES..header.whole()])?;
        input = &input[header.whole()..];
    }
    if !input.is_empty() {
        carry.keep(input).map_err(|_| {
            WcolError::new(ErrorClass::Retryable, "out of memory for a cut WCS frame")
        })?;
    }
    Ok(())
}

/// The header of the frame that starts `bytes`, if all of the frame is there.
fn whole(bytes: &[u8]) -> WcolResult<Option<Header>> {
    let Some(header) = bytes.first_chunk() else {
        return Ok(None);
    };
    let header = read_header(header).map_err(|error| {
        WcolError::from(match error {
            HeaderError::BadMagic => "invalid WCS1 magic",
            HeaderError::BadVersion(_) => "unsupported WCS1 version",
            HeaderError::PayloadTooLarge(_) => "WCS frame exceeds maximum size",
        })
    })?;
    Ok((bytes.len() >= header.whole()).then_some(header))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wcs::{encode_frame, FRAME_DATA_BATCH, FRAME_END};

    fn frames(carry: &mut Carry, input: &[u8]) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        feed(carry, input, |header, payload| {
            out.push((header.frame_type, payload.to_vec()));
            Ok(())
        })
        .unwrap();
        out
    }

    #[test]
    fn frames_within_an_input_are_read_in_place_and_a_cut_one_is_carried() {
        let mut wire = vec![0u8; 256];
        let one = encode_frame(FRAME_DATA_BATCH, 0, b"one", &mut wire).unwrap();
        let end = encode_frame(FRAME_END, 1, &[], &mut wire[one..]).unwrap();
        wire.truncate(one + end);
        let mut carry = Carry::default();
        let read = frames(&mut carry, &wire);
        assert_eq!(
            read,
            [(FRAME_DATA_BATCH, b"one".to_vec()), (FRAME_END, vec![])]
        );
        assert_eq!((carry.copied(), carry.bytes.capacity()), (0, 0));

        // Cut mid-header, then mid-payload: each part is carried until the frame is whole.
        let mut cut = Carry::default();
        assert!(frames(&mut cut, &wire[..4]).is_empty());
        assert!(!cut.is_empty());
        assert!(frames(&mut cut, &wire[4..one - 1]).is_empty());
        let read = frames(&mut cut, &wire[one - 1..]);
        assert_eq!(
            read,
            [(FRAME_DATA_BATCH, b"one".to_vec()), (FRAME_END, vec![])]
        );
        assert_eq!(cut.copied(), one as u64);
        assert!(cut.is_empty());
        assert_eq!(cut.bytes.capacity(), WCS_MAX_FRAME);
    }

    #[test]
    fn header_over_the_maximum_payload_is_rejected() {
        let mut header = [0u8; WCS_HEADER_BYTES];
        header[..4].copy_from_slice(&WCS_MAGIC.to_le_bytes());
        header[4] = 1;
        header[5] = FRAME_DATA_BATCH;
        header[8..12].copy_from_slice(&((WCS_MAX_PAYLOAD as u32) + 1).to_le_bytes());
        assert_eq!(
            read_header(&header),
            Err(HeaderError::PayloadTooLarge(WCS_MAX_PAYLOAD + 1))
        );
        for split in [WCS_HEADER_BYTES, 7] {
            let mut carry = Carry::default();
            let fed = feed(&mut carry, &header[..split], |_, _| Ok(()))
                .and_then(|()| feed(&mut carry, &header[split..], |_, _| Ok(())));
            match fed {
                Err(err) => assert!(err.as_str().contains("maximum size"), "{}", err.as_str()),
                Ok(()) => panic!("oversized frame was accepted"),
            }
        }
    }

    /// A carry stops at a bad header, which its reader reports, and takes nothing past it.
    #[test]
    fn a_carry_takes_nothing_past_a_bad_header() {
        let mut wire = vec![0u8; 64];
        let n = encode_frame(FRAME_DATA_BATCH, 0, b"payload", &mut wire).unwrap();
        wire[0] ^= 1;
        let mut carry = Carry::default();
        carry.keep(&wire[..10]).unwrap();
        assert_eq!(carry.complete(&wire[10..n]), WCS_HEADER_BYTES - 10);
        assert_eq!(
            read_header(carry.bytes().first_chunk().unwrap()),
            Err(HeaderError::BadMagic)
        );
    }
}
