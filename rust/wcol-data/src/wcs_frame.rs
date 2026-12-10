//! Incremental WCS1 frame parsing: each whole frame read where it lies.
use crate::error::{WcolError, WcolResult};

use crate::wcs::{WCS_HEADER_BYTES, WCS_MAGIC, WCS_MAX_PAYLOAD};

/// Splits a WCS1 byte stream into frames. A frame within one input is read where it lies;
/// only one an input's end cuts is carried, copied, until the rest of it arrives.
#[derive(Default)]
pub(crate) struct WcsIngress {
    /// The start of the frame the last input's end cut. Empty between frames.
    carry: Vec<u8>,
    copied: u64,
}

impl WcsIngress {
    /// Bytes carried: the parts of frames inputs' ends cut.
    pub(crate) fn copied(&self) -> u64 {
        self.copied
    }

    /// True when a frame is only partly here.
    pub(crate) fn incomplete(&self) -> bool {
        !self.carry.is_empty()
    }

    /// Pass each frame `input` completes, in order, to `frame` as its type and payload, then
    /// carry the start of the frame its end cuts.
    pub(crate) fn feed(
        &mut self,
        mut input: &[u8],
        mut frame: impl FnMut(u8, &[u8]) -> WcolResult<()>,
    ) -> WcolResult<()> {
        if !self.carry.is_empty() {
            let Some(len) = self.fill_carry(&mut input)? else {
                return Ok(());
            };
            frame(self.carry[5], &self.carry[WCS_HEADER_BYTES..len])?;
            self.carry.clear();
        }
        while let Some((frame_type, len)) = whole(input)? {
            frame(frame_type, &input[WCS_HEADER_BYTES..len])?;
            input = &input[len..];
        }
        self.carry.extend_from_slice(input);
        self.copied += input.len() as u64;
        Ok(())
    }

    /// Carry from `input` what the carried frame lacks: its length once it is whole.
    fn fill_carry(&mut self, input: &mut &[u8]) -> WcolResult<Option<usize>> {
        self.carry_to(input, WCS_HEADER_BYTES);
        if self.carry.len() < WCS_HEADER_BYTES {
            return Ok(None);
        }
        let (_, len) = header(&self.carry)?;
        self.carry_to(input, len);
        Ok((self.carry.len() == len).then_some(len))
    }

    /// Carry bytes of `input` until the carried frame is `len` long or `input` runs out.
    fn carry_to(&mut self, input: &mut &[u8], len: usize) {
        let n = len.saturating_sub(self.carry.len()).min(input.len());
        self.carry.extend_from_slice(&input[..n]);
        self.copied += n as u64;
        *input = &input[n..];
    }
}

/// The type and length, header included, of the frame at the start of `input`, if all of it
/// is there.
fn whole(input: &[u8]) -> WcolResult<Option<(u8, usize)>> {
    if input.len() < WCS_HEADER_BYTES {
        return Ok(None);
    }
    let (frame_type, len) = header(input)?;
    Ok((input.len() >= len).then_some((frame_type, len)))
}

/// The type and length, header included, of the frame whose header starts `bytes`.
fn header(bytes: &[u8]) -> WcolResult<(u8, usize)> {
    if u32::from_le_bytes(bytes[..4].try_into().unwrap()) != WCS_MAGIC {
        return Err(WcolError::from("invalid WCS1 magic"));
    }
    if bytes[4] != 1 {
        return Err(WcolError::from("unsupported WCS1 version"));
    }
    let payload = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    if payload > WCS_MAX_PAYLOAD {
        return Err(WcolError::from("WCS frame exceeds maximum size"));
    }
    Ok((bytes[5], WCS_HEADER_BYTES + payload))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wcs::{encode_frame, FRAME_DATA_BATCH, FRAME_END};

    fn frames(ingress: &mut WcsIngress, input: &[u8]) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        ingress
            .feed(input, |frame_type, payload| {
                out.push((frame_type, payload.to_vec()));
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
        let mut ingress = WcsIngress::default();
        let read = frames(&mut ingress, &wire);
        assert_eq!(
            read,
            [(FRAME_DATA_BATCH, b"one".to_vec()), (FRAME_END, vec![])]
        );
        assert_eq!(ingress.copied(), 0);
        assert!(!ingress.incomplete());

        // Cut mid-header, then mid-payload: each part is carried until the frame is whole.
        let mut cut = WcsIngress::default();
        assert!(frames(&mut cut, &wire[..4]).is_empty());
        assert!(cut.incomplete());
        assert!(frames(&mut cut, &wire[4..one - 1]).is_empty());
        let read = frames(&mut cut, &wire[one - 1..]);
        assert_eq!(
            read,
            [(FRAME_DATA_BATCH, b"one".to_vec()), (FRAME_END, vec![])]
        );
        assert_eq!(cut.copied(), one as u64);
        assert!(!cut.incomplete());
    }

    #[test]
    fn header_over_the_maximum_payload_is_rejected() {
        let mut header = [0u8; WCS_HEADER_BYTES];
        header[..4].copy_from_slice(&WCS_MAGIC.to_le_bytes());
        header[4] = 1;
        header[5] = FRAME_DATA_BATCH;
        header[8..12].copy_from_slice(&((WCS_MAX_PAYLOAD as u32) + 1).to_le_bytes());
        for split in [WCS_HEADER_BYTES, 7] {
            let mut ingress = WcsIngress::default();
            let fed = ingress
                .feed(&header[..split], |_, _| Ok(()))
                .and_then(|()| ingress.feed(&header[split..], |_, _| Ok(())));
            match fed {
                Err(err) => assert!(err.as_str().contains("maximum size"), "{}", err.as_str()),
                Ok(()) => panic!("oversized frame was accepted"),
            }
        }
    }
}
