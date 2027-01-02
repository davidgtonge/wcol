//! As much of Protocol Buffers as Vortex's metadata takes: a message's varints and its nested
//! messages and bytes, by field number. A field of a number not asked for is passed over, as the
//! format's rules for extending metadata require.
//!
//! A message is walked again for each field asked of it, by each array that shares it, in each
//! batch and each step of a search. Bytes are stepped over whole, so a bound on the fields
//! bounds what that costs, however long the message.

use wcol_data::error::WcolResult;

use crate::{damaged, refused};

/// Vortex's messages have 7 fields at most.
const MAX_FIELDS: usize = 32;

#[derive(Clone, Copy)]
pub enum Field<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
    Fixed32(u32),
    Fixed64(u64),
}

impl Field<'_> {
    /// Gives `take_value` the numbers of a repeated field: one, or several packed in its bytes.
    pub fn varints(self, mut take_value: impl FnMut(u64) -> WcolResult<()>) -> WcolResult<()> {
        match self {
            Self::Varint(value) => take_value(value),
            Self::Bytes(mut packed) => {
                while !packed.is_empty() {
                    take_value(varint(&mut packed)?)?;
                }
                Ok(())
            }
            Self::Fixed32(_) | Self::Fixed64(_) => Err(damaged("metadata of the wrong wire type")),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Message<'a>(pub &'a [u8]);

fn varint(buf: &mut &[u8]) -> WcolResult<u64> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = buf.split_first().ok_or_else(|| damaged("a cut varint"))?;
        *buf = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
    }
    Err(damaged("a varint of more than 64 bits"))
}

fn take<'a>(buf: &mut &'a [u8], len: u64) -> WcolResult<&'a [u8]> {
    let (taken, rest) = usize::try_from(len)
        .ok()
        .and_then(|len| buf.split_at_checked(len))
        .ok_or_else(|| damaged("cut metadata"))?;
    *buf = rest;
    Ok(taken)
}

impl<'a> Message<'a> {
    /// The last value of field `number`, as the format has a repeated scalar be read.
    pub fn field(self, number: u64) -> WcolResult<Option<Field<'a>>> {
        let mut found = None;
        self.each(number, |value| {
            found = Some(value);
            Ok(())
        })?;
        Ok(found)
    }

    /// Gives `take_value` every value of field `number`, in order.
    pub fn each(
        self,
        number: u64,
        mut take_value: impl FnMut(Field<'a>) -> WcolResult<()>,
    ) -> WcolResult<()> {
        let mut rest = self.0;
        let mut fields = 0;
        while !rest.is_empty() {
            fields += 1;
            if fields > MAX_FIELDS {
                return Err(refused("metadata of more than 32 fields"));
            }
            let key = varint(&mut rest)?;
            let value = match key & 7 {
                0 => Field::Varint(varint(&mut rest)?),
                1 => Field::Fixed64(u64::from_le_bytes(
                    take(&mut rest, 8)?.try_into().unwrap_or_default(),
                )),
                2 => {
                    let len = varint(&mut rest)?;
                    Field::Bytes(take(&mut rest, len)?)
                }
                5 => Field::Fixed32(u32::from_le_bytes(
                    take(&mut rest, 4)?.try_into().unwrap_or_default(),
                )),
                _ => return Err(damaged("metadata of an unknown wire type")),
            };
            if key >> 3 == number {
                take_value(value)?;
            }
        }
        Ok(())
    }

    /// A varint field, 0 if absent, as the format has it.
    pub fn uint(self, number: u64) -> WcolResult<u64> {
        match self.field(number)? {
            None => Ok(0),
            Some(Field::Varint(value)) => Ok(value),
            Some(_) => Err(damaged("metadata of the wrong wire type")),
        }
    }

    pub fn message(self, number: u64) -> WcolResult<Option<Message<'a>>> {
        match self.field(number)? {
            None => Ok(None),
            Some(Field::Bytes(bytes)) => Ok(Some(Message(bytes))),
            Some(_) => Err(damaged("metadata of the wrong wire type")),
        }
    }
}

/// A `ScalarValue`: its bits if a number or a boolean, its bytes if text, neither if NULL.
#[derive(Clone, Copy)]
pub enum Scalar<'a> {
    Null,
    /// A signed number sign-extended, an unsigned one as it is, a float's IEEE bits.
    Bits(u64),
    Bytes(&'a [u8]),
}

pub fn scalar(message: Message<'_>) -> WcolResult<Scalar<'_>> {
    // The value is a oneof: one of these fields is set.
    for number in 1..=8 {
        let Some(field) = message.field(number)? else {
            continue;
        };
        return Ok(match (number, field) {
            (1, Field::Varint(_)) => Scalar::Null,
            (2 | 4, Field::Varint(value)) => Scalar::Bits(value),
            // `sint64`, zigzag encoded.
            (3, Field::Varint(value)) => Scalar::Bits((value >> 1) ^ (value & 1).wrapping_neg()),
            (5, Field::Fixed32(value)) => Scalar::Bits(u64::from(value)),
            (6, Field::Fixed64(value)) => Scalar::Bits(value),
            (7 | 8, Field::Bytes(bytes)) => Scalar::Bytes(bytes),
            _ => return Err(damaged("a scalar of the wrong wire type")),
        });
    }
    Err(damaged("a scalar of no known kind"))
}
