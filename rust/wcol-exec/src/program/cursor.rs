//! The one reader of a program's bytes.

use std::iter::repeat_n;
use std::sync::Arc;

use super::codec::take;
use super::error::{unknown, Malformed};

/// A program's bytes, read front to back.
pub struct Cursor<'a> {
    rest: &'a [u8],
}

impl<'a> Cursor<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Malformed> {
        take(&mut self.rest).ok_or(Malformed::CutShort)
    }

    pub fn u8(&mut self) -> Result<u8, Malformed> {
        self.array().map(u8::from_le_bytes)
    }

    pub fn u16(&mut self) -> Result<u16, Malformed> {
        self.array().map(u16::from_le_bytes)
    }

    pub fn u32(&mut self) -> Result<u32, Malformed> {
        self.array().map(u32::from_le_bytes)
    }

    pub fn u64(&mut self) -> Result<u64, Malformed> {
        self.array().map(u64::from_le_bytes)
    }

    pub fn i128(&mut self) -> Result<i128, Malformed> {
        self.array().map(i128::from_le_bytes)
    }

    pub fn i32(&mut self) -> Result<i32, Malformed> {
        self.array().map(i32::from_le_bytes)
    }

    pub fn i64(&mut self) -> Result<i64, Malformed> {
        self.array().map(i64::from_le_bytes)
    }

    /// A number as [`push_var`](super::codec::push_var) writes it.
    pub fn var(&mut self) -> Result<u64, Malformed> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = self.u8()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
        }
        Err(Malformed::Invalid("a number past 64 bits"))
    }

    pub fn var_u32(&mut self) -> Result<u32, Malformed> {
        u32::try_from(self.var()?).map_err(|_| Malformed::Invalid("a number past 32 bits"))
    }

    /// A number as [`push_var_signed`](super::codec::push_var_signed) writes it.
    pub fn var_signed(&mut self) -> Result<i64, Malformed> {
        let raw = self.var()?;
        Ok((raw >> 1) as i64 ^ -((raw & 1) as i64))
    }

    /// A `u32` length, then that many bytes.
    pub fn bytes(&mut self) -> Result<&'a [u8], Malformed> {
        let len = self.u32()? as usize;
        let (bytes, rest) = (self.rest.split_at_checked(len)).ok_or(Malformed::CutShort)?;
        self.rest = rest;
        Ok(bytes)
    }

    pub fn text(&mut self) -> Result<String, Malformed> {
        let text = std::str::from_utf8(self.bytes()?);
        Ok((text.map_err(|_| Malformed::Invalid("text that is not UTF-8"))?).to_string())
    }

    /// The member of `all` at the place the next byte gives: its discriminant, in order. `what`
    /// names what they are.
    pub fn tag<T: Copy>(&mut self, all: &[T], what: &'static str) -> Result<T, Malformed> {
        let tag = self.u8()?;
        match all.get(tag as usize) {
            Some(&member) => Ok(member),
            None => unknown(what, tag),
        }
    }

    /// A byte that is 0 or 1.
    pub fn flag(&mut self, what: &'static str) -> Result<bool, Malformed> {
        self.tag(&[false, true], what)
    }

    /// A flag, then the item if it is set. `what` names the flag.
    pub fn option<T>(
        &mut self,
        what: &'static str,
        item: impl FnOnce(&mut Self) -> Result<T, Malformed>,
    ) -> Result<Option<T>, Malformed> {
        match self.flag(what)? {
            true => item(self).map(Some),
            false => Ok(None),
        }
    }

    /// A `u32` count, then that many items.
    pub fn list<T>(
        &mut self,
        item: impl FnMut(&mut Self) -> Result<T, Malformed>,
    ) -> Result<Vec<T>, Malformed> {
        let count = u64::from(self.u32()?);
        self.items(count, item)
    }

    /// A varint count, then that many items.
    pub fn var_list<T>(
        &mut self,
        item: impl FnMut(&mut Self) -> Result<T, Malformed>,
    ) -> Result<Vec<T>, Malformed> {
        let count = self.var()?;
        self.items(count, item)
    }

    /// A varint count, then that many numbers, in the one allocation those who share them hold: a
    /// `Vec` made an `Arc` is copied, and a scan's floor has no room for the list twice.
    pub fn var_shared<T: Copy + Default>(
        &mut self,
        mut item: impl FnMut(&mut Self) -> Result<T, Malformed>,
    ) -> Result<Arc<[T]>, Malformed> {
        let mut items: Arc<[T]> = repeat_n(T::default(), self.count()?).collect();
        for place in Arc::make_mut(&mut items) {
            *place = item(self)?;
        }
        Ok(items)
    }

    /// `count` items in a list of exactly that capacity, so a decoded program holds what its
    /// lengths say ([`crate::tasks::scan::program::ScanProgram::heap_bytes`]).
    fn items<T>(
        &mut self,
        count: u64,
        mut item: impl FnMut(&mut Self) -> Result<T, Malformed>,
    ) -> Result<Vec<T>, Malformed> {
        self.has(count)?;
        let mut items = Vec::with_capacity(count as usize);
        for _ in 0..count {
            items.push(item(self)?);
        }
        Ok(items)
    }

    /// A varint count of the items that follow.
    pub fn count(&mut self) -> Result<usize, Malformed> {
        let count = self.var()?;
        self.has(count)?;
        Ok(count as usize)
    }

    /// Refuse a list of `count` items if they are more than the bytes left, before anything is
    /// allocated for it: every item is at least one byte.
    fn has(&self, count: u64) -> Result<(), Malformed> {
        match count > self.rest.len() as u64 {
            true => Err(Malformed::CutShort),
            false => Ok(()),
        }
    }

    /// The version what follows was written in, which is the one `expected` here. A program's
    /// comes first of its body, as [`plan_header`](super::stream_program::plan_header) puts it.
    pub fn version(&mut self, expected: u8) -> Result<(), Malformed> {
        match self.u8()? {
            written if written == expected => Ok(()),
            written => Err(Malformed::Version { written, expected }),
        }
    }

    pub fn exhausted(&self) -> bool {
        self.rest.is_empty()
    }

    /// The program ends here: its bytes do too.
    pub fn end(&self) -> Result<(), Malformed> {
        match self.exhausted() {
            true => Ok(()),
            false => Err(Malformed::TrailingBytes),
        }
    }
}

#[cfg(test)]
mod tests;
