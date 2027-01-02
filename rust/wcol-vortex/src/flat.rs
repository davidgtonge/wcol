//! As much of FlatBuffers as Vortex's metadata takes, read with every offset checked.
//!
//! A table's offsets to what it holds only go forward, so following them cannot loop. Two of
//! them may reach one child, so whoever walks a tree bounds how many nodes it visits.

use wcol_data::error::WcolResult;

use crate::damaged;

/// `N` bytes of `buf` at `at`.
pub fn bytes<const N: usize>(buf: &[u8], at: usize) -> WcolResult<[u8; N]> {
    at.checked_add(N)
        .and_then(|end| buf.get(at..end))
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| damaged("metadata ends early"))
}

fn u16_at(buf: &[u8], at: usize) -> WcolResult<u16> {
    bytes(buf, at).map(u16::from_le_bytes)
}

fn u32_at(buf: &[u8], at: usize) -> WcolResult<u32> {
    bytes(buf, at).map(u32::from_le_bytes)
}

/// `at` moved on by the offset that lies there.
fn follow(buf: &[u8], at: usize) -> WcolResult<usize> {
    let by = u32_at(buf, at)? as usize;
    match at.checked_add(by) {
        Some(to) if by > 0 => Ok(to),
        _ => Err(damaged("a bad offset in the metadata")),
    }
}

pub fn utf8(bytes: &[u8]) -> WcolResult<&str> {
    std::str::from_utf8(bytes).map_err(|_| damaged("a name that is not UTF-8"))
}

#[derive(Clone, Copy)]
pub struct Table<'a> {
    buf: &'a [u8],
    at: usize,
}

/// A vector's elements, all of them within the buffer.
#[derive(Clone, Copy)]
pub struct Vector<'a> {
    buf: &'a [u8],
    at: usize,
    pub len: usize,
}

impl<'a> Table<'a> {
    pub fn root(buf: &'a [u8]) -> WcolResult<Self> {
        Ok(Self {
            buf,
            at: follow(buf, 0)?,
        })
    }

    pub fn position(self) -> usize {
        self.at
    }

    /// Where field `n` lies, if the table holds it.
    fn field(self, n: usize) -> WcolResult<Option<usize>> {
        let back = i32::from_le_bytes(bytes(self.buf, self.at)?);
        let vtable = i64::try_from(self.at)
            .ok()
            .and_then(|at| usize::try_from(at - i64::from(back)).ok())
            .ok_or_else(|| damaged("a bad vtable offset"))?;
        let slot = 4 + 2 * n;
        if slot + 2 > usize::from(u16_at(self.buf, vtable)?) {
            return Ok(None);
        }
        let field = usize::from(u16_at(self.buf, vtable + slot)?);
        Ok((field != 0).then_some(self.at + field))
    }

    pub fn u8(self, n: usize) -> WcolResult<u8> {
        match self.field(n)? {
            Some(at) => bytes::<1>(self.buf, at).map(|b| b[0]),
            None => Ok(0),
        }
    }

    pub fn u16(self, n: usize) -> WcolResult<u16> {
        self.field(n)?.map_or(Ok(0), |at| u16_at(self.buf, at))
    }

    pub fn u32(self, n: usize) -> WcolResult<u32> {
        self.field(n)?.map_or(Ok(0), |at| u32_at(self.buf, at))
    }

    pub fn u64(self, n: usize) -> WcolResult<u64> {
        self.field(n)?
            .map_or(Ok(0), |at| bytes(self.buf, at).map(u64::from_le_bytes))
    }

    pub fn table(self, n: usize) -> WcolResult<Option<Table<'a>>> {
        let Some(at) = self.field(n)? else {
            return Ok(None);
        };
        Ok(Some(Table {
            buf: self.buf,
            at: follow(self.buf, at)?,
        }))
    }

    /// The vector in field `n` of elements of `size` bytes: empty if the table lacks it.
    pub fn vector(self, n: usize, size: usize) -> WcolResult<Vector<'a>> {
        let buf = self.buf;
        let Some(at) = self.field(n)? else {
            return Ok(Vector { buf, at: 0, len: 0 });
        };
        let start = follow(buf, at)?;
        let len = u32_at(buf, start)? as usize;
        let at = start + 4;
        match len.checked_mul(size).and_then(|all| at.checked_add(all)) {
            Some(end) if end <= buf.len() => Ok(Vector { buf, at, len }),
            _ => Err(damaged("a vector runs past the metadata")),
        }
    }

    /// The bytes of a vector of bytes or a string.
    pub fn bytes(self, n: usize) -> WcolResult<&'a [u8]> {
        let vector = self.vector(n, 1)?;
        Ok(&vector.buf[vector.at..vector.at + vector.len])
    }

    pub fn string(self, n: usize) -> WcolResult<&'a str> {
        utf8(self.bytes(n)?)
    }
}

impl<'a> Vector<'a> {
    /// Element `i` of a vector of offsets to tables.
    pub fn table(self, i: usize) -> WcolResult<Table<'a>> {
        debug_assert!(i < self.len);
        Ok(Table {
            buf: self.buf,
            at: follow(self.buf, self.at + 4 * i)?,
        })
    }

    /// The bytes of element `i` of a vector of strings.
    pub fn bytes(self, i: usize) -> WcolResult<&'a [u8]> {
        debug_assert!(i < self.len);
        let start = follow(self.buf, self.at + 4 * i)?;
        let len = u32_at(self.buf, start)? as usize;
        (start + 4)
            .checked_add(len)
            .and_then(|end| self.buf.get(start + 4..end))
            .ok_or_else(|| damaged("a string runs past the metadata"))
    }

    /// Element `i` of a vector of structs of `N` bytes.
    pub fn record<const N: usize>(self, i: usize) -> WcolResult<[u8; N]> {
        debug_assert!(i < self.len);
        bytes(self.buf, self.at + N * i)
    }
}
