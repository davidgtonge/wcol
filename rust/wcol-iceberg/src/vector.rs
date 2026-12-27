//! A deletion vector: the positions of a data file's deleted rows, as a Puffin file's
//! `deletion-vector-v1` blob holds them. Its bitmap is a 64-bit Roaring bitmap in the portable
//! format, between a length and a magic before it and a CRC-32 after.

use crate::Error::{self, Malformed};

const MAGIC: [u8; 4] = [0xd1, 0xd3, 0x39, 0x64];
/// The first 16 bits of a 32-bit bitmap some of whose containers are runs.
const WITH_RUNS: u32 = 12347;
const WITHOUT_RUNS: u32 = 12346;
/// Containers from which a bitmap with runs lists where each is.
const LISTS_OFFSETS: usize = 4;
/// The most rows a container holds as a list, and the bytes of one that holds more.
const LISTED_ROWS: usize = 4096;
const BITS_BYTES: usize = 8192;
const CUT_SHORT: Error = Malformed("a deletion vector is cut short");

/// The `records` positions `blob` holds, ascending. They take no [`Room`](crate::Room) here:
/// what a table's deleted rows take is taken of its room from its manifests' counts, before any
/// delete file is read, and no more than `records` are made of `blob`, whatever its runs say.
pub fn vector_rows(blob: &[u8], records: u64) -> Result<Vec<u64>, Error> {
    let mut cur = blob;
    let length = u32::from_be_bytes(take(&mut cur)?) as usize;
    let mut bitmap = split(&mut cur, length)?;
    if u32::from_be_bytes(take(&mut cur)?) != crc32(bitmap) || !cur.is_empty() {
        return Err(Malformed("a deletion vector does not match its checksum"));
    }
    if take(&mut bitmap)? != MAGIC {
        return Err(Malformed("a deletion vector without its magic"));
    }
    let mut rows = Rows {
        rows: Vec::new(),
        most: records,
    };
    for _ in 0..u64::from_le_bytes(take(&mut bitmap)?) {
        let high = u32::from_le_bytes(take(&mut bitmap)?);
        if high > i32::MAX as u32 {
            return Err(Malformed("a deletion vector's position past 63 bits"));
        }
        bitmap_rows(&mut bitmap, u64::from(high) << 32, &mut rows)?;
    }
    if !bitmap.is_empty() || rows.rows.len() as u64 != records {
        return Err(Rows::MISCOUNTED);
    }
    Ok(rows.rows)
}

struct Rows {
    rows: Vec<u64>,
    /// More are refused as they are read: a few bytes of runs may stand for billions.
    most: u64,
}

impl Rows {
    const MISCOUNTED: Error = Malformed("a deletion vector of other rows than its manifest counts");

    fn push(&mut self, row: u64) -> Result<(), Error> {
        if self.rows.last().is_some_and(|&last| last >= row) {
            return Err(Malformed("a deletion vector's rows do not ascend"));
        }
        if self.rows.len() as u64 == self.most {
            return Err(Self::MISCOUNTED);
        }
        self.rows.push(row);
        Ok(())
    }
}

/// The rows of a 32-bit bitmap, from `high`.
fn bitmap_rows(cur: &mut &[u8], high: u64, rows: &mut Rows) -> Result<(), Error> {
    let cookie = u32::from_le_bytes(take(cur)?);
    let (containers, runs) = if cookie & 0xffff == WITH_RUNS {
        let containers = (cookie >> 16) as usize + 1;
        (containers, split(cur, containers.div_ceil(8))?)
    } else if cookie == WITHOUT_RUNS {
        (u32::from_le_bytes(take(cur)?) as usize, &[][..])
    } else {
        return Err(Malformed("a deletion vector that is not a Roaring bitmap"));
    };
    if containers > 1 << 16 {
        return Err(Malformed("a deletion vector of too many containers"));
    }
    let headers = split(cur, containers * 4)?;
    if runs.is_empty() || containers >= LISTS_OFFSETS {
        // The containers follow in order, so where each is says nothing more.
        split(cur, containers * 4)?;
    }
    for (at, header) in headers.chunks_exact(4).enumerate() {
        let key = u16::from_le_bytes([header[0], header[1]]);
        let count = usize::from(u16::from_le_bytes([header[2], header[3]])) + 1;
        let first = high | u64::from(key) << 16;
        if runs
            .get(at / 8)
            .is_some_and(|byte| byte >> (at % 8) & 1 == 1)
        {
            let count = usize::from(u16::from_le_bytes(take(cur)?));
            for run in split(cur, count * 4)?.chunks_exact(4) {
                let start = u64::from(u16::from_le_bytes([run[0], run[1]]));
                let more = u64::from(u16::from_le_bytes([run[2], run[3]]));
                if start + more > u64::from(u16::MAX) {
                    return Err(Malformed("a deletion vector's run leaves its container"));
                }
                (start..=start + more).try_for_each(|low| rows.push(first | low))?;
            }
        } else if count <= LISTED_ROWS {
            for low in split(cur, count * 2)?.chunks_exact(2) {
                rows.push(first | u64::from(u16::from_le_bytes([low[0], low[1]])))?;
            }
        } else {
            for (at, &byte) in (0u64..).zip(split(cur, BITS_BYTES)?) {
                for bit in (0..8).filter(|bit| byte >> bit & 1 == 1) {
                    rows.push(first | (at * 8 + bit))?;
                }
            }
        }
    }
    Ok(())
}

fn split<'a>(cur: &mut &'a [u8], len: usize) -> Result<&'a [u8], Error> {
    let (taken, rest) = cur.split_at_checked(len).ok_or(CUT_SHORT)?;
    *cur = rest;
    Ok(taken)
}

fn take<const N: usize>(cur: &mut &[u8]) -> Result<[u8; N], Error> {
    let (taken, rest) = cur.split_first_chunk().ok_or(CUT_SHORT)?;
    *cur = rest;
    Ok(*taken)
}

/// The CRC-32 of gzip and Puffin.
pub(crate) fn crc32(bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut byte = 0;
        while byte < 256 {
            let mut crc = byte as u32;
            let mut bit = 0;
            while bit < 8 {
                crc = (crc >> 1) ^ ((crc & 1) * 0xedb8_8320);
                bit += 1;
            }
            table[byte] = crc;
            byte += 1;
        }
        table
    };
    !bytes.iter().fold(u32::MAX, |crc, &byte| {
        (crc >> 8) ^ TABLE[(crc as u8 ^ byte) as usize]
    })
}

#[cfg(test)]
mod tests;
