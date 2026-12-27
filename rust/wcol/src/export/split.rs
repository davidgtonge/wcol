//! The files of one task whose rows `partitionBy` splits. The task sends them all down one
//! stream, as the frames that `wcol_exec::tasks::row_sink::partitioned` describes: here each
//! file's bytes go to it, in the folder its partition's path names (`Name=value/...`).

use std::collections::HashMap;
use std::fmt::Display;
use std::fs::{self, File};
use std::io::{self, ErrorKind, Write};
use std::path::PathBuf;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::row_sink::partitioned::{FRAME_CLOSE, FRAME_DATA, FRAME_OPEN};

use super::{new_file, Written};
use crate::open_file::path_failed;
use wcol_host::file_at::write_next;

/// Where the stream is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Frame {
    /// At a frame's header.
    Header,
    /// At the path of the file `slot`.
    Path { slot: u32, len: usize },
    /// `left` bytes from the end of a frame of file `slot`'s bytes.
    Data { slot: u32, left: usize },
}

pub(super) struct SplitFiles {
    /// The folder the partitions' folders go in.
    root: PathBuf,
    /// The task's place among those that write, which names its files apart from theirs.
    writer: usize,
    frame: Frame,
    /// What has come of a header or a path.
    held: Vec<u8>,
    /// The files not closed yet, by slot.
    open: HashMap<u32, File>,
    /// The bytes written, and the files closed with their rows.
    written: Written,
}

impl SplitFiles {
    pub(super) fn new(root: PathBuf, writer: usize) -> Self {
        Self {
            root,
            writer,
            frame: Frame::Header,
            held: Vec::new(),
            open: HashMap::new(),
            written: Written::default(),
        }
    }

    /// What the task wrote, once its stream has ended.
    pub(super) fn written(&self) -> WcolResult<Written> {
        match self.frame == Frame::Header && self.held.is_empty() && self.open.is_empty() {
            true => Ok(self.written),
            false => Err("a partitioned export's stream ended inside a file".into()),
        }
    }

    /// The bytes that the header or path the stream is at has, `next` its next byte.
    fn needs(&self, next: u8) -> io::Result<usize> {
        match (self.frame, self.held.first().unwrap_or(&next)) {
            (Frame::Path { len, .. }, _) => Ok(len),
            (_, &(FRAME_OPEN | FRAME_DATA)) => Ok(9),
            (_, &FRAME_CLOSE) => Ok(13),
            (_, tag) => Err(malformed(format!("frame {tag}"))),
        }
    }

    /// Take a whole header or path: where the stream is then.
    fn take(&mut self, held: &[u8]) -> io::Result<Frame> {
        if let Frame::Path { slot, .. } = self.frame {
            let path = std::str::from_utf8(held).map_err(malformed)?;
            let file = self.create(slot, path)?;
            self.open.insert(slot, file);
            return Ok(Frame::Header);
        }
        let number = |bytes: &[u8]| {
            let digits = bytes.iter().rev();
            digits.fold(0u64, |number, &byte| number << 8 | u64::from(byte))
        };
        let (slot, last) = (number(&held[1..5]) as u32, number(&held[5..]));
        Ok(match held[0] {
            FRAME_CLOSE => {
                self.open.remove(&slot).ok_or_else(|| not_open(slot))?;
                self.written.rows += last;
                self.written.files += 1;
                Frame::Header
            }
            FRAME_OPEN => Frame::Path {
                slot,
                len: last as usize,
            },
            _ => Frame::Data {
                slot,
                left: last as usize,
            },
        })
    }

    /// The new file `slot` in the folder `path`. Each folder is made in one that is there, so an
    /// export that is being removed is not made again.
    fn create(&self, slot: u32, path: &str) -> io::Result<File> {
        let mut folder = self.root.clone();
        for name in path.split('/') {
            folder.push(name);
            match fs::create_dir(&folder) {
                Err(err) if err.kind() != ErrorKind::AlreadyExists => {
                    return Err(io::Error::other(path_failed(&folder, err)))
                }
                _ => {}
            }
        }
        // A disk that ignores case gives `P=a` for `P=A`, whose rows would read back as the other's.
        if !fs::canonicalize(&folder)?.ends_with(path) {
            let why = format!("this disk has one name for {path} and a value in other case");
            return Err(io::Error::other(WcolError::new(ErrorClass::Refused, why)));
        }
        new_file(&folder.join(format!("part-{:05}-{slot}.parquet", self.writer)))
    }
}

impl Write for SplitFiles {
    /// Take what `bytes` begins with: bytes of a file, or of one header or path.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(&next) = bytes.first() else {
            return Ok(0);
        };
        if let Frame::Data { slot, left } = self.frame {
            let n = left.min(bytes.len());
            let file = self.open.get_mut(&slot).ok_or_else(|| not_open(slot))?;
            write_next(file, &bytes[..n])?;
            self.written.bytes += n as u64;
            self.frame = match left - n {
                0 => Frame::Header,
                left => Frame::Data { slot, left },
            };
            return Ok(n);
        }
        let needs = self.needs(next)?;
        let n = (needs - self.held.len()).min(bytes.len());
        self.held.extend_from_slice(&bytes[..n]);
        if self.held.len() == needs {
            let held = std::mem::take(&mut self.held);
            self.frame = self.take(&held)?;
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A stream that is not as the engine makes one.
fn malformed(why: impl Display) -> io::Error {
    io::Error::other(WcolError::from(format!(
        "a partitioned export's stream: {why}"
    )))
}

fn not_open(slot: u32) -> io::Error {
    malformed(format!("file {slot} is not open"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stream that is none is the engine's own fault: no other attempt would do better.
    #[test]
    fn a_malformed_stream_is_a_bug() {
        let closed = [&[FRAME_CLOSE][..], &[0; 12]].concat();
        for stream in [&[u8::MAX][..], &closed] {
            let mut files = SplitFiles::new(PathBuf::new(), 0);
            let why = files.write_all(stream).unwrap_err();
            let why = why.downcast::<WcolError>().unwrap();
            assert_eq!(why.class(), ErrorClass::Bug, "{why}");
        }
    }
}
