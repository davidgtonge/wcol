//! The Parquet concat's task (`OP_PAGE_COMPACT`): it copies each input row group's column
//! chunks, pages and all, into one file, then writes a footer that places them. No page is
//! decoded. The file's bytes leave in order on port 0.
//!
//! Its output is the leading magic, every chunk's bytes in plan order, then the footer. The
//! footer is built at open, since where each chunk lands follows from the plan alone.

pub mod program;

use std::collections::VecDeque;

use crate::tasks::page_copy::program::PageCopyProgram;
use compact_parquet_thrift::encode::{ChunkPlace, ChunkStats, MAGIC_LEN};
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::WcolResult;
use wcol_parquet::{sink_columns, FileFooter, ParquetSinkColumn};

use crate::tasks::scan::task::Action;

/// The longest read asked of the host.
const READ_BYTES: u64 = 256 * 1024;
/// Reads asked of the host and not yet written out: each holds up to [`READ_BYTES`].
const READS_HELD: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Read {
    source: u16,
    offset: u64,
    length: u32,
}

/// Output bytes, or a read whose bytes have not arrived.
struct Piece {
    /// The read's ticket; 0 for the magic and the footer, which are never read.
    ticket: u32,
    bytes: Option<Vec<u8>>,
}

pub struct PageCopy {
    /// Every read, in output order; ticket `n` is `reads[n - 1]`.
    reads: Vec<Read>,
    /// How many reads have been asked of the host.
    offered: usize,
    /// What goes out next, in order.
    queue: VecDeque<Piece>,
    /// Bytes of the queue's front already written.
    written: usize,
    /// Queued once the last read is: it follows every chunk.
    footer: Option<Vec<u8>>,
}

impl PageCopy {
    pub fn open(program: &PageCopyProgram) -> WcolResult<Self> {
        let reads = reads(program);
        u32::try_from(reads.len()).map_err(|_| "a page copy has too many reads")?;
        Ok(Self {
            reads,
            offered: 0,
            queue: VecDeque::from([Piece {
                ticket: 0,
                bytes: Some(b"PAR1".to_vec()),
            }]),
            written: 0,
            footer: Some(footer(program)?),
        })
    }

    /// Bytes that are ready go out before another read is asked for, so at most
    /// [`READS_HELD`] reads' bytes are held.
    pub fn step(&mut self) -> Action {
        if self
            .queue
            .front()
            .is_some_and(|piece| piece.bytes.is_some())
        {
            return Action::Write { port: 0 };
        }
        if let Some(&read) = self.reads.get(self.offered) {
            if self.queue.len() < READS_HELD {
                self.offered += 1;
                // Cannot truncate: `open` checked the reads' count.
                let ticket = self.offered as u32;
                self.queue.push_back(Piece {
                    ticket,
                    bytes: None,
                });
                return Action::Read {
                    ticket,
                    source: read.source,
                    offset: read.offset,
                    length: read.length,
                };
            }
        } else if let Some(footer) = self.footer.take() {
            self.queue.push_back(Piece {
                ticket: 0,
                bytes: Some(footer),
            });
            return Action::Progress;
        }
        match self.finished() {
            true => Action::Finished,
            false => Action::Wait,
        }
    }

    /// Whether the whole file has been taken: its footer, queued last, too.
    pub(crate) fn finished(&self) -> bool {
        self.footer.is_none() && self.queue.is_empty()
    }

    /// The host read all of `ticket`'s bytes. Reads may complete in any order.
    pub fn complete_read(&mut self, ticket: u32, bytes: Vec<u8>) -> WcolResult<()> {
        let piece = self
            .queue
            .iter_mut()
            .find(|piece| piece.ticket == ticket && piece.bytes.is_none())
            .ok_or_else(|| format!("page copy read {ticket} is not in flight"))?;
        let asked = self.reads[ticket as usize - 1].length as usize;
        if bytes.len() != asked {
            return Err(format!(
                "page copy read {ticket} returned {} bytes, not {asked}",
                bytes.len()
            )
            .into());
        }
        piece.bytes = Some(bytes);
        Ok(())
    }

    /// Write as much of the next ready bytes as `out` holds.
    pub fn write(&mut self, out: &mut [u8]) -> usize {
        let Some(bytes) = self.queue.front().and_then(|piece| piece.bytes.as_deref()) else {
            return 0;
        };
        let rest = &bytes[self.written..];
        let n = rest.len().min(out.len());
        out[..n].copy_from_slice(&rest[..n]);
        self.written += n;
        if self.written == bytes.len() {
            self.queue.pop_front();
            self.written = 0;
        }
        n
    }
}

/// Each chunk's bytes as reads of at most [`READ_BYTES`], in output order.
fn reads(program: &PageCopyProgram) -> Vec<Read> {
    let mut reads = Vec::new();
    for group in &program.row_groups {
        for chunk in &group.chunks {
            let mut at = 0;
            while at < chunk.compressed {
                let length = (chunk.compressed - at).min(READ_BYTES);
                reads.push(Read {
                    source: group.input,
                    // Cannot overflow: the program checked each chunk's end.
                    offset: chunk.start + at,
                    length: length as u32,
                });
                at += length;
            }
        }
    }
    reads
}

/// The footer and trailer of `program`'s copy. The plan carries no statistics, so it claims none.
fn footer(program: &PageCopyProgram) -> WcolResult<Vec<u8>> {
    let mut footer = CopiedFooter::default();
    footer.push(program, std::iter::empty())?;
    Ok(footer.finish()?.concat())
}

/// The footer of a file whose chunks are laid one after another from the end of the magic: those
/// of one program, or of several in turn. Each chunk keeps its pages' sizes and where its
/// dictionary ends.
#[derive(Default)]
pub struct CopiedFooter {
    /// The programs', once there is one.
    columns: Vec<CatalogColumn>,
    row_groups: FileFooter,
    /// The bytes of the chunks so far.
    copied: u64,
}

impl CopiedFooter {
    /// Add the row groups of `program`, which has the columns of those before it. Each chunk has
    /// the next of `stats`, and none once they end.
    pub fn push(
        &mut self,
        program: &PageCopyProgram,
        mut stats: impl Iterator<Item = ChunkStats>,
    ) -> WcolResult<()> {
        if self.columns.is_empty() {
            self.columns.clone_from(&program.columns);
        } else if self.columns != program.columns {
            return Err("the copied files have different columns".into());
        }
        let columns = self.sink_columns()?;
        for group in &program.row_groups {
            let mut places = Vec::with_capacity(group.chunks.len());
            for chunk in &group.chunks {
                let at = MAGIC_LEN as u64 + self.copied;
                let end = at.checked_add(chunk.compressed);
                self.copied = end.ok_or("the copied file is too large")? - MAGIC_LEN as u64;
                places.push(ChunkPlace {
                    offset: at,
                    data_page_offset: at + chunk.dictionary,
                    dictionary_page_offset: (chunk.dictionary > 0).then_some(at),
                    compressed_size: chunk.compressed,
                    uncompressed_size: chunk.uncompressed,
                    stats: stats.next().unwrap_or_default(),
                });
            }
            let codec = program.codec.code();
            (self.row_groups).push(&columns, codec, group.rows, &places)?;
        }
        Ok(())
    }

    /// The last bytes of the file, in pieces.
    pub fn finish(self) -> WcolResult<Vec<Vec<u8>>> {
        let columns = self.sink_columns()?;
        self.row_groups.finish(&columns)
    }

    fn sink_columns(&self) -> WcolResult<Vec<ParquetSinkColumn>> {
        let ids: Vec<u32> = (0..).take(self.columns.len()).collect();
        sink_columns(&self.columns, &ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::page_copy::program::{CopiedChunk, CopiedRowGroup};
    use wcol_data::catalog::ColumnKind;
    use wcol_parquet::codec::Codec;

    /// Two inputs' one-chunk row groups: input 1's chunk takes two reads.
    fn program() -> PageCopyProgram {
        let group = |input, start, compressed| CopiedRowGroup {
            input,
            rows: 4,
            chunks: vec![CopiedChunk {
                start,
                dictionary: 0,
                compressed,
                uncompressed: compressed,
            }],
        };
        PageCopyProgram {
            inputs: 2,
            columns: vec![CatalogColumn {
                name: "v".into(),
                kind: ColumnKind::Number,
                physical: wcol_data::catalog::PhysicalType::Int64,
                type_length: 0,
                logical: wcol_data::catalog::Logical::None,
                max_def: 0,
                max_rep: 0,
                null_free: false,
            }],
            codec: Codec::Uncompressed,
            row_groups: vec![group(0, 4, 10), group(1, 100, READ_BYTES + 5)],
        }
    }

    /// Step the copy to its end, answering reads in the order `answer` picks from those held.
    fn run(copy: &mut PageCopy, answer: impl Fn(&[Read]) -> usize) -> (Vec<u8>, Vec<Read>) {
        let (mut out, mut asked, mut held) = (Vec::new(), Vec::new(), Vec::new());
        let mut slot = [0u8; 7];
        loop {
            match copy.step() {
                Action::Write { .. } => {
                    let n = copy.write(&mut slot);
                    out.extend_from_slice(&slot[..n]);
                }
                Action::Read {
                    ticket,
                    source,
                    offset,
                    length,
                } => {
                    let read = Read {
                        source,
                        offset,
                        length,
                    };
                    asked.push(read);
                    held.push((ticket, read));
                }
                Action::Progress => {}
                Action::Wait => {
                    let reads: Vec<Read> = held.iter().map(|&(_, read)| read).collect();
                    let (ticket, read) = held.remove(answer(&reads));
                    let byte = read.source as u8 + 1;
                    copy.complete_read(ticket, vec![byte; read.length as usize])
                        .unwrap();
                }
                Action::Grow => panic!("a page copy keeps no rows"),
                Action::Finished => return (out, asked),
            }
        }
    }

    #[test]
    fn chunks_go_out_in_plan_order_whichever_read_completes_first() {
        let footer = footer(&program()).unwrap();
        let answers: [fn(&[Read]) -> usize; 2] = [|_| 0, |held| held.len() - 1];
        for answer in answers {
            let mut copy = PageCopy::open(&program()).unwrap();
            let (out, asked) = run(&mut copy, answer);
            let mut expected = b"PAR1".to_vec();
            expected.extend(vec![1u8; 10]);
            expected.extend(vec![2u8; READ_BYTES as usize + 5]);
            expected.extend(&footer);
            assert!(out == expected);
            let offsets: Vec<(u16, u64, u32)> = asked
                .iter()
                .map(|read| (read.source, read.offset, read.length))
                .collect();
            let long = READ_BYTES as u32;
            assert_eq!(
                offsets,
                [(0, 4, 10), (1, 100, long), (1, 100 + READ_BYTES, 5)]
            );
        }
    }

    /// A joined export of many wide shards: its footer passes 8 MiB.
    #[test]
    fn a_footer_is_as_long_as_its_row_groups_need() {
        let mut program = program();
        program.row_groups = vec![program.row_groups[0].clone(); 250_000];
        let footer = footer(&program).unwrap();
        assert!(footer.len() > 8 << 20, "{} bytes", footer.len());
        assert!(footer.ends_with(b"PAR1"));
    }

    /// Shards of no rows have no row groups, and neither has the file they make.
    #[test]
    fn inputs_of_no_rows_make_a_file_of_none() {
        use crate::program::Cursor;
        use crate::tasks::page_copy::program::{decode_page_copy, encode_page_copy};
        let mut program = program();
        program.row_groups.clear();
        let wire = encode_page_copy(&program).unwrap();
        let decoded = decode_page_copy(&mut Cursor::new(&wire[6..])).unwrap();
        let (file, asked) = run(&mut PageCopy::open(&decoded).unwrap(), |_| 0);
        assert!(asked.is_empty());
        let footer = &file[4..file.len() - 8];
        let plan = wcol_parquet::plan_footer(footer, file.len() as u64).unwrap();
        assert_eq!((plan.rows, plan.leaves.len()), (0, 1));
    }

    #[test]
    fn a_read_must_return_what_was_asked() {
        let mut copy = PageCopy::open(&program()).unwrap();
        assert_eq!(copy.step(), Action::Write { port: 0 });
        assert_eq!(copy.write(&mut [0u8; 4]), 4);
        let Action::Read { ticket, .. } = copy.step() else {
            panic!("the copy asks for its first chunk");
        };
        assert!(copy.complete_read(ticket, vec![0; 9]).is_err());
        assert!(copy.complete_read(ticket + 5, vec![0; 10]).is_err());
        assert!(copy.complete_read(ticket, vec![0; 10]).is_ok());
    }
}
