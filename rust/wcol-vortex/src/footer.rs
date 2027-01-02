//! The end of a file: the postscript, which says where the schema, the layouts and the segment
//! map lie, and those three.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::flat::{bytes, utf8, Table, Vector};
use crate::layout::{Column, Layouts, Span};
use crate::types;
use crate::{damaged, refused};

const MAGIC: &[u8; 4] = b"VTXF";
/// The version and the postscript's length, and the magic again.
const END: usize = 8;
/// What a postscript's length can say, and so what the first read of a file's end should give.
pub(crate) const FIRST_TAIL: u64 = u16::MAX as u64 + END as u64;
/// The most bytes of schema, layouts and segment map that are read.
const MAX_METADATA: u64 = 64 << 20;
/// The most IDs of a kind a file may list, and the longest read: offsets may share a string.
const MAX_IDS: usize = 1024;
const MAX_ID: usize = 64;

/// What a file's end says of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct File {
    pub rows: u64,
    /// All of its columns, in order.
    pub columns: Vec<Listed>,
    /// As [`Footer::arrays`].
    pub arrays: Vec<String>,
}

/// A column that a file lists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Listed {
    Read(Column),
    /// Of a type or in a layout that is not read, as `why` says.
    Unread {
        name: String,
        why: String,
    },
}

impl Listed {
    pub fn name(&self) -> &str {
        match self {
            Self::Read(column) => &column.name,
            Self::Unread { name, .. } => name,
        }
    }

    pub fn read(&self) -> WcolResult<&Column> {
        match self {
            Self::Read(column) => Ok(column),
            Self::Unread { name, why } => {
                let why = format!("column {name}: {why}");
                Err(WcolError::new(ErrorClass::Refused, why))
            }
        }
    }
}

impl File {
    /// What a scan of the columns at `places`, in that order, needs to know.
    pub fn only(&self, places: &[usize]) -> WcolResult<Footer> {
        let listed = places.iter().filter_map(|&place| self.columns.get(place));
        Ok(Footer {
            rows: self.rows,
            columns: listed
                .map(|listed| listed.read().cloned())
                .collect::<WcolResult<_>>()?,
            arrays: self.arrays.clone(),
        })
    }
}

/// What a scan needs to know of a file and of the columns it reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Footer {
    pub rows: u64,
    pub columns: Vec<Column>,
    /// The IDs of the array encodings, which a segment's tree names by index.
    pub arrays: Vec<String>,
}

pub enum Opening {
    /// The footer starts before the bytes given: give the file's from `offset` to its end.
    More {
        offset: u64,
    },
    Footer(File),
}

/// Reads the footer of a file of `file_len` bytes from `tail`, its last bytes: 64 KiB and a
/// little (`Opening::More` says from where if that is not enough).
pub fn open(file_len: u64, tail: &[u8]) -> WcolResult<Opening> {
    let start = file_len
        .checked_sub(tail.len() as u64)
        .ok_or_else(|| damaged("more bytes than the file has"))?;
    if file_len < (END + MAGIC.len()) as u64 {
        return Err(damaged("too short to be one"));
    }
    if tail.len() < END {
        return Ok(Opening::More {
            offset: file_len.saturating_sub(FIRST_TAIL),
        });
    }
    let end: [u8; END] = bytes(tail, tail.len() - END)?;
    if &end[4..] != MAGIC {
        return Err(damaged("it does not end in VTXF"));
    }
    if u16::from_le_bytes([end[0], end[1]]) != 1 {
        return Err(refused("a file of a version other than 1"));
    }
    let len = usize::from(u16::from_le_bytes([end[2], end[3]]));
    let Some(at) = tail.len().checked_sub(END + len) else {
        return match file_len.checked_sub((END + len) as u64) {
            Some(offset) => Ok(Opening::More { offset }),
            None => Err(damaged("a postscript longer than the file")),
        };
    };
    let postscript = Table::root(&tail[at..at + len])?;

    // Where the dtype, the layout and the footer lie: fields 0, 1 and 3.
    let mut spans = [(0u64, 0u32); 3];
    for (span, field) in spans.iter_mut().zip([0, 1, 3]) {
        let segment = postscript
            .table(field)?
            .ok_or_else(|| refused("a file without its schema, layouts or segment map"))?;
        if segment.table(3)?.is_some() || segment.table(4)?.is_some() {
            return Err(refused("compressed or encrypted metadata"));
        }
        *span = (segment.u64(0)?, segment.u32(1)?);
        if span
            .0
            .checked_add(u64::from(span.1))
            .is_none_or(|end| end > file_len)
        {
            return Err(damaged("metadata past the end of the file"));
        }
        if u64::from(span.1) > MAX_METADATA {
            return Err(refused("metadata of more than 64 MiB"));
        }
    }
    let first = spans.iter().map(|span| span.0).min().unwrap_or(0);
    if first < start {
        if file_len - first > 3 * MAX_METADATA {
            return Err(refused("metadata spread over more than 192 MiB"));
        }
        return Ok(Opening::More { offset: first });
    }
    let [dtype, layout, footer] =
        spans.map(|(offset, len)| &tail[(offset - start) as usize..][..len as usize]);
    read(file_len, dtype, layout, footer).map(Opening::Footer)
}

/// An ID the file names something by, whose bytes other names may share.
pub(crate) fn id(id: &[u8]) -> WcolResult<&str> {
    if id.len() > MAX_ID {
        return Err(refused("an ID of more than 64 bytes"));
    }
    utf8(id)
}

/// The IDs a footer lists in `specs`.
fn ids(specs: Vector<'_>) -> WcolResult<Vec<&str>> {
    if specs.len > MAX_IDS {
        return Err(refused("a file that lists more than 1,024 IDs"));
    }
    (0..specs.len)
        .map(|i| id(specs.table(i)?.bytes(0)?))
        .collect()
}

fn read(file_len: u64, dtype: &[u8], layout: &[u8], footer: &[u8]) -> WcolResult<File> {
    let footer = Table::root(footer)?;
    let arrays = (ids(footer.vector(0, 4)?)?.into_iter())
        .map(str::to_string)
        .collect();
    let layout_ids = ids(footer.vector(1, 4)?)?;
    if footer.vector(3, 4)?.len != 0 || footer.vector(4, 4)?.len != 0 {
        return Err(refused("compressed or encrypted segments"));
    }
    let specs = footer.vector(2, 16)?;
    let mut segments = Vec::with_capacity(specs.len);
    for i in 0..specs.len {
        let spec: [u8; 16] = specs.record(i)?;
        let offset = u64::from_le_bytes(bytes(&spec, 0)?);
        let len = u32::from_le_bytes(bytes(&spec, 8)?);
        if offset
            .checked_add(u64::from(len))
            .is_none_or(|end| end > file_len)
        {
            return Err(damaged("a segment past the end of the file"));
        }
        segments.push(Span { offset, len });
    }

    // The root's type is a struct (tag 7) of the columns.
    let dtype_len = dtype.len();
    let dtype = Table::root(dtype)?;
    if dtype.u8(0)? != 7 {
        return Err(refused("a file whose rows are not of columns"));
    }
    let of = dtype
        .table(1)?
        .ok_or_else(|| damaged("a type of no kind"))?;
    let (names, dtypes) = (of.vector(0, 4)?, of.vector(1, 4)?);
    if names.len != dtypes.len {
        return Err(damaged("a schema of names without types"));
    }
    if of.u8(2)? != 0 {
        return Err(refused("rows that may be NULL whole"));
    }

    let mut layouts = Layouts {
        ids: layout_ids,
        claimed: vec![false; segments.len()],
        segments,
        budget: layout.len(),
    };
    let root = Table::root(layout)?;
    if layouts.id(root)? != "vortex.struct" {
        return Err(refused("a file whose root layout is not vortex.struct"));
    }
    let rows = root.u64(1)?;
    let children = root.vector(3, 4)?;
    if children.len != names.len {
        return Err(damaged("a column without a layout"));
    }
    let mut columns = Vec::with_capacity(names.len);
    // Names of their own lie within the schema: shared ones would be copied for each column.
    let mut names_left = dtype_len;
    for i in 0..names.len {
        let name = names.bytes(i)?;
        names_left = names_left
            .checked_sub(name.len())
            .ok_or_else(|| damaged("column names longer than the schema"))?;
        let name = utf8(name)?.to_string();
        let read = types::column(dtypes.table(i)?).and_then(|typed| {
            let mut column = Column {
                id: i as u32,
                name: name.clone(),
                ty: typed.ty,
                logical: typed.logical,
                nullable: typed.nullable,
                chunks: Vec::new(),
                dictionaries: Vec::new(),
                zones: None,
            };
            let held = layouts.chunks(children.table(i)?, &mut column, None, 0)?;
            if held != rows {
                return Err(damaged("a column of another length than the file"));
            }
            Ok(column)
        });
        columns.push(match read {
            Ok(column) => Listed::Read(column),
            Err(why) if why.class() == ErrorClass::Refused => Listed::Unread {
                name,
                why: why.to_string(),
            },
            Err(why) => return Err(why.context(format_args!("column {name}"))),
        });
    }
    Ok(File {
        rows,
        columns,
        arrays,
    })
}
