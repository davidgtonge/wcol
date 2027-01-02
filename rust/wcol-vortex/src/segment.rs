//! A segment holding one array: its buffers, then the tree that says how they make it up, then the
//! tree's length.

use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::Range;

use wcol_data::error::WcolResult;

use crate::flat::{bytes, Table, Vector};
use crate::{damaged, refused};

/// Deeper than a writer nests arrays: ClickBench's go five deep. Decoders recurse without a
/// limit of their own, and searching runs or patches decodes a child per step.
const MAX_DEPTH: u32 = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Encoding {
    Primitive,
    Bool,
    Constant,
    Dict,
    RunEnd,
    Sparse,
    Sequence,
    Alp,
    AlpRd,
    /// Values of an extension type, as the array of what it is stored as.
    Extension,
    DateTimeParts,
    Decimal,
    DecimalParts,
    ZigZag,
    FrameOfReference,
    BitPacked,
    VarBin,
    VarBinView,
    Fsst,
    OnPair,
    /// Of a zone map alone: a column of structs is refused by its type.
    Struct,
}

impl Encoding {
    fn of(id: &str) -> Option<Self> {
        Some(match id {
            "vortex.primitive" => Self::Primitive,
            "vortex.bool" => Self::Bool,
            "vortex.constant" => Self::Constant,
            "vortex.dict" => Self::Dict,
            "vortex.runend" => Self::RunEnd,
            "vortex.sparse" => Self::Sparse,
            "vortex.sequence" => Self::Sequence,
            "vortex.alp" => Self::Alp,
            "vortex.alprd" => Self::AlpRd,
            "vortex.ext" => Self::Extension,
            "vortex.datetimeparts" => Self::DateTimeParts,
            "vortex.decimal" => Self::Decimal,
            "vortex.decimal_byte_parts" => Self::DecimalParts,
            "vortex.zigzag" => Self::ZigZag,
            "fastlanes.for" => Self::FrameOfReference,
            "fastlanes.bitpacked" => Self::BitPacked,
            "vortex.varbin" => Self::VarBin,
            "vortex.varbinview" => Self::VarBinView,
            "vortex.fsst" => Self::Fsst,
            "vortex.onpair" => Self::OnPair,
            "vortex.struct" => Self::Struct,
            _ => return None,
        })
    }
}

/// What a file lists as an array ID: one read, or the name to refuse.
pub(crate) type ArrayId = Result<Encoding, String>;

pub(crate) fn array_id(id: &str) -> ArrayId {
    Encoding::of(id).ok_or_else(|| id.to_string())
}

/// An array, read where it lies: any number of offsets may share a node, so none is copied.
#[derive(Clone, Copy)]
pub(crate) struct Node<'a> {
    table: Table<'a>,
    depth: u32,
    pub encoding: Encoding,
    pub metadata: &'a [u8],
    children: Vector<'a>,
    buffers: Vector<'a>,
}

impl<'a> Node<'a> {
    fn new(table: Table<'a>, ids: &[ArrayId], depth: u32) -> WcolResult<Self> {
        if depth > MAX_DEPTH {
            return Err(damaged("arrays nested too deep"));
        }
        let encoding = match ids.get(usize::from(table.u16(0)?)) {
            Some(Ok(encoding)) => *encoding,
            Some(Err(id)) => return Err(refused(format_args!("the array encoding {id}"))),
            None => return Err(damaged("an array of an unlisted ID")),
        };
        Ok(Self {
            table,
            depth,
            encoding,
            metadata: table.bytes(1)?,
            children: table.vector(2, 4)?,
            buffers: table.vector(3, 2)?,
        })
    }

    /// Where the node lies, which tells it from the segment's others.
    pub fn key(&self) -> usize {
        self.table.position()
    }

    pub fn children(&self) -> usize {
        self.children.len
    }

    pub fn buffers(&self) -> usize {
        self.buffers.len
    }

    pub fn child(&self, i: usize, ids: &[ArrayId]) -> WcolResult<Self> {
        if i >= self.children.len {
            return Err(damaged("an array lacks a child"));
        }
        Self::new(self.children.table(i)?, ids, self.depth + 1)
    }
}

pub(crate) struct Segment {
    pub bytes: Vec<u8>,
    /// Where the array's tree lies in [`Segment::bytes`].
    tree: Range<usize>,
    /// The buffers a node's indices, of 16 bits, can name.
    buffers: Vec<Range<usize>>,
    pub passed: Passed,
}

/// Where the ranges of rows last read of a segment's run ends and patches begin and end in them, by
/// the key of their array, so that the next range's are found without a search of them all. It only
/// says where to look first.
#[derive(Default)]
pub(crate) struct Passed(RefCell<HashMap<usize, [(u64, usize); 2]>>);

impl Passed {
    /// A place in the array `key` that is not past those of `row`, as near as is known.
    pub fn before(&self, key: usize, row: u64) -> usize {
        let passed = self.0.borrow();
        let known = passed.get(&key).into_iter().flatten().rev();
        known
            .copied()
            .find(|&(of, _)| of <= row)
            .map_or(0, |(_, at)| at)
    }

    pub fn keep(&self, key: usize, known: [(u64, usize); 2]) {
        self.0.borrow_mut().insert(key, known);
    }
}

impl Segment {
    pub fn root<'a>(&'a self, ids: &[ArrayId]) -> WcolResult<Node<'a>> {
        let root = Table::root(&self.bytes[self.tree.clone()])?
            .table(0)?
            .ok_or_else(|| damaged("a segment without an array"))?;
        Node::new(root, ids, 0)
    }

    /// The bytes of `node`'s `i`th buffer.
    pub fn buffer(&self, node: &Node<'_>, i: usize) -> WcolResult<&[u8]> {
        if i >= node.buffers.len {
            return Err(damaged("an array lacks a buffer"));
        }
        let index = usize::from(u16::from_le_bytes(node.buffers.record(i)?));
        let range = self
            .buffers
            .get(index)
            .ok_or_else(|| damaged("an array of an unlisted buffer"))?;
        Ok(&self.bytes[range.clone()])
    }
}

pub(crate) fn parse(segment: Vec<u8>) -> WcolResult<Segment> {
    let end = segment
        .len()
        .checked_sub(4)
        .ok_or_else(|| damaged("a segment too short"))?;
    let len = u32::from_le_bytes(bytes(&segment, end)?) as usize;
    let data = end
        .checked_sub(len)
        .ok_or_else(|| damaged("an array tree longer than its segment"))?;
    let array = Table::root(&segment[data..end])?;

    let specs = array.vector(1, 8)?;
    let mut buffers = Vec::new();
    let mut at = 0usize;
    for i in 0..specs.len.min(1 << 16) {
        // Padding (u16), alignment, compression, length (u32).
        let spec: [u8; 8] = specs.record(i)?;
        if spec[3] != 0 {
            return Err(refused("a compressed buffer"));
        }
        let start = at + usize::from(u16::from_le_bytes([spec[0], spec[1]]));
        at = start
            .checked_add(u32::from_le_bytes(bytes(&spec, 4)?) as usize)
            .filter(|&end| end <= data)
            .ok_or_else(|| damaged("a buffer past its segment"))?;
        buffers.push(start..at);
    }

    Ok(Segment {
        bytes: segment,
        tree: data..end,
        buffers,
        passed: Passed::default(),
    })
}
