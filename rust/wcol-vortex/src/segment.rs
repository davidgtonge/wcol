//! A segment holding one array: its buffers, then the tree that says how they make it up, then the
//! tree's length.

use std::ops::Range;

use wcol_data::error::WcolResult;

use crate::flat::{bytes, Table};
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
    ZigZag,
    FrameOfReference,
    BitPacked,
    VarBin,
    VarBinView,
    Fsst,
    OnPair,
}

impl Encoding {
    fn of(id: &str) -> WcolResult<Self> {
        Ok(match id {
            "vortex.primitive" => Self::Primitive,
            "vortex.bool" => Self::Bool,
            "vortex.constant" => Self::Constant,
            "vortex.dict" => Self::Dict,
            "vortex.runend" => Self::RunEnd,
            "vortex.sparse" => Self::Sparse,
            "vortex.sequence" => Self::Sequence,
            "vortex.zigzag" => Self::ZigZag,
            "fastlanes.for" => Self::FrameOfReference,
            "fastlanes.bitpacked" => Self::BitPacked,
            "vortex.varbin" => Self::VarBin,
            "vortex.varbinview" => Self::VarBinView,
            "vortex.fsst" => Self::Fsst,
            "vortex.onpair" => Self::OnPair,
            _ => return Err(refused(format_args!("the array encoding {id}"))),
        })
    }
}

pub(crate) struct Node {
    pub encoding: Encoding,
    pub metadata: Vec<u8>,
    /// Indices into [`Segment::nodes`].
    pub children: Vec<usize>,
    /// Ranges of [`Segment::bytes`].
    pub buffers: Vec<Range<usize>>,
}

pub(crate) struct Segment {
    pub bytes: Vec<u8>,
    /// The root is the first.
    pub nodes: Vec<Node>,
}

struct Parser<'a> {
    /// The file's array IDs, which a node names by index.
    ids: &'a [String],
    buffers: Vec<Range<usize>>,
    nodes: Vec<Node>,
    budget: usize,
}

impl Parser<'_> {
    fn node(&mut self, table: Table<'_>, depth: u32) -> WcolResult<usize> {
        if depth > MAX_DEPTH {
            return Err(damaged("arrays nested too deep"));
        }
        self.budget = self
            .budget
            .checked_sub(1)
            .ok_or_else(|| damaged("an array of too many nodes"))?;
        let id = self
            .ids
            .get(usize::from(table.u16(0)?))
            .ok_or_else(|| damaged("an array of an unlisted ID"))?;
        let encoding = Encoding::of(id)?;
        let indices = table.vector(3, 2)?;
        let mut buffers = Vec::new();
        for i in 0..indices.len {
            let index = usize::from(u16::from_le_bytes(indices.record(i)?));
            let buffer = self
                .buffers
                .get(index)
                .ok_or_else(|| damaged("an array of an unlisted buffer"))?;
            buffers.push(buffer.clone());
        }
        let at = self.nodes.len();
        self.nodes.push(Node {
            encoding,
            metadata: table.bytes(1)?.to_vec(),
            children: Vec::new(),
            buffers,
        });
        let children = table.vector(2, 4)?;
        for i in 0..children.len {
            let child = self.node(children.table(i)?, depth + 1)?;
            self.nodes[at].children.push(child);
        }
        Ok(at)
    }
}

pub(crate) fn parse(segment: Vec<u8>, ids: &[String]) -> WcolResult<Segment> {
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
    for i in 0..specs.len {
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

    let mut parser = Parser {
        ids,
        buffers,
        nodes: Vec::new(),
        budget: len,
    };
    let root = array
        .table(0)?
        .ok_or_else(|| damaged("a segment without an array"))?;
    parser.node(root, 0)?;
    let nodes = parser.nodes;
    Ok(Segment {
        bytes: segment,
        nodes,
    })
}
