//! Hand-made files, for what no writer gives: offsets that share a child, and arrays whose sizes
//! are chosen to the byte.

#![allow(dead_code, reason = "each test binary uses its part")]

/// A FlatBuffers value.
pub enum Fb {
    U8(u8),
    U16(u16),
    U32(u32),
    U64(u64),
    /// Fields by number.
    Table(Vec<(usize, Fb)>),
    Bytes(Vec<u8>),
    /// A vector of offsets, each to its own value.
    Vector(Vec<Fb>),
    /// A vector of this many offsets, all to the one value.
    Shared(usize, Box<Fb>),
    /// A vector of this many elements held in place.
    Records(usize, Vec<u8>),
}

/// `root` as a buffer. Every offset goes forward, as the format's do.
pub fn buffer(root: &Fb) -> Vec<u8> {
    let mut out = vec![0; 4];
    let at = emit(&mut out, root);
    point(&mut out, 0, at);
    out
}

fn point(out: &mut [u8], from: usize, to: usize) {
    out[from..from + 4].copy_from_slice(&((to - from) as u32).to_le_bytes());
}

/// Appends `value`, and returns where it lies.
fn emit(out: &mut Vec<u8>, value: &Fb) -> usize {
    match value {
        Fb::Table(fields) => {
            let slots = fields.iter().map(|(n, _)| n + 1).max().unwrap_or(0);
            let vtable = out.len();
            let mut places = vec![0u16; slots];
            let mut len = 4;
            for (n, value) in fields {
                places[*n] = len as u16;
                len += inline(value).map_or(4, |bytes| bytes.len());
            }
            for word in [4 + 2 * slots as u16, len as u16].iter().chain(&places) {
                out.extend(word.to_le_bytes());
            }
            let at = out.len();
            out.extend(((at - vtable) as i32).to_le_bytes());
            let mut offsets = Vec::new();
            for (_, value) in fields {
                match inline(value) {
                    Some(bytes) => out.extend(bytes),
                    None => {
                        offsets.push((out.len(), value));
                        out.extend([0; 4]);
                    }
                }
            }
            for (from, value) in offsets {
                let to = emit(out, value);
                point(out, from, to);
            }
            at
        }
        Fb::Bytes(bytes) => {
            let at = out.len();
            out.extend((bytes.len() as u32).to_le_bytes());
            out.extend(bytes);
            at
        }
        Fb::Records(count, bytes) => {
            let at = out.len();
            out.extend((*count as u32).to_le_bytes());
            out.extend(bytes);
            at
        }
        Fb::Vector(values) => {
            let at = out.len();
            out.extend((values.len() as u32).to_le_bytes());
            out.resize(out.len() + 4 * values.len(), 0);
            for (i, value) in values.iter().enumerate() {
                let to = emit(out, value);
                point(out, at + 4 + 4 * i, to);
            }
            at
        }
        Fb::Shared(count, value) => {
            let at = out.len();
            out.extend((*count as u32).to_le_bytes());
            out.resize(out.len() + 4 * count, 0);
            let to = emit(out, value);
            for i in 0..*count {
                point(out, at + 4 + 4 * i, to);
            }
            at
        }
        _ => unreachable!("a scalar is held in its table"),
    }
}

fn inline(value: &Fb) -> Option<Vec<u8>> {
    Some(match value {
        Fb::U8(v) => v.to_le_bytes().to_vec(),
        Fb::U16(v) => v.to_le_bytes().to_vec(),
        Fb::U32(v) => v.to_le_bytes().to_vec(),
        Fb::U64(v) => v.to_le_bytes().to_vec(),
        _ => return None,
    })
}

/// A Protocol Buffers message of one field of bytes.
pub fn string(number: u8, bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![number << 3 | 2];
    let mut len = bytes.len();
    while len >= 0x80 {
        out.push(len as u8 | 0x80);
        len >>= 7;
    }
    out.push(len as u8);
    out.extend(bytes);
    out
}

/// A Protocol Buffers message of varints.
pub fn message(fields: &[(u8, u64)]) -> Vec<u8> {
    let mut out = Vec::new();
    for &(number, mut value) in fields {
        out.push(number << 3);
        while value >= 0x80 {
            out.push(value as u8 | 0x80);
            value >>= 7;
        }
        out.push(value as u8);
    }
    out
}

/// The array IDs a hand-made file lists, in the order its nodes name them.
pub const PRIMITIVE: u16 = 0;
pub const VARBIN: u16 = 1;
pub const DICT: u16 = 2;
pub const RUNEND: u16 = 3;
pub const SPARSE: u16 = 4;
pub const FSST: u16 = 5;
pub const ONPAIR: u16 = 6;
pub const FIELDS: u16 = 7;
pub const BOOL: u16 = 8;
pub const FRAME: u16 = 9;
pub const ALP: u16 = 10;
pub const ALPRD: u16 = 11;
pub const TYPED: u16 = 12;
pub const PARTS: u16 = 13;
pub const DECIMAL: u16 = 14;
pub const DECIMAL_PARTS: u16 = 15;
pub const CONSTANT: u16 = 16;
const ARRAYS: [&str; 17] = [
    "vortex.primitive",
    "vortex.varbin",
    "vortex.dict",
    "vortex.runend",
    "vortex.sparse",
    "vortex.fsst",
    "vortex.onpair",
    "vortex.struct",
    "vortex.bool",
    "fastlanes.for",
    "vortex.alp",
    "vortex.alprd",
    "vortex.ext",
    "vortex.datetimeparts",
    "vortex.decimal",
    "vortex.decimal_byte_parts",
    "vortex.constant",
];
/// And the layouts'.
pub const STRUCT: u16 = 0;
pub const FLAT: u16 = 1;
pub const CHUNKED: u16 = 2;
pub const DICTIONARY: u16 = 3;
pub const ZONED: u16 = 4;
/// One that is not read.
pub const OTHER: u16 = 5;
const LAYOUTS: [&str; 6] = [
    "vortex.struct",
    "vortex.flat",
    "vortex.chunked",
    "vortex.dict",
    "vortex.zoned",
    "vortex.other",
];

/// An array's node.
pub fn node(encoding: u16, metadata: Vec<u8>, children: Vec<Fb>, buffers: &[u16]) -> Fb {
    let indices = buffers.iter().flat_map(|i| i.to_le_bytes()).collect();
    Fb::Table(vec![
        (0, Fb::U16(encoding)),
        (1, Fb::Bytes(metadata)),
        (2, Fb::Vector(children)),
        (3, Fb::Records(buffers.len(), indices)),
    ])
}

/// A segment of the array `root`, whose buffers are `buffers`.
pub fn segment(root: Fb, buffers: &[&[u8]]) -> Vec<u8> {
    let mut out = buffers.concat();
    let specs = buffers
        .iter()
        .flat_map(|b| [[0; 4], (b.len() as u32).to_le_bytes()].concat())
        .collect();
    let tree = buffer(&Fb::Table(vec![
        (0, root),
        (1, Fb::Records(buffers.len(), specs)),
    ]));
    out.extend(&tree);
    out.extend((tree.len() as u32).to_le_bytes());
    out
}

pub fn flat(rows: u64, segment: u32) -> Fb {
    Fb::Table(vec![
        (0, Fb::U16(FLAT)),
        (1, Fb::U64(rows)),
        (4, Fb::Records(1, segment.to_le_bytes().to_vec())),
    ])
}

pub fn layout(id: u16, rows: u64, metadata: Vec<u8>, children: Fb) -> Fb {
    Fb::Table(vec![
        (0, Fb::U16(id)),
        (1, Fb::U64(rows)),
        (2, Fb::Bytes(metadata)),
        (3, children),
    ])
}

pub fn name(text: &[u8]) -> Fb {
    Fb::Table(vec![(0, Fb::Bytes(text.to_vec()))])
}

/// The types of a column.
pub fn utf8() -> Fb {
    Fb::Table(vec![(0, Fb::U8(5)), (1, Fb::Table(Vec::new()))])
}

/// Text or NULL.
pub fn nullable_utf8() -> Fb {
    let of = Fb::Table(vec![(0, Fb::U8(1))]);
    Fb::Table(vec![(0, Fb::U8(5)), (1, of)])
}

pub fn u8_type() -> Fb {
    number_type(0)
}

/// An extension type of the ID `id` and of `metadata`, over values of `storage`.
pub fn extension(id: &[u8], metadata: &[u8], storage: Fb) -> Fb {
    let of = Fb::Table(vec![
        (0, Fb::Bytes(id.to_vec())),
        (1, storage),
        (2, Fb::Bytes(metadata.to_vec())),
    ]);
    Fb::Table(vec![(0, Fb::U8(9)), (1, of)])
}

/// Decimals of `precision` digits, `scale` of them after the point, which may be NULL.
pub fn decimal(precision: u8, scale: i8) -> Fb {
    let of = vec![
        (0, Fb::U8(precision)),
        (1, Fb::U8(scale as u8)),
        (2, Fb::U8(1)),
    ];
    Fb::Table(vec![(0, Fb::U8(4)), (1, Fb::Table(of))])
}

/// Signed integers of 32 or 64 bits, which may be NULL.
pub fn integer(bits: usize) -> Fb {
    let of = Fb::Table(vec![(0, Fb::U8(5 + (bits / 32) as u8)), (1, Fb::U8(1))]);
    Fb::Table(vec![(0, Fb::U8(3)), (1, of)])
}

pub fn i8_type() -> Fb {
    number_type(4)
}

/// Floats of 32 or 64 bits, which may be NULL.
pub fn float_type(bits: usize) -> Fb {
    let of = Fb::Table(vec![(0, Fb::U8(8 + (bits / 32) as u8)), (1, Fb::U8(1))]);
    Fb::Table(vec![(0, Fb::U8(3)), (1, of)])
}

fn number_type(of: u8) -> Fb {
    let of = Fb::Table(vec![(0, Fb::U8(of))]);
    Fb::Table(vec![(0, Fb::U8(3)), (1, of)])
}

/// A file's parts, each of which a test may replace.
pub struct File {
    pub rows: u64,
    pub segments: Vec<Vec<u8>>,
    pub array_specs: Fb,
    pub layout_specs: Fb,
    pub names: Fb,
    pub types: Fb,
    pub columns: Fb,
}

impl File {
    /// A file of one column, `c`.
    pub fn of(ty: Fb, rows: u64, column: Fb, segments: Vec<Vec<u8>>) -> Self {
        Self {
            rows,
            segments,
            array_specs: Fb::Vector(ARRAYS.iter().map(|id| name(id.as_bytes())).collect()),
            layout_specs: Fb::Vector(LAYOUTS.iter().map(|id| name(id.as_bytes())).collect()),
            names: Fb::Vector(vec![Fb::Bytes(b"c".to_vec())]),
            types: Fb::Vector(vec![ty]),
            columns: Fb::Vector(vec![column]),
        }
    }

    pub fn bytes(self) -> Vec<u8> {
        let mut out = b"VTXF".to_vec();
        let mut specs = Vec::new();
        for segment in &self.segments {
            specs.extend((out.len() as u64).to_le_bytes());
            specs.extend((segment.len() as u32).to_le_bytes());
            specs.extend([0; 4]);
            out.extend(segment);
        }
        let dtype = Fb::Table(vec![
            (0, Fb::U8(7)),
            (1, Fb::Table(vec![(0, self.names), (1, self.types)])),
        ]);
        let root = layout(STRUCT, self.rows, Vec::new(), self.columns);
        let footer = Fb::Table(vec![
            (0, self.array_specs),
            (1, self.layout_specs),
            (2, Fb::Records(self.segments.len(), specs)),
        ]);
        let mut spans = Vec::new();
        for (field, part) in [(0, dtype), (1, root), (3, footer)] {
            let part = buffer(&part);
            let span = vec![
                (0, Fb::U64(out.len() as u64)),
                (1, Fb::U32(part.len() as u32)),
            ];
            spans.push((field, Fb::Table(span)));
            out.extend(part);
        }
        let postscript = buffer(&Fb::Table(spans));
        out.extend(&postscript);
        out.extend(1u16.to_le_bytes());
        out.extend((postscript.len() as u16).to_le_bytes());
        out.extend(b"VTXF");
        out
    }
}
