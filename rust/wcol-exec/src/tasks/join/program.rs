//! The join task's program, `OP_JOIN`: the ports each side's rows arrive on and how their
//! columns are numbered in the joined rows, the key pairs they join on, and what becomes of
//! the joined rows: the columns computed over them, its filter and its output stage, a scan's
//! ([`ScanOutput`]).

use crate::program::codec::{decode_predicate, encode_predicate, push_u32};
use crate::program::compute::{decode_computed, encode_computed, Computed};
use crate::program::cursor::Cursor;
use crate::program::error::{Malformed, ProgramKind, WireError};
use crate::program::stream_program::{decode_catalog, encode_catalog, plan_header, OP_JOIN};
use crate::tasks::scan::program::{
    computed_bytes, decode_output, encode_output, output_bytes, predicates_bytes, sets, vec_bytes,
    ScanOutput,
};
use wcol_data::catalog::PhysicalType::{Boolean, Int32, Int64};
use wcol_data::catalog::{CatalogColumn, ColumnKind, Logical, PhysicalType, MAX_GROUP_KEYS};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_predicate::{Bits, Predicate};

const JOIN_WIRE_VERSION: u8 = 12;

/// A side of a join: the one whose rows a table holds, or the one that probes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Build,
    Probe,
}

/// Which rows a join keeps, of the pairs of a build row and a probe row whose keys are equal
/// and that its residual keeps: those pairs (`Inner`); those, and each row of one side that is in
/// none, the other side's columns NULL (`Outer`), or of either side (`Full`); each probe row that
/// is in at least one, once (`Semi`); each probe row that is in none (`Anti`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Full,
    Outer(Side),
    Semi,
    Anti,
}

pub(super) const KINDS: [JoinKind; 6] = [
    JoinKind::Inner,
    JoinKind::Full,
    JoinKind::Outer(Side::Build),
    JoinKind::Outer(Side::Probe),
    JoinKind::Semi,
    JoinKind::Anti,
];

/// What a join has of each of its sides.
#[derive(Clone, Debug, PartialEq)]
pub struct Sides<T> {
    /// The side whose rows a table holds, which come first.
    pub build: T,
    pub probe: T,
}

/// One part of the key the sides join on: the build side's column and the probe side's,
/// equal by `=`, which a NULL never is, or, `null_safe`, by `IS NOT DISTINCT FROM`, which two
/// NULLs are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyPair {
    pub build: u32,
    pub probe: u32,
    pub null_safe: bool,
}

/// One join task: one partition of the exchange both sides send their rows through by their
/// keys' hash. Its input ports are the build side's producers, then the probe side's; a joined
/// row holds the probe row's columns, then the build row's, numbered in one `catalog`.
#[derive(Clone, Debug, PartialEq)]
pub struct JoinProgram {
    pub kind: JoinKind,
    pub build_ports: u32,
    pub probe_ports: u32,
    /// Each side's columns as its producers number them, and in the joined rows.
    pub sides: Sides<Vec<Renamed>>,
    pub keys: Vec<KeyPair>,
    /// Predicates a pair of equal keys must pass to match, over the joined rows and the
    /// columns computed over them: a probe row whose pairs all fail has no match.
    pub residual: Vec<Predicate>,
    pub batch_rows: u32,
    pub catalog: Vec<CatalogColumn>,
    /// Columns computed over the joined rows, each from columns before it.
    pub computed: Vec<Computed>,
    /// Predicates every joined row it keeps passes.
    pub filter: Vec<Predicate>,
    pub output: ScanOutput,
}

/// A side's column `from`, as its producers send it, is the joined rows' column `to`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Renamed {
    pub from: u32,
    pub to: u32,
}

impl JoinProgram {
    /// The heap the program holds, decoded or cloned, as
    /// [`ScanProgram::heap_bytes`](crate::tasks::scan::program::ScanProgram::heap_bytes) counts a
    /// scan's.
    pub fn heap_bytes(&self) -> usize {
        let names = self.catalog.iter().map(|column| column.name.len());
        vec_bytes(&self.sides.build)
            + vec_bytes(&self.sides.probe)
            + vec_bytes(&self.keys)
            + predicates_bytes(&self.residual)
            + vec_bytes(&self.catalog)
            + names.sum::<usize>()
            + computed_bytes(&self.computed)
            + predicates_bytes(&self.filter)
            + output_bytes(&self.output)
    }

    /// The sets of integers its filter tests for, which every clone of the program shares.
    pub fn sets(&self) -> Vec<&Bits> {
        sets(&self.filter)
    }

    /// The input ports it reads: the build side's, then the probe side's.
    pub fn input_ports(&self) -> u32 {
        self.build_ports.saturating_add(self.probe_ports)
    }

    /// The key pairs it joins on, checked: at least one, and in each pair an integer column
    /// on each side, of one logical type, or a text column on each. Float keys are refused.
    pub fn keys(&self) -> WcolResult<&[KeyPair]> {
        let refused = |why: &str| WcolError::new(ErrorClass::Refused, format!("a join {why}"));
        if self.keys.is_empty() || self.keys.len() > MAX_GROUP_KEYS {
            return Err(refused("on no key, or on more parts than a GROUP BY's"));
        }
        let kind = |column: u32| {
            let column = self.catalog.get(column as usize)?;
            match (column.kind(), column.logical) {
                (ColumnKind::Text, _) => Some((ColumnKind::Text, Logical::None)),
                (ColumnKind::Number, _) if !joins_on(column.physical) => None,
                // Plain integers of any width are one type: each is its stored value. So is a
                // DECIMAL of no digits after the point, and those of one scale, of any precision:
                // the planner's comparison (`Columns::comparands`) puts two scales in one.
                (
                    ColumnKind::Number,
                    Logical::Integer { .. } | Logical::Decimal { scale: 0, .. },
                ) => Some((ColumnKind::Number, Logical::None)),
                (ColumnKind::Number, Logical::Decimal { scale, .. }) => {
                    let precision = 0;
                    Some((ColumnKind::Number, Logical::Decimal { precision, scale }))
                }
                (ColumnKind::Number, logical) => Some((ColumnKind::Number, logical)),
            }
        };
        // A computed column has the type the planner gave it, of the file's column it is compared
        // with: this guards two files' columns, and the planner's comparison that one.
        for pair in &self.keys {
            match (kind(pair.build), kind(pair.probe)) {
                (Some(build), Some(probe)) if build == probe => {}
                (Some(_), Some(_)) => return Err(refused("key of two types")),
                _ => return Err(refused("key that is not an integer or text column")),
            }
        }
        Ok(&self.keys)
    }
}

/// Whether a join takes a column stored as `physical` as a key: an integer or text, not a float.
pub fn joins_on(physical: PhysicalType) -> bool {
    matches!(physical, Boolean | Int32 | Int64) || physical.is_bytes()
}

impl JoinKind {
    /// The kind that keeps the same rows once the table holds the other side's, if one does: a
    /// SEMI or ANTI join keeps probe rows alone.
    pub(super) fn sides_swapped(self) -> Option<Self> {
        match self {
            Self::Inner | Self::Full => Some(self),
            Self::Outer(Side::Build) => Some(Self::Outer(Side::Probe)),
            Self::Outer(Side::Probe) => Some(Self::Outer(Side::Build)),
            Self::Semi | Self::Anti => None,
        }
    }

    /// Whether it keeps the build rows of no match.
    pub(super) fn keeps_build(self) -> bool {
        matches!(self, Self::Full | Self::Outer(Side::Build))
    }
}

/// The place of `kind` in [`KINDS`].
fn kind_tag(kind: JoinKind) -> u8 {
    match kind {
        JoinKind::Inner => 0,
        JoinKind::Full => 1,
        JoinKind::Outer(Side::Build) => 2,
        JoinKind::Outer(Side::Probe) => 3,
        JoinKind::Semi => 4,
        JoinKind::Anti => 5,
    }
}

pub fn encode_join_program(program: &JoinProgram) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(kind_tag(program.kind));
    push_u32(&mut body, program.build_ports);
    push_u32(&mut body, program.probe_ports);
    for side in [&program.sides.build, &program.sides.probe] {
        push_u32(&mut body, side.len() as u32);
        for renamed in side {
            push_u32(&mut body, renamed.from);
            push_u32(&mut body, renamed.to);
        }
    }
    push_u32(&mut body, program.keys.len() as u32);
    for pair in &program.keys {
        push_u32(&mut body, pair.build);
        push_u32(&mut body, pair.probe);
        body.push(u8::from(pair.null_safe));
    }
    push_u32(&mut body, program.residual.len() as u32);
    for predicate in &program.residual {
        encode_predicate(predicate, &mut body);
    }
    push_u32(&mut body, program.computed.len() as u32);
    for computed in &program.computed {
        encode_computed(computed, &mut body);
    }
    push_u32(&mut body, program.filter.len() as u32);
    for predicate in &program.filter {
        encode_predicate(predicate, &mut body);
    }
    encode_output(&program.output, &mut body);
    let mut out = plan_header(OP_JOIN, JOIN_WIRE_VERSION);
    out.extend_from_slice(&program.batch_rows.to_le_bytes());
    encode_catalog(&mut out, &program.catalog);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
    out
}

/// The body of a join program, after its opcode.
pub fn decode_join_program(cur: &mut Cursor<'_>) -> Result<JoinProgram, WireError> {
    read_program(cur).map_err(|why| ProgramKind::Join.malformed(why))
}

fn read_program(cur: &mut Cursor<'_>) -> Result<JoinProgram, Malformed> {
    cur.version(JOIN_WIRE_VERSION)?;
    let batch_rows = cur.u32()?;
    let catalog = decode_catalog(cur)?;
    let mut body = Cursor::new(cur.bytes()?);
    cur.end()?;
    let kind = body.tag(&KINDS, "kind of join")?;
    let build_ports = body.u32()?;
    let probe_ports = body.u32()?;
    let renamed = |cur: &mut Cursor<'_>| {
        Ok(Renamed {
            from: cur.u32()?,
            to: cur.u32()?,
        })
    };
    let build = body.list(renamed)?;
    let probe = body.list(renamed)?;
    let keys = body.list(|cur| {
        Ok(KeyPair {
            build: cur.u32()?,
            probe: cur.u32()?,
            null_safe: cur.flag("join key's flag")?,
        })
    })?;
    let residual = body.list(decode_predicate)?;
    let computed = body.list(decode_computed)?;
    let filter = body.list(decode_predicate)?;
    let output = decode_output(&mut body)?;
    body.end()?;
    Ok(JoinProgram {
        kind,
        build_ports,
        probe_ports,
        sides: Sides { build, probe },
        keys,
        residual,
        batch_rows,
        catalog,
        computed,
        filter,
        output,
    })
}
