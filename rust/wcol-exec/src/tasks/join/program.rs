//! The join task's program, `OP_JOIN`: the ports each side's rows arrive on and how their
//! columns are numbered in the joined rows, the key pairs they join on, and what becomes of
//! the joined rows: the columns computed over them, its filter and its output stage, a scan's
//! ([`ScanOutput`]).

use crate::program::codec::{
    decode_predicate, encode_predicate, push_u32, read_list, read_u32, read_u8, LogicalWireError,
};
use crate::program::compute::{decode_computed, encode_computed, Computed};
use crate::program::stream_program::{encode_catalog, plan_header, PlanCursor, OP_JOIN};
use crate::tasks::scan::program::{decode_output, encode_output, ScanOutput};
use wcol_data::catalog::PhysicalType::{Boolean, Int32, Int64};
use wcol_data::catalog::{CatalogColumn, ColumnKind, Logical, PhysicalType, MAX_GROUP_KEYS};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_predicate::Predicate;

const JOIN_WIRE_VERSION: u8 = 6;

/// Which rows a join keeps, of the pairs of a build row and a probe row whose keys are equal
/// and that its residual keeps: those pairs (`Inner`); those, and each probe row of none with
/// its build columns NULL (`Left`); those of `Left`, and each build row of none with its probe
/// columns NULL (`Full`); each probe row of at least one, once (`Semi`); each probe row of none
/// (`Anti`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Full,
    Semi,
    Anti,
}

const KINDS: [JoinKind; 5] = [
    JoinKind::Inner,
    JoinKind::Left,
    JoinKind::Full,
    JoinKind::Semi,
    JoinKind::Anti,
];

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
    /// Each side's columns as its producers number them, and in the joined rows: build, probe.
    pub sides: [Vec<Renamed>; 2],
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
            match (column.kind, column.logical) {
                (ColumnKind::Text, _) => Some((ColumnKind::Text, Logical::None)),
                (ColumnKind::Number, _) if !joins_on(column.physical) => None,
                // Plain integers of any width are one type: each is its stored value.
                (ColumnKind::Number, Logical::Integer { .. }) => {
                    Some((ColumnKind::Number, Logical::None))
                }
                (ColumnKind::Number, logical) => Some((ColumnKind::Number, logical)),
            }
        };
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

pub fn encode_join_program(program: &JoinProgram) -> Vec<u8> {
    let mut body = vec![JOIN_WIRE_VERSION];
    body.push(
        KINDS
            .iter()
            .position(|&kind| kind == program.kind)
            .unwrap_or(0) as u8,
    );
    push_u32(&mut body, program.build_ports);
    push_u32(&mut body, program.probe_ports);
    for side in &program.sides {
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
    let mut out = plan_header(OP_JOIN);
    out.extend_from_slice(&program.batch_rows.to_le_bytes());
    encode_catalog(&mut out, &program.catalog);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
    out
}

/// The body of a join program, after its opcode.
pub fn decode_join_program(cur: &mut PlanCursor<'_>) -> WcolResult<JoinProgram> {
    let batch_rows = cur.u32()?;
    let catalog = cur.catalog()?;
    let len = cur.u32()? as usize;
    let mut body = cur.bytes(len)?;
    if !cur.exhausted() {
        return Err(WcolError::from("trailing bytes after join program"));
    }
    let wire = |err: LogicalWireError| WcolError::from(format!("join program: {err:?}"));
    if read_u8(&mut body).map_err(wire)? != JOIN_WIRE_VERSION {
        return Err(wire(LogicalWireError::BadVersion));
    }
    let kind = KINDS.get(read_u8(&mut body).map_err(wire)? as usize);
    let kind = *kind.ok_or(wire(LogicalWireError::UnknownTag))?;
    let build_ports = read_u32(&mut body).map_err(wire)?;
    let probe_ports = read_u32(&mut body).map_err(wire)?;
    let renamed = |cur: &mut &[u8]| {
        Ok(Renamed {
            from: read_u32(cur)?,
            to: read_u32(cur)?,
        })
    };
    let build = read_list(&mut body, renamed).map_err(wire)?;
    let probe = read_list(&mut body, renamed).map_err(wire)?;
    let keys = read_list(&mut body, |cur| {
        Ok(KeyPair {
            build: read_u32(cur)?,
            probe: read_u32(cur)?,
            null_safe: read_u8(cur)? != 0,
        })
    })
    .map_err(wire)?;
    let residual = read_list(&mut body, decode_predicate).map_err(wire)?;
    let computed = read_list(&mut body, decode_computed).map_err(wire)?;
    let filter = read_list(&mut body, decode_predicate).map_err(wire)?;
    let output = decode_output(&mut body).map_err(wire)?;
    if !body.is_empty() {
        return Err(wire(LogicalWireError::TrailingBytes));
    }
    Ok(JoinProgram {
        kind,
        build_ports,
        probe_ports,
        sides: [build, probe],
        keys,
        residual,
        batch_rows,
        catalog,
        computed,
        filter,
        output,
    })
}
