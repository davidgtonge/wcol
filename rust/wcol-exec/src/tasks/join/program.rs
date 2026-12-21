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
use wcol_data::catalog::{CatalogColumn, ColumnKind, Logical};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_predicate::Predicate;

const JOIN_WIRE_VERSION: u8 = 2;

/// Which rows a join keeps, of the pairs of a build row and a probe row whose keys are equal
/// and that its residual keeps: those pairs (`Inner`); those, and each probe row of none with
/// its build columns NULL (`Left`); each probe row of at least one, once (`Semi`); each probe
/// row of none (`Anti`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Semi,
    Anti,
}

const KINDS: [JoinKind; 4] = [
    JoinKind::Inner,
    JoinKind::Left,
    JoinKind::Semi,
    JoinKind::Anti,
];

/// One key the sides join on: the build side's column and the probe side's, `=`, so a NULL
/// matches nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyPair {
    pub build: u32,
    pub probe: u32,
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

    /// The one key pair it joins on, checked: an integer column on each side, of one logical
    /// type. Composite and text keys are refused.
    pub fn key(&self) -> WcolResult<KeyPair> {
        let refused = |why: &str| WcolError::new(ErrorClass::Refused, format!("a join {why}"));
        let [pair] = self.keys.as_slice() else {
            return Err(refused("on other than one key"));
        };
        let integer = |column: u32| {
            (self.catalog.get(column as usize))
                .is_some_and(|c| c.kind == ColumnKind::Number && matches!(c.physical, 1 | 2))
        };
        if !integer(pair.build) || !integer(pair.probe) {
            return Err(refused("key that is not an integer column on each side"));
        }
        // Plain integers of any width are one type: each is its stored value.
        let logical = |column: u32| match self.catalog[column as usize].logical {
            Logical::Integer { .. } => Logical::None,
            logical => logical,
        };
        if logical(pair.build) != logical(pair.probe) {
            return Err(refused("key of two types"));
        }
        Ok(*pair)
    }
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
