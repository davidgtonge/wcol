//! The join task's program, `OP_JOIN`: the ports each side's rows arrive on, the key pairs
//! they join on, and what becomes of the joined rows: its filter and its output stage, a
//! scan's ([`ScanOutput`]). Columns computed over joined rows come with the planner that
//! sizes them (step 1b of `docs/hash-join-plan.md`).

use crate::program::codec::{
    decode_predicate, encode_predicate, push_u32, read_list, read_u32, read_u8, LogicalWireError,
};
use crate::program::stream_program::{encode_catalog, plan_header, PlanCursor, OP_JOIN};
use crate::tasks::scan::program::{decode_output, encode_output, ScanOutput};
use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_predicate::Predicate;

const JOIN_WIRE_VERSION: u8 = 1;

/// Which rows a join keeps: for now, each pair of a build row and a probe row whose keys are
/// equal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
}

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
    pub keys: Vec<KeyPair>,
    pub batch_rows: u32,
    pub catalog: Vec<CatalogColumn>,
    /// Predicates every joined row it keeps passes.
    pub filter: Vec<Predicate>,
    pub output: ScanOutput,
}

impl JoinProgram {
    /// The input ports it reads: the build side's, then the probe side's.
    pub fn input_ports(&self) -> u32 {
        self.build_ports.saturating_add(self.probe_ports)
    }

    /// The one key pair it joins on, checked: an integer column on each side. Composite and
    /// text keys are refused.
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
        let logical = |column: u32| self.catalog[column as usize].logical;
        if logical(pair.build) != logical(pair.probe) {
            return Err(refused("key of two types"));
        }
        Ok(*pair)
    }
}

pub fn encode_join_program(program: &JoinProgram) -> Vec<u8> {
    let mut body = vec![JOIN_WIRE_VERSION];
    body.push(match program.kind {
        JoinKind::Inner => 0,
    });
    push_u32(&mut body, program.build_ports);
    push_u32(&mut body, program.probe_ports);
    push_u32(&mut body, program.keys.len() as u32);
    for pair in &program.keys {
        push_u32(&mut body, pair.build);
        push_u32(&mut body, pair.probe);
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
    let kind = match read_u8(&mut body).map_err(wire)? {
        0 => JoinKind::Inner,
        _ => return Err(wire(LogicalWireError::UnknownTag)),
    };
    let build_ports = read_u32(&mut body).map_err(wire)?;
    let probe_ports = read_u32(&mut body).map_err(wire)?;
    let keys = read_list(&mut body, |cur| {
        Ok(KeyPair {
            build: read_u32(cur)?,
            probe: read_u32(cur)?,
        })
    })
    .map_err(wire)?;
    let filter = read_list(&mut body, decode_predicate).map_err(wire)?;
    let output = decode_output(&mut body).map_err(wire)?;
    if !body.is_empty() {
        return Err(wire(LogicalWireError::TrailingBytes));
    }
    Ok(JoinProgram {
        kind,
        build_ports,
        probe_ports,
        keys,
        batch_rows,
        catalog,
        filter,
        output,
    })
}
