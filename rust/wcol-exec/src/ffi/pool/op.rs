//! What a task waits on its host for ([`HostOp`]), as the Wasm hosts are told it: a code, and the
//! op's plan in bytes, which `src/runtime/host` reads.

use crate::transport::spill::{HostOp, Run};

/// The codes, which `src/runtime/host` copies (`tests/ffi-mirrors.test.ts`).
const SPILL_OP_RUN_PUT: u8 = 5;
const SPILL_OP_RUN_COMMIT: u8 = 6;
const SPILL_OP_RUN_READ: u8 = 7;
const SPILL_OP_GROW: u8 = 8;

/// `op`'s code: 0 for none.
pub(super) fn code(op: Option<HostOp>) -> u8 {
    match op {
        None => 0,
        Some(HostOp::Put(_)) => SPILL_OP_RUN_PUT,
        Some(HostOp::Commit) => SPILL_OP_RUN_COMMIT,
        Some(HostOp::Read(_)) => SPILL_OP_RUN_READ,
        Some(HostOp::Grow(_)) => SPILL_OP_GROW,
    }
}

/// Append `op`'s plan to `out`, its run one of the task whose number is `session`: a commit's is
/// empty, as its run is the one whose last part was put.
pub(super) fn encode(op: HostOp, session: u64, out: &mut Vec<u8>) {
    match op {
        HostOp::Grow(grow) => {
            out.extend(grow.extra_bytes.to_le_bytes());
            out.extend(grow.temporary_bytes.to_le_bytes());
            out.push(u8::from(grow.or_spill_rows));
        }
        HostOp::Put(put) => {
            push_key(session, put.run, out);
            out.extend(put.part.to_le_bytes());
            out.push(u8::from(put.last));
            out.extend(put.byte_length.to_le_bytes());
        }
        HostOp::Commit => {}
        HostOp::Read(read) => {
            push_key(session, read.run, out);
            out.extend(read.until.to_le_bytes());
            out.extend(read.offset.to_le_bytes());
            out.extend(read.length.to_le_bytes());
        }
    }
}

/// The key of `run`'s object and its length before it. It is under `wcol-spill/`, which the host
/// sweeps when the task ends.
fn push_key(session: u64, Run(run): Run, out: &mut Vec<u8>) {
    let key = format!("wcol-spill/{session:016x}/run-{run:06}.bin");
    out.extend((key.len() as u32).to_le_bytes());
    out.extend(key.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::spill::{GrowPlan, RunPut, RunRead};

    /// The code and bytes of each op: `src/runtime/host` reads them.
    #[test]
    fn an_op_s_bytes_are_these() {
        let told = |op, session| {
            let mut plan = Vec::new();
            encode(op, session, &mut plan);
            (code(Some(op)), plan)
        };
        let put = HostOp::Put(RunPut {
            run: Run(1_234_567),
            part: 3,
            last: true,
            byte_length: 1 << 40,
        });
        let mut wire = b"\x2b\0\0\0wcol-spill/000000000000001a/run-1234567.bin".to_vec();
        wire.extend(b"\x03\0\0\0\x01\0\0\0\0\0\x01\0\0");
        assert_eq!(told(put, 26), (5, wire));
        assert_eq!(told(HostOp::Commit, 26), (6, Vec::new()));
        let read = HostOp::Read(RunRead {
            run: Run(7),
            until: 1 << 33,
            offset: 4096,
            length: 1000,
        });
        let mut wire = b"\x2a\0\0\0wcol-spill/0000000000000000/run-000007.bin".to_vec();
        wire.extend(b"\0\0\0\0\x02\0\0\0\0\x10\0\0\0\0\0\0\xe8\x03\0\0");
        assert_eq!(told(read, 0), (7, wire));
        let grow = HostOp::Grow(GrowPlan {
            extra_bytes: 1 << 16,
            temporary_bytes: 4096,
            or_spill_rows: true,
        });
        let wire = b"\0\0\x01\0\0\0\0\0\0\x10\0\0\0\0\0\0\x01".to_vec();
        assert_eq!(told(grow, 0), (8, wire));
        assert_eq!(code(None), 0);
    }
}
