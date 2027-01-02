//! The wire every task program shares: opcodes, the cursor that reads a program, the plan
//! values programs carry and their codecs, the aggregate checks, and row ids. Each task's own
//! program is beside its task. No SQL text and no planner.

pub mod aggregates;
pub mod codec;
pub mod compute;
pub mod cursor;
pub mod error;
pub mod lookup;
pub mod native;
pub mod result_columns;
pub mod row_id;
pub mod stream_program;
mod tagged;
pub mod types;

pub use cursor::Cursor;
pub(crate) use tagged::tagged;
pub use types::{ClaimUnit, NodeId};
