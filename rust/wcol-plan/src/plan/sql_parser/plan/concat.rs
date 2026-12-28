//! Text joined with `||`.

use super::{Columns, PlanError};
use crate::plan::sql_parser::{BinOp, CastKind, Expr};
use wcol_data::catalog::ColumnKind;
use wcol_exec::program::compute::{ColumnExpr, PrintedTime, TextMap, Type, Value};
use wcol_exec::program::result_columns::Print;

/// A part of a `||`: constant text, or a column of text or integers.
enum Part {
    Text(String),
    Column(u32),
}

impl Columns<'_, '_> {
    /// The text `expr` joins with `||`, or an integer it casts to text: one text column
    /// between constants maps its values, once a dictionary entry; others join row by row.
    pub(super) fn concat(&mut self, expr: &Expr<'_>) -> Result<u32, PlanError> {
        let mut parts = Vec::new();
        self.parts(expr, &mut parts)?;
        let text = |parts: &[Part]| -> String {
            (parts.iter())
                .map(|part| match part {
                    Part::Text(text) => text.as_str(),
                    Part::Column(_) => "",
                })
                .collect()
        };
        let columns: Vec<(usize, u32)> = (parts.iter().enumerate())
            .filter_map(|(at, part)| match *part {
                Part::Column(id) => Some((at, id)),
                Part::Text(_) => None,
            })
            .collect();
        let expr = match columns[..] {
            [] => ColumnExpr::Constant(Value::Text(text(&parts))),
            [(at, column)] if self.ty(column) == Some(Type::Text) => {
                let (before, after) = (text(&parts[..at]), text(&parts[at + 1..]));
                if before.is_empty() && after.is_empty() {
                    return Ok(column);
                }
                let map = TextMap::Affix { before, after };
                ColumnExpr::MapText { text: column, map }
            }
            _ => {
                let mut ids = Vec::with_capacity(parts.len());
                for part in parts {
                    ids.push(match part {
                        Part::Column(id) => id,
                        Part::Text(text) => self.add(ColumnExpr::Constant(Value::Text(text)))?,
                    });
                }
                ColumnExpr::Concat { parts: ids }
            }
        };
        self.add(expr)
    }

    /// The parts `expr` joins onto `parts`, constants run together: each text or an integer.
    fn parts(&mut self, expr: &Expr<'_>, parts: &mut Vec<Part>) -> Result<(), PlanError> {
        match expr {
            Expr::Binary {
                op: BinOp::Concat,
                left,
                right,
            } => {
                self.parts(left, parts)?;
                self.parts(right, parts)
            }
            Expr::Cast { expr: value, to } if to.kind == CastKind::Text => match value.as_ref() {
                Expr::Str(_)
                | Expr::Binary {
                    op: BinOp::Concat, ..
                } => self.parts(value, parts),
                Expr::Cast { to, .. } if to.kind == CastKind::Text => self.parts(value, parts),
                _ => {
                    let id = self.resolve(value)?;
                    let id = self.printed_text(id)?.unwrap_or(id);
                    self.part(id, parts)
                }
            },
            Expr::Str(text) => {
                match parts.last_mut() {
                    Some(Part::Text(last)) => last.push_str(text),
                    _ if text.is_empty() => {}
                    _ => parts.push(Part::Text(text.to_string())),
                }
                Ok(())
            }
            _ => {
                let id = self.resolve_as(expr, ColumnKind::Text)?;
                self.part(id, parts)
            }
        }
    }

    /// Column `id` onto `parts`.
    fn part(&self, id: u32, parts: &mut Vec<Part>) -> Result<(), PlanError> {
        match self.ty(id) {
            Some(Type::Int | Type::Text) => {
                parts.push(Part::Column(id));
                Ok(())
            }
            _ => Err(PlanError::Unsupported("|| of a float, truth or date")),
        }
    }

    /// The text of column `id` if it is a DATE, TIMESTAMP or truth, as DuckDB casts it.
    pub(super) fn printed_text(&mut self, id: u32) -> Result<Option<u32>, PlanError> {
        let print = match self.print(id) {
            Print::Boolean => {
                let texts = ["true", "false"].map(|text| Value::Text(text.into()));
                return self.of_truth(id, texts, None).map(Some);
            }
            Print::Date => PrintedTime::Date,
            Print::Timestamp { unit, utc } => PrintedTime::Timestamp { unit, utc },
            Print::Plain | Print::Decimal { .. } | Print::Time { .. } | Print::Uuid => {
                return Ok(None)
            }
        };
        self.add(ColumnExpr::Printed { column: id, print })
            .map(Some)
    }
}
