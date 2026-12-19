//! A Raw frame's inputs (`docs/native-frames.md`): the values a forwarding scan's rows give its
//! aggregates, sent a column at a time as the scan's columns hold them. A column that several
//! aggregates read travels once, and COUNT(*) reads none: a row is its input.
//!
//! ```text
//! slots    u8, the input columns sent
//! aggs     each aggregate's slot (u8, NONE for COUNT(*)) and the constant its values add (i8)
//! kinds    a byte a slot: its values' kind ([`Kind`]), with NULLS set when its presence is sent
//! columns  each slot in turn: a byte a row, 0 for NULL, when its presence is sent; then, unless
//!          it is a presence only, a value a row at its kind's width
//! ```
//!
//! A slot's presence is sent only when one of the batch's rows is NULL, so a column the plan
//! never sees NULL in costs its values alone. A reducer merges a Raw frame's columns where they
//! lie ([`Inputs`]), each row the states of its own values alone, with the kernels that merge a
//! States frame's rows ([`crate::columns::Partials`]): no row's states are built, and spilling
//! and the append bypass cannot tell which kind a frame was.

use crate::agg::{self, Agg, AggError, FloatEntries, FloatRows, Input, IntEntries, IntRows};
use wcol_data::holds_null;

/// The slot of an aggregate that reads no column: COUNT(*).
const NONE: u8 = u8::MAX;
/// A kind byte's flag: the slot's presence is sent.
const NULLS: u8 = 0x80;

/// What a slot's values are, at their width as the scan's columns hold them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// No values: only COUNTs read the column, and only whether each value is NULL.
    Presence,
    I64,
    I32,
    Bool,
    F64,
    F32,
}

impl Kind {
    const ALL: [Kind; 6] = [
        Kind::Presence,
        Kind::I64,
        Kind::I32,
        Kind::Bool,
        Kind::F64,
        Kind::F32,
    ];

    fn of(byte: u8) -> Option<Kind> {
        Kind::ALL.get(usize::from(byte & !NULLS)).copied()
    }

    fn width(self) -> usize {
        match self {
            Kind::Presence => 0,
            Kind::I64 | Kind::F64 => 8,
            Kind::I32 | Kind::F32 => 4,
            Kind::Bool => 1,
        }
    }

    /// Whether `agg` can read a column of this kind.
    fn feeds(self, agg: Agg) -> bool {
        match agg {
            Agg::Count => true,
            Agg::SumInt | Agg::MinInt | Agg::MaxInt => {
                matches!(self, Kind::I64 | Kind::I32 | Kind::Bool)
            }
            Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat => matches!(self, Kind::F64 | Kind::F32),
            Agg::Sketch | Agg::MinText | Agg::MaxText => false,
        }
    }

    /// The kind an aggregate reading values reads `input` as.
    fn of_input(input: Input) -> Result<Kind, AggError> {
        Ok(match input {
            Input::Int { values, .. } => match values {
                IntRows::I64(_) => Kind::I64,
                IntRows::I32(_) => Kind::I32,
                IntRows::Bools(_) => Kind::Bool,
            },
            Input::IntDict { entries, .. } => match entries {
                IntEntries::Int64(_) => Kind::I64,
                IntEntries::Int32(_) => Kind::I32,
                IntEntries::Bools(_) => Kind::Bool,
            },
            Input::Float { values, .. } => match values {
                FloatRows::F64(_) => Kind::F64,
                FloatRows::F32(_) => Kind::F32,
            },
            Input::FloatDict { entries, .. } => match entries {
                FloatEntries::Double(_) => Kind::F64,
                FloatEntries::Float(_) => Kind::F32,
            },
            Input::Rows | Input::Present(_) | Input::Text { .. } | Input::TextDict { .. } => {
                return Err(AggError::Mismatch)
            }
        })
    }
}

/// Whether a schema of `aggs` can send Raw frames: no held state (a sketch, a text MIN or MAX),
/// which stays on its scan's table, and few enough aggregates that each has a slot byte.
pub(crate) fn sends(aggs: &[Agg]) -> bool {
    aggs.iter().all(|agg| agg.held().is_none()) && aggs.len() < usize::from(NONE)
}

/// The most bytes the inputs of `rows` rows of `aggs` take: each aggregate a slot of its own,
/// with its presence and values at their widest.
pub(crate) fn max_bytes(aggs: &[Agg], rows: usize) -> usize {
    let per_row: usize = aggs
        .iter()
        .map(|&agg| 1 + if agg == Agg::Count { 0 } else { 8 })
        .sum();
    1 + 3 * aggs.len() + rows * per_row
}

/// How a frame's inputs are laid out, worked out from a batch's ([`Shape::fill`]) in buffers a
/// combiner allocates once.
pub(crate) struct Shape {
    /// Each aggregate's slot, or [`NONE`].
    slots: Box<[u8]>,
    /// Each slot's kind byte.
    kinds: Box<[u8]>,
    /// Each slot's aggregate whose input it sends: one that reads its values, if any does.
    sources: Box<[usize]>,
    /// The slots in use.
    n: usize,
}

impl Shape {
    /// A shape for up to `aggs` aggregates.
    pub(crate) fn new(aggs: usize) -> Result<Self, crate::ConfigError> {
        Ok(Self {
            slots: crate::filled(aggs, NONE)?,
            kinds: crate::filled(aggs, 0)?,
            sources: crate::filled(aggs, 0)?,
            n: 0,
        })
    }

    /// The bytes [`Shape::new`] allocates for `aggs` aggregates.
    pub(crate) fn bytes_for(aggs: usize) -> usize {
        aggs * (2 + size_of::<usize>())
    }

    /// Lay out `inputs`, a batch's, the aggregates `aggs`' in order: a slot for each column some
    /// aggregate reads, shared by the aggregates that read the same one ([`agg::same`]), and its
    /// presence sent when one of the batch's rows is NULL there. `Mismatch` when an aggregate
    /// cannot read its input, or reads a sketch.
    pub(crate) fn fill(&mut self, aggs: &[Agg], inputs: &[(Input, i8)]) -> Result<(), AggError> {
        agg::check_inputs(aggs, inputs)?;
        if !sends(aggs) || self.slots.len() < aggs.len() {
            return Err(AggError::Mismatch);
        }
        self.n = 0;
        for (a, (&agg, &(input, _))) in aggs.iter().zip(inputs).enumerate() {
            if matches!(input, Input::Rows) {
                self.slots[a] = NONE;
                continue;
            }
            let shared = (0..a).find(|&b| self.slots[b] != NONE && agg::same(inputs[b].0, input));
            let slot = match shared {
                Some(b) => usize::from(self.slots[b]),
                None => {
                    let slot = self.n;
                    self.n += 1;
                    (self.kinds[slot], self.sources[slot]) = (Kind::Presence as u8, a);
                    slot
                }
            };
            self.slots[a] = slot as u8;
            if agg != Agg::Count {
                (self.kinds[slot], self.sources[slot]) = (Kind::of_input(input)? as u8, a);
            }
        }
        for slot in 0..self.n {
            if present_of(inputs[self.sources[slot]].0).is_some_and(holds_null) {
                self.kinds[slot] |= NULLS;
            }
        }
        Ok(())
    }

    /// The bytes the inputs of `rows` rows of `aggs` aggregates take.
    pub(crate) fn bytes(&self, aggs: usize, rows: usize) -> usize {
        1 + 2 * aggs + self.n + rows * self.row_bytes()
    }

    /// The bytes a row adds: each slot's value and, when sent, its presence.
    pub(crate) fn row_bytes(&self) -> usize {
        self.kinds[..self.n]
            .iter()
            .map(|&kind| column_bytes(kind, 1))
            .sum()
    }

    /// Write `rows` of `inputs`, laid out by [`Shape::fill`] from them, at the start of `out`,
    /// which holds [`Shape::bytes`] of them. Returns the bytes written.
    pub(crate) fn write(&self, out: &mut [u8], inputs: &[(Input, i8)], rows: &[u32]) -> usize {
        let (aggs, n) = (inputs.len(), self.n);
        out[0] = n as u8;
        for (a, &(_, offset)) in inputs.iter().enumerate() {
            out[1 + 2 * a] = self.slots[a];
            out[2 + 2 * a] = offset as u8;
        }
        let mut at = 1 + 2 * aggs;
        out[at..at + n].copy_from_slice(&self.kinds[..n]);
        at += n;
        for slot in 0..n {
            let (kind, input) = (self.kinds[slot], inputs[self.sources[slot]].0);
            // Without NULLS, no row of the batch is NULL there.
            let present = present_of(input).filter(|_| kind & NULLS != 0);
            if let Some(present) = present {
                at += gather(&mut out[at..], rows, |row| [present[row]]);
            }
            if Kind::of(kind) != Some(Kind::Presence) {
                at += put_values(&mut out[at..], input, present, rows);
            }
        }
        at
    }
}

/// The bytes a slot of kind byte `kind` takes for `rows` rows.
fn column_bytes(kind: u8, rows: usize) -> usize {
    let width = Kind::of(kind).map_or(0, Kind::width);
    rows * (width + usize::from(kind & NULLS != 0))
}

fn present_of(input: Input<'_>) -> Option<&[u8]> {
    match input {
        Input::Rows => None,
        Input::Present(present)
        | Input::Int { present, .. }
        | Input::Float { present, .. }
        | Input::IntDict { present, .. }
        | Input::FloatDict { present, .. }
        | Input::Text { present, .. }
        | Input::TextDict { present, .. } => Some(present),
    }
}

/// `value(row)` for each of `rows`, `W` bytes each, at the start of `out`. Returns the bytes.
fn gather<const W: usize>(out: &mut [u8], rows: &[u32], value: impl Fn(usize) -> [u8; W]) -> usize {
    let bytes = W * rows.len();
    for (o, &row) in out[..bytes].chunks_exact_mut(W).zip(rows) {
        o.copy_from_slice(&value(row as usize));
    }
    bytes
}

/// `input`'s values of `rows` at their width, at the start of `out`, `present` saying which are
/// NULL when one of the batch's is. Returns the bytes.
fn put_values(out: &mut [u8], input: Input, present: Option<&[u8]>, rows: &[u32]) -> usize {
    match input {
        Input::Int { values, .. } => match values {
            IntRows::I64(v) => gather(out, rows, |row| v[row].to_le_bytes()),
            IntRows::I32(v) => gather(out, rows, |row| v[row].to_le_bytes()),
            IntRows::Bools(v) => gather(out, rows, |row| [v[row]]),
        },
        Input::Float { values, .. } => match values {
            FloatRows::F64(v) => gather(out, rows, |row| v[row].to_le_bytes()),
            FloatRows::F32(v) => gather(out, rows, |row| v[row].to_le_bytes()),
        },
        Input::IntDict { ids, entries, .. } => match entries {
            IntEntries::Int64(e) => gather_entries::<8>(out, rows, ids, present, e),
            IntEntries::Int32(e) => gather_entries::<4>(out, rows, ids, present, e),
            IntEntries::Bools(e) => gather_entries::<1>(out, rows, ids, present, e),
        },
        Input::FloatDict { ids, entries, .. } => match entries {
            FloatEntries::Double(e) => gather_entries::<8>(out, rows, ids, present, e),
            FloatEntries::Float(e) => gather_entries::<4>(out, rows, ids, present, e),
        },
        // No slot sends text values: an aggregate reading them holds its state in an arena,
        // and its schema never sends Raw frames ([`sends`]).
        Input::Rows | Input::Present(_) | Input::Text { .. } | Input::TextDict { .. } => 0,
    }
}

/// A dictionary's entries of `rows`, `W` bytes each as its page holds them, at the start of
/// `out`. A NULL row may hold any id, so where `present` says NULL it is written as zeros
/// rather than looked up.
fn gather_entries<const W: usize>(
    out: &mut [u8],
    rows: &[u32],
    ids: &[u32],
    present: Option<&[u8]>,
    entries: &[u8],
) -> usize {
    let (entries, _) = entries.as_chunks::<W>();
    match present {
        None => gather(out, rows, |row| entries[ids[row] as usize]),
        Some(present) => gather(out, rows, |row| match present[row] {
            0 => [0; W],
            _ => entries[ids[row] as usize],
        }),
    }
}

/// Whether `section` is the inputs of a Raw frame of `rows` rows of `aggs`: every aggregate
/// reads a slot it can (COUNT(*) none), every slot is read and of a known kind, and the columns
/// are exactly the bytes left.
pub(crate) fn check(section: &[u8], rows: usize, aggs: &[Agg]) -> bool {
    let head = 1 + 2 * aggs.len();
    let Some(&slots) = section.first() else {
        return false;
    };
    let slots = usize::from(slots);
    if !sends(aggs) || section.len() < head + slots {
        return false;
    }
    let kinds = &section[head..head + slots];
    let mut read = [false; 256];
    for (a, &agg) in aggs.iter().enumerate() {
        let slot = section[1 + 2 * a];
        if slot == NONE {
            if agg != Agg::Count {
                return false;
            }
            continue;
        }
        let Some(&kind) = kinds.get(usize::from(slot)) else {
            return false;
        };
        if !Kind::of(kind).is_some_and(|kind| kind.feeds(agg)) {
            return false;
        }
        read[usize::from(slot)] = true;
    }
    let columns = kinds.iter().try_fold(0usize, |total, &kind| {
        Kind::of(kind)?;
        total.checked_add(column_bytes(kind, rows))
    });
    read[..slots].iter().all(|&r| r) && columns == Some(section.len() - head - slots)
}

/// A Raw frame's inputs where they lie, which [`check`] accepted: what a reducer merges its
/// rows from, each row the states of its own values alone ([`crate::columns::Partials`]).
#[derive(Clone, Copy, Debug)]
pub struct Inputs<'a> {
    section: &'a [u8],
    /// The frame's rows.
    rows: usize,
    aggs: usize,
}

/// One aggregate's input in a Raw frame, from a row on: each row's presence, when its slot
/// sends it, and its value at the width the scan's column held it. A row's state is its value
/// plus `offset`, counted once, or nothing when it is NULL; COUNT(*) reads no slot, and counts
/// every row.
#[derive(Clone, Copy, Debug)]
pub struct Column<'a> {
    pub present: Option<&'a [u8]>,
    pub values: Values<'a>,
    pub offset: i8,
}

/// A slot's values, little-endian at their width: none when only COUNTs read it.
#[derive(Clone, Copy, Debug)]
pub enum Values<'a> {
    None,
    I64(&'a [u8]),
    I32(&'a [u8]),
    Bool(&'a [u8]),
    F64(&'a [u8]),
    F32(&'a [u8]),
}

impl<'a> Inputs<'a> {
    /// The inputs `section` of a Raw frame of `rows` rows of `aggs` aggregates.
    pub(crate) fn new(section: &'a [u8], rows: usize, aggs: usize) -> Self {
        Self {
            section,
            rows,
            aggs,
        }
    }

    /// Aggregate `a`'s input from row `from` on.
    pub fn column(self, a: usize, from: usize) -> Column<'a> {
        let (slot, offset) = (self.section[1 + 2 * a], self.section[2 + 2 * a] as i8);
        if slot == NONE {
            return Column {
                present: None,
                values: Values::None,
                offset,
            };
        }
        let (head, slots, n) = (1 + 2 * self.aggs, usize::from(self.section[0]), self.rows);
        let kinds = &self.section[head..head + slots];
        let slot = usize::from(slot);
        let before = kinds[..slot].iter().map(|&kind| column_bytes(kind, n));
        let start = head + slots + before.sum::<usize>();
        let (kind, rest) = (kinds[slot], &self.section[start..]);
        let (present, rest) = match kind & NULLS {
            0 => (None, rest),
            _ => (Some(&rest[from..n]), &rest[n..]),
        };
        let kind = Kind::of(kind).expect("kinds checked when opened");
        let values = &rest[kind.width() * from..kind.width() * n];
        let values = match kind {
            Kind::Presence => Values::None,
            Kind::I64 => Values::I64(values),
            Kind::I32 => Values::I32(values),
            Kind::Bool => Values::Bool(values),
            Kind::F64 => Values::F64(values),
            Kind::F32 => Values::F32(values),
        };
        Column {
            present,
            values,
            offset,
        }
    }
}

/// `$body` with `$v` bound to an iterator of a [`Values`]' integers on rows `$rows`, read at
/// their width: one match outside the loop the body runs, as [`crate::agg::by_width!`]. A value
/// of an integer aggregate's slot is an integer ([`check`]).
macro_rules! ints {
    ($values:expr, $rows:expr, |$v:ident| $body:expr) => {
        match $values {
            $crate::raw::Values::I64(v) => {
                let $v = v.as_chunks::<8>().0[$rows]
                    .iter()
                    .map(|b| i64::from_le_bytes(*b));
                $body
            }
            $crate::raw::Values::I32(v) => {
                let $v = v.as_chunks::<4>().0[$rows]
                    .iter()
                    .map(|b| i64::from(i32::from_le_bytes(*b)));
                $body
            }
            $crate::raw::Values::Bool(v) => {
                let $v = v[$rows].iter().map(|&b| i64::from(b));
                $body
            }
            _ => unreachable!("an integer aggregate's slot holds integers"),
        }
    };
}

/// As [`ints!`], a float aggregate's floats as `f64`.
macro_rules! floats {
    ($values:expr, $rows:expr, |$v:ident| $body:expr) => {
        match $values {
            $crate::raw::Values::F64(v) => {
                let $v = v.as_chunks::<8>().0[$rows]
                    .iter()
                    .map(|b| f64::from_le_bytes(*b));
                $body
            }
            $crate::raw::Values::F32(v) => {
                let $v = v.as_chunks::<4>().0[$rows]
                    .iter()
                    .map(|b| f64::from(f32::from_le_bytes(*b)));
                $body
            }
            _ => unreachable!("a float aggregate's slot holds floats"),
        }
    };
}

pub(crate) use {floats, ints};

#[cfg(test)]
mod tests;
