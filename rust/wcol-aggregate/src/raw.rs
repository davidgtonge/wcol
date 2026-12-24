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
//! never sees NULL in costs its values alone. A reducer reads each row as the states of a group
//! of that row alone ([`decode`]), so merging, spilling and the append bypass work as they do
//! for a States frame, and cannot tell which kind a frame was.

use core::ops::Range;

use crate::agg::{
    self, Agg, AggError, FloatEntries, FloatRows, Input, IntEntries, IntRows, Moments, Reads,
};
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
        match agg.reads() {
            Reads::Presence => true,
            Reads::Ints => matches!(self, Kind::I64 | Kind::I32 | Kind::Bool),
            Reads::Floats => matches!(self, Kind::F64 | Kind::F32),
            // Held states stay on their scan's table ([`sends`]).
            Reads::Numbers | Reads::Text => false,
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
            let (input, _) = inputs[self.sources[slot]];
            if input.present().is_some_and(holds_null) {
                self.kinds[slot] |= NULLS;
            }
        }
        Ok(())
    }

    /// The bytes a row adds: each slot's value and, when sent, its presence.
    pub(crate) fn row_bytes(&self) -> usize {
        self.kinds[..self.n]
            .iter()
            .map(|&kind| column_bytes(kind, 1))
            .sum()
    }

    /// The bytes of the inputs' header, for `aggs` aggregates: the slots, each aggregate's slot
    /// and constant, and each slot's kind.
    pub(crate) fn head_bytes(&self, aggs: usize) -> usize {
        1 + 2 * aggs + self.n
    }

    /// Write the header of `inputs`, laid out by [`Shape::fill`] from them, at the start of
    /// `out`. Returns its bytes.
    pub(crate) fn put_head(&self, out: &mut [u8], inputs: &[(Input, i8)]) -> usize {
        let (aggs, n) = (inputs.len(), self.n);
        out[0] = n as u8;
        for (a, &(_, offset)) in inputs.iter().enumerate() {
            out[1 + 2 * a] = self.slots[a];
            out[2 + 2 * a] = offset as u8;
        }
        out[1 + 2 * aggs..][..n].copy_from_slice(&self.kinds[..n]);
        self.head_bytes(aggs)
    }

    /// Whether rows of `inputs`, laid out by [`Shape::fill`] from them, can join the inputs
    /// whose header is at the start of `head` ([`Shape::put_head`]): its slots and kinds, but
    /// with a slot's presence sent there wherever one of these rows is NULL.
    pub(crate) fn joins(&self, head: &[u8], inputs: &[(Input, i8)]) -> bool {
        let (aggs, n) = (inputs.len(), self.n);
        if head.len() < self.head_bytes(aggs) || usize::from(head[0]) != n {
            return false;
        }
        let same_slots = inputs.iter().enumerate().all(|(a, &(_, offset))| {
            head[1 + 2 * a] == self.slots[a] && head[2 + 2 * a] == offset as u8
        });
        let kinds = &head[1 + 2 * aggs..][..n];
        same_slots
            && kinds.iter().zip(&self.kinds[..n]).all(|(&sent, &kind)| {
                sent & !NULLS == kind & !NULLS && (kind & NULLS == 0 || sent & NULLS != 0)
            })
    }

    /// Write `rows` of `inputs`, which [`Shape::joins`] the inputs `section` starts with, as
    /// its rows `at..`: each column has room for `cap` rows, and is laid out as the header says.
    pub(crate) fn put_rows(
        &self,
        section: &mut [u8],
        cap: usize,
        at: usize,
        inputs: &[(Input, i8)],
        rows: &[u32],
    ) {
        let kinds = 1 + 2 * inputs.len();
        let mut column = self.head_bytes(inputs.len());
        for slot in 0..self.n {
            let (kind, input) = (section[kinds + slot], inputs[self.sources[slot]].0);
            // Without NULLS, no row of the frame is NULL there.
            let present = input.present().filter(|_| kind & NULLS != 0);
            let mut part = column;
            if let Some(present) = present {
                gather(&mut section[part + at..], rows, |row| [present[row]]);
                part += cap;
            }
            if let Some(kind) = Kind::of(kind).filter(|&kind| kind != Kind::Presence) {
                put_values(
                    &mut section[part + at * kind.width()..],
                    input,
                    present,
                    rows,
                );
            }
            column += column_bytes(section[kinds + slot], cap);
        }
    }
}

/// Move the columns of the inputs `section` of `aggs` aggregates, each with room for `cap`
/// rows ([`Shape::put_rows`]), to where inputs of `rows` rows have them. Returns the bytes
/// those inputs take.
pub(crate) fn compact(section: &mut [u8], aggs: usize, cap: usize, rows: usize) -> usize {
    let head = 1 + 2 * aggs + usize::from(section[0]);
    let kinds = 1 + 2 * aggs..head;
    let (mut from, mut to) = (head, head);
    for slot in kinds {
        let kind = section[slot];
        let width = Kind::of(kind).map_or(0, Kind::width);
        let parts = [(kind & NULLS != 0, 1), (width > 0, width)];
        for (_, width) in parts.into_iter().filter(|&(sent, _)| sent) {
            // Each part moves down, or stays when the frame is full.
            if from != to {
                section.copy_within(from..from + rows * width, to);
            }
            (from, to) = (from + cap * width, to + rows * width);
        }
    }
    to
}

/// The bytes a slot of kind byte `kind` takes for `rows` rows.
fn column_bytes(kind: u8, rows: usize) -> usize {
    let width = Kind::of(kind).map_or(0, Kind::width);
    rows * (width + usize::from(kind & NULLS != 0))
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

/// Rows `rows` of the inputs `section` of a Raw frame of `n` rows of `aggs`, which [`check`]
/// accepted, as the states of groups of a row each: `aggs`' row words a row, filling `out`. A
/// row's COUNT is 1 when its value is present (COUNT(*): always), and its other states hold its
/// value plus their constant, or nothing when it is NULL.
pub(crate) fn decode(section: &[u8], n: usize, aggs: &[Agg], rows: Range<usize>, out: &mut [u64]) {
    let rw = agg::row_words(aggs);
    let head = 1 + 2 * aggs.len();
    let slots = usize::from(section[0]);
    let kinds = &section[head..head + slots];
    out[..rows.len() * rw].fill(0);
    for (a, (agg, span)) in agg::spans(aggs).enumerate() {
        let (slot, offset) = (section[1 + 2 * a], section[2 + 2 * a] as i8);
        let state = States {
            out: &mut out[..rows.len() * rw],
            rw,
            at: span.start,
            rows: rows.clone(),
        };
        if slot == NONE {
            state.counts(None);
            continue;
        }
        let slot = usize::from(slot);
        let start = head + slots + (0..slot).map(|s| column_bytes(kinds[s], n)).sum::<usize>();
        let kind = kinds[slot];
        let (present, values) = match kind & NULLS {
            0 => (None, &section[start..]),
            _ => (Some(&section[start..start + n]), &section[start + n..]),
        };
        match (agg, Kind::of(kind).expect("kinds checked when opened")) {
            (Agg::Count, _) => state.counts(present),
            (_, Kind::I64) => {
                let (values, _) = values.as_chunks::<8>();
                state.ints(agg, offset, present, |r| i64::from_le_bytes(values[r]))
            }
            (_, Kind::I32) => {
                let (values, _) = values.as_chunks::<4>();
                state.ints(agg, offset, present, |r| {
                    i64::from(i32::from_le_bytes(values[r]))
                })
            }
            (_, Kind::Bool) => state.ints(agg, offset, present, |r| i64::from(values[r])),
            (_, Kind::F64) => {
                let (values, _) = values.as_chunks::<8>();
                state.floats(agg, offset, present, |r| f64::from_le_bytes(values[r]))
            }
            (_, Kind::F32) => {
                let (values, _) = values.as_chunks::<4>();
                state.floats(agg, offset, present, |r| {
                    f64::from(f32::from_le_bytes(values[r]))
                })
            }
            // [`check`] refuses a value read from a presence.
            (_, Kind::Presence) => {}
        }
    }
}

/// One aggregate's states of decoded rows: its words in each row of `out`, from `at`.
struct States<'a> {
    out: &'a mut [u64],
    rw: usize,
    at: usize,
    rows: Range<usize>,
}

impl States<'_> {
    /// Each row's state: `w` its words, `r` its row in the frame.
    fn each(self, present: Option<&[u8]>, mut put: impl FnMut(&mut [u64], usize)) {
        let rows = self.out.chunks_exact_mut(self.rw).zip(self.rows);
        for (row, r) in rows {
            if present.is_none_or(|p| p[r] != 0) {
                put(&mut row[self.at..], r);
            }
        }
    }

    fn counts(self, present: Option<&[u8]>) {
        self.each(present, |w, _| w[0] = 1);
    }

    fn ints(self, agg: Agg, offset: i8, present: Option<&[u8]>, value: impl Fn(usize) -> i64) {
        debug_assert_eq!(agg.reads(), Reads::Ints);
        self.each(present, |w, r| {
            w[0] = 1;
            agg::set_int(w, i128::from(value(r)) + i128::from(offset));
        });
    }

    fn floats(self, agg: Agg, offset: i8, present: Option<&[u8]>, value: impl Fn(usize) -> f64) {
        if agg == Agg::Moments {
            return self.each(present, |w, r| {
                let mean = value(r) + f64::from(offset);
                let one = Moments {
                    count: 1,
                    mean,
                    squares: 0.0,
                };
                one.write(w);
            });
        }
        let bits = match agg {
            Agg::SumFloat => f64::to_bits,
            Agg::MinFloat | Agg::MaxFloat => agg::float_key,
            Agg::Count
            | Agg::SumInt
            | Agg::MinInt
            | Agg::MaxInt
            | Agg::Moments
            | Agg::Sketch
            | Agg::MinText
            | Agg::MaxText => unreachable!("a checked frame feeds {agg:?} no floats"),
        };
        self.each(present, |w, r| {
            w[0] = 1;
            w[1] = bits(value(r) + f64::from(offset));
        });
    }
}

#[cfg(test)]
mod tests;
