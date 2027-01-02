//! What every partial a job sends carries: its key parts, their types and its aggregates
//! ([`Schema`]), and where each key part lies in a row's canonical key ([`crate::key`]).
//! [`put_key`] writes a key from one value per part.

use core::ops::Range;
use core::slice;

use crate::agg::{self, Agg};
use crate::arena::{self, Kind};
use crate::columns;
use crate::frame;
use crate::key::{self, Layout};
use crate::pack::{Fixed, Packing, Segment};
use crate::run;
use crate::sketch;
use crate::stream::{HEADER_BYTES, MAX_PAYLOAD};
use crate::table;
use crate::text::MAX_TEXT;
use crate::{ConfigError, Invalid};

/// What an aggregate computes. Its number is part of [`Schema::fingerprint`], which every task of
/// a job compares, and is written nowhere else: no kind is ever read back from a number.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggKind {
    /// `COUNT(*)`, apart from a column's COUNT.
    CountStar = 0,
    Count = 1,
    Sum = 2,
    Avg = 3,
    Min = 4,
    Max = 5,
    /// `approx_count_distinct(col)`: a count of the non-NULL rows and a sketch.
    ApproxDistinct = 6,
    /// `COUNT(DISTINCT col)`: in a partial, the state of each (group, value) pair, the value being
    /// the last key part. It is a count nothing reads: a pair counts once when its value is
    /// present, so a combiner whose every aggregate is one leaves it 0 (`fold.rs`).
    CountDistinct = 7,
    /// A [`Agg::Codeviation`] over its count: a population's variance or covariance.
    VarPop = 8,
    /// A [`Agg::Codeviation`] over one less than its count: a sample's.
    VarSamp = 9,
}

impl AggKind {
    /// Whether an aggregate of this kind may keep its state as `agg`.
    fn keeps(self, agg: Agg) -> bool {
        use Agg::*;
        match self {
            Self::CountStar | Self::Count | Self::CountDistinct => agg == Count,
            Self::Sum | Self::Avg => matches!(agg, SumInt | SumFloat),
            Self::Min => matches!(agg, MinInt | MinFloat | MinText),
            Self::Max => matches!(agg, MaxInt | MaxFloat | MaxText),
            Self::ApproxDistinct => agg == Sketch,
            Self::VarPop | Self::VarSamp => agg == Codeviation,
        }
    }

    /// Whether an aggregate of this kind may be proven to count its rows
    /// ([`Proofs::counts_rows`]).
    fn may_count_rows(self) -> bool {
        match self {
            Self::Count | Self::CountDistinct => false,
            Self::CountStar
            | Self::Sum
            | Self::Avg
            | Self::Min
            | Self::Max
            | Self::ApproxDistinct
            | Self::VarPop
            | Self::VarSamp => true,
        }
    }
}

/// What a key part's values are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyKind {
    Int,
    Float,
    String,
}

/// What every partial frame of a job carries, fixed by the plan.
#[derive(Clone, Debug, PartialEq)]
pub struct Schema {
    key_parts: usize,
    /// The bits of the parts of [`KeyKind::Float`], and of [`KeyKind::String`]: no part is in
    /// both.
    float_keys: u32,
    string_keys: u32,
    specs: Vec<AggSpec>,
    aggs: Vec<Agg>,
    keys: Keys,
    proofs: Proofs,
    packing: Packing,
    /// The columns a table holds its states in, which [`Proofs::counts_rows`] shapes.
    columns: columns::Layout,
    /// [`Schema::max_text`].
    max_text: usize,
    /// [`Schema::max_sketch_bytes`], which a spilled partition's rebuild reads for every key.
    max_sketch_bytes: usize,
}

/// What the plan proves of a job's values, which lets a reducer's table hold its groups in
/// fewer bytes. Nothing proven, a numeric key part takes 8 bytes, any key part may be NULL, and
/// only COUNT(*) counts every row ([`Proofs::none`]).
///
/// A wrong proof is caught, not trusted: a key part past its width, a NULL key part, or an
/// aggregate whose count differs from its rows' fails the job rather than merging wrongly.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Proofs {
    /// Bytes each key part's values fit as a signed integer: 1, 2, 4 or 8, one a key part. A
    /// float part's is 8, and a string part's is not read.
    pub key_widths: Vec<u8>,
    /// Bit `p` set when key part `p` may be NULL.
    pub nullable_keys: u32,
    /// Whether each aggregate counts exactly its rows: COUNT(*), or a SUM, MIN, MAX or sketch
    /// of a column that is never NULL, so it counts the same rows as COUNT(*). A table keeps
    /// one count for every aggregate that does. Never a COUNT of a column: a COUNT(DISTINCT)
    /// counts values, and folded, it is a COUNT of its column.
    pub counts_rows: Vec<bool>,
}

impl Proofs {
    /// Nothing proven but what the aggregates' kinds say: COUNT(*) counts every row.
    pub fn none(key_parts: usize, specs: &[AggSpec]) -> Self {
        Self {
            key_widths: vec![8; key_parts],
            nullable_keys: parts_mask(key_parts),
            counts_rows: specs.iter().map(|s| s.kind == AggKind::CountStar).collect(),
        }
    }
}

/// What a row's key is.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Keys {
    /// A group's canonical key, of every key part.
    Groups(Layout),
    /// A COUNT(DISTINCT)'s (group, value) pair: the group's canonical key, then the counted
    /// value's, a key of the last part alone. The pairs fold into groups of `output`.
    Pairs { value: Layout, output: Box<Schema> },
}

/// One aggregate: its kind, its wire column id, and the state the reducer keeps for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AggSpec {
    pub kind: AggKind,
    pub column: u32,
    pub agg: Agg,
}

impl Schema {
    /// A schema of a key part of each of `key_kinds`, 32 at most. With an
    /// [`AggKind::CountDistinct`] aggregate, rows are (group, value) pairs whose value is the last
    /// key part, and every such aggregate must count it (the same wire column).
    pub fn new(key_kinds: &[KeyKind], specs: Vec<AggSpec>) -> Result<Self, ConfigError> {
        let key_parts = key_kinds.len();
        if key_parts > 32 {
            return Err(ConfigError::Invalid(Invalid::KeyParts));
        }
        if key_parts == 0 && specs.is_empty() {
            return Err(ConfigError::Invalid(Invalid::Empty));
        }
        if !specs.iter().all(|s| s.kind.keeps(s.agg)) {
            return Err(ConfigError::Invalid(Invalid::AggregateState));
        }
        let keys = keys(key_kinds, &specs)?;
        let aggs: Vec<Agg> = specs.iter().map(|s| s.agg).collect();
        let proofs = Proofs::none(key_parts, &specs);
        let columns = columns::Layout::new(&aggs, &proofs.counts_rows);
        let mut schema = Self {
            key_parts,
            float_keys: parts_of(KeyKind::Float, key_kinds),
            string_keys: parts_of(KeyKind::String, key_kinds),
            specs,
            aggs,
            keys,
            proofs,
            packing: Packing::Canonical,
            columns,
            max_text: 0,
            max_sketch_bytes: 0,
        };
        schema.max_sketch_bytes = schema.held_bytes();
        schema.packing = schema.packing_of();
        schema.max_text = schema
            .text_room()
            .ok_or(ConfigError::Invalid(Invalid::RowTooLarge))?;
        schema.max_sketch_bytes = schema.held_bytes();
        Ok(schema)
    }

    /// This schema with what the plan proves of its values. `Proofs` unless there is a width
    /// of 1, 2, 4 or 8 for each key part, 8 for a float, and a count proof for each aggregate,
    /// none for a COUNT(DISTINCT).
    ///
    /// A schema of pairs passes the proofs of its group parts and other aggregates on to the
    /// schema of its output.
    pub fn with_proofs(mut self, mut proofs: Proofs) -> Result<Self, ConfigError> {
        let widths =
            proofs.key_widths.len() == self.key_parts
                && proofs.key_widths.iter().enumerate().all(|(part, &w)| {
                    matches!(w, 1 | 2 | 4 | 8) && (w == 8 || !self.is_float(part))
                });
        let nullable = proofs.nullable_keys & !parts_mask(self.key_parts) == 0;
        let counts = proofs.counts_rows.len() == self.specs.len()
            && self
                .specs
                .iter()
                .zip(&proofs.counts_rows)
                .all(|(s, &rows)| !rows || s.kind.may_count_rows());
        if !(widths && nullable && counts) {
            return Err(ConfigError::Invalid(Invalid::Proofs));
        }
        if let Keys::Pairs { output, .. } = &mut self.keys {
            let groups = output.key_parts;
            let folded = Proofs {
                key_widths: proofs.key_widths[..groups].to_vec(),
                nullable_keys: proofs.nullable_keys & parts_mask(groups),
                counts_rows: proofs.counts_rows.clone(),
            };
            **output = output.as_ref().clone().with_proofs(folded)?;
        }
        // An ungrouped pair's value may be NULL whatever the plan proves of its column: a
        // reducer over no rows holds its one group as the NULL value's pair (`null_key`).
        if self.pairs() && !self.grouped() {
            proofs.nullable_keys |= 1 << (self.key_parts - 1);
        }
        self.columns = columns::Layout::new(&self.aggs, &proofs.counts_rows);
        self.proofs = proofs;
        self.packing = self.packing_of();
        Ok(self)
    }

    pub fn proofs(&self) -> &Proofs {
        &self.proofs
    }

    /// Bytes a group's aggregate states take in a table, every column at `widths`: a reducer's
    /// opens at the narrowest, and holds the most groups while they stay so.
    pub fn state_bytes(&self, widths: columns::Widths) -> usize {
        self.columns.group_bytes(widths)
    }

    /// The most groups a table of this schema holds: a table of pairs half as many, as folding
    /// them takes a bit of each one's group's number (`table::group_pairs`).
    pub fn most_groups(&self) -> usize {
        match self.pairs() {
            true => table::MOST_PAIRS,
            false => table::MOST_GROUPS,
        }
    }

    /// The columns a table of this schema holds its states in ([`crate::columns`]).
    pub(crate) fn columns(&self) -> &columns::Layout {
        &self.columns
    }

    /// How a spill block frames this schema's stored keys: without string parts, every key is
    /// one length and goes without it.
    pub(crate) fn run_key(&self) -> run::Key {
        let max = self.max_stored_key_bytes();
        match self.string_parts() {
            0 => run::Key::Fixed(max),
            _ => run::Key::Varies { max },
        }
    }

    /// What a spill block holds, its states at `widths` ([`columns::Columns::gather`]).
    pub(crate) fn run_shape(&self, widths: &[u8]) -> run::Shape {
        run::Shape {
            key: self.run_key(),
            state: columns::Layout::state_len(widths),
            sketches: self.sketches(),
            texts: self.texts(),
        }
    }

    /// How a table of this schema stores its keys ([`crate::pack`]).
    pub fn packing(&self) -> &Packing {
        &self.packing
    }

    /// Canonical keys when some part is a string; otherwise each segment's mask and numeric
    /// parts at the widths [`Schema::proofs`] gives.
    fn packing_of(&self) -> Packing {
        if self.string_keys != 0 {
            return Packing::Canonical;
        }
        let (widths, nullable) = (&self.proofs.key_widths, self.proofs.nullable_keys);
        let segments = self.segments().map(|(_, parts)| Segment {
            nullable: nullable & parts_mask(parts.end) & !parts_mask(parts.start) != 0,
            widths: &widths[parts],
        });
        Packing::Fixed(Fixed::new(&segments))
    }

    pub fn aggs(&self) -> &[Agg] {
        &self.aggs
    }

    pub fn key_parts(&self) -> usize {
        self.key_parts
    }

    /// What key part `part`'s values are.
    pub fn key_kind(&self, part: usize) -> KeyKind {
        match (self.is_string(part), self.is_float(part)) {
            (true, _) => KeyKind::String,
            (false, true) => KeyKind::Float,
            (false, false) => KeyKind::Int,
        }
    }

    /// Bit `p` set when key part `p` is a float.
    pub fn float_keys(&self) -> u32 {
        self.float_keys
    }

    /// Bit `p` set when key part `p` is a string.
    pub fn string_keys(&self) -> u32 {
        self.string_keys
    }

    pub fn specs(&self) -> &[AggSpec] {
        &self.specs
    }

    /// Whether the query has a GROUP BY: a pair's value is not a group part.
    pub fn grouped(&self) -> bool {
        match &self.keys {
            Keys::Groups(_) => self.key_parts > 0,
            Keys::Pairs { output, .. } => output.grouped(),
        }
    }

    /// The schema of the reducer's output: this one, or for pairs, that of the groups they
    /// fold into, whose COUNT(DISTINCT)s are COUNTs.
    pub fn output(&self) -> &Schema {
        match &self.keys {
            Keys::Groups(_) => self,
            Keys::Pairs { output, .. } => output,
        }
    }

    /// Where the group parts lie in the key's first canonical key: the whole key for groups.
    pub(crate) fn group_layout(&self) -> Layout {
        match &self.keys {
            Keys::Groups(layout) => *layout,
            Keys::Pairs { output, .. } => output.group_layout(),
        }
    }

    /// Whether rows are (group, value) pairs, which the reducer folds into groups to output.
    pub fn pairs(&self) -> bool {
        matches!(self.keys, Keys::Pairs { .. })
    }

    /// Whether rows are pairs whose every aggregate is a COUNT(DISTINCT): a pair's key is all
    /// it counts, so its rows update no state, and a group's row is its pairs whose value is
    /// present, counted in each word ([`crate::fold`]).
    pub(crate) fn counts_only(&self) -> bool {
        self.pairs()
            && self
                .specs
                .iter()
                .all(|spec| spec.kind == AggKind::CountDistinct)
    }

    pub(crate) fn keys(&self) -> &Keys {
        &self.keys
    }

    /// For pairs, where the value's key starts: the length of its group's key.
    pub fn pair_value_at(&self, key: &[u8]) -> Option<usize> {
        match &self.keys {
            Keys::Groups(_) => None,
            Keys::Pairs { output, .. } => Some(output.group_layout().len_of(key)),
        }
    }

    /// For pairs, of a pair's key as the tables store it: the length of its group part, which
    /// is its group's key, packed as [`Schema::output`] packs it when the pair is packed, and
    /// canonical when it is not; and whether its value is present (not NULL). Read where they
    /// lie: a packed pair is not unpacked.
    pub(crate) fn pair_group(&self, stored: &[u8]) -> Option<(usize, bool)> {
        let Keys::Pairs { output, .. } = &self.keys else {
            return None;
        };
        Some(match &self.packing {
            Packing::Fixed(fixed) => {
                let value = fixed.mask_field(1);
                (fixed.start(value), fixed.field(stored, value) == 0)
            }
            Packing::Canonical => {
                let at = output.group_layout().len_of(stored);
                (at, key::mask(&stored[at..]) == 0)
            }
        })
    }

    /// The canonical keys a row's key is made of, one after the other, each with the key parts
    /// it holds: the group's, then a pair's value's. A group's second holds none, and has no
    /// bytes.
    pub fn segments(&self) -> [(Layout, Range<usize>); 2] {
        let k = self.key_parts;
        match &self.keys {
            Keys::Groups(layout) => [(*layout, 0..k), (Layout::new(0, 0), k..k)],
            Keys::Pairs { value, output } => {
                [(output.group_layout(), 0..k - 1), (*value, k - 1..k)]
            }
        }
    }

    /// Bytes of every key but its string values.
    pub fn key_fixed(&self) -> usize {
        self.segments()
            .iter()
            .map(|(layout, _)| layout.fixed())
            .sum()
    }

    /// The longest key: one whose row alone fills a frame in the worst case.
    pub fn max_key_bytes(&self) -> usize {
        self.max_key_bytes_in(MAX_PAYLOAD)
    }

    /// The shortest key as a table, its spill runs and frames store it ([`Schema::packing`]):
    /// every packed key's length, or a canonical key's fixed part, its strings empty.
    pub fn min_stored_key_bytes(&self) -> usize {
        match &self.packing {
            Packing::Fixed(fixed) => fixed.key_len(),
            Packing::Canonical => self.key_fixed(),
        }
    }

    /// The longest key as a table, and its spill runs, store it ([`Schema::packing`]): every
    /// packed key's length, or the longest canonical key.
    pub fn max_stored_key_bytes(&self) -> usize {
        match &self.packing {
            Packing::Fixed(fixed) => fixed.key_len(),
            Packing::Canonical => self.max_key_bytes(),
        }
    }

    /// The longest key a frame of `payload` bytes holds, its row's sketches or inputs at their
    /// largest ([`frame::one_row_bytes`]).
    /// Without string parts every key is [`Schema::key_fixed`] long, whatever the payload.
    pub fn max_key_bytes_in(&self, payload: usize) -> usize {
        match self.string_keys {
            0 => self.key_fixed(),
            _ => payload.saturating_sub(frame::one_row_bytes(self, 0)),
        }
    }

    /// The bytes a row's held states encode in at most: every sketch a longest sparse one,
    /// and every text value [`Schema::max_text`] long.
    pub fn max_sketch_bytes(&self) -> usize {
        self.max_sketch_bytes
    }

    fn held_bytes(&self) -> usize {
        let held = self.aggs.iter().filter_map(|agg| agg.held());
        held.map(|kind| self.max_state(kind)).sum()
    }

    /// The longest state of a held aggregate of `kind`.
    fn max_state(&self, kind: Kind) -> usize {
        match kind {
            Kind::Sketch => sketch::MAX_SKETCH,
            Kind::Text => arena::HEAD + self.max_text,
        }
    }

    /// The longest value a text MIN or MAX holds: [`MAX_TEXT`], or, of so many that a row of
    /// values that long would not fit a frame, an equal share of what the row has left. With
    /// string keys they take a share too.
    pub fn max_text(&self) -> usize {
        self.max_text
    }

    /// [`Schema::max_text`], while it is still 0: `None` when a row of empty values does not
    /// fit a frame, or holds more states than [`run::Shape::texts`] has bits.
    ///
    /// Texts share a frame of [`MAX_PAYLOAD`] bytes with its header: the size of a native
    /// edge's buffers, which a frame of a header more does not fit.
    fn text_room(&self) -> Option<usize> {
        if self.sketches() > u32::BITS as usize {
            return None;
        }
        let left = MAX_PAYLOAD.checked_sub(frame::one_row_bytes(self, self.key_fixed()))?;
        let left = left.saturating_sub(HEADER_BYTES);
        let texts = self.aggs.iter().filter(|a| a.held() == Some(Kind::Text));
        let texts = texts.count();
        Some(match texts * MAX_TEXT <= left {
            true => MAX_TEXT,
            false => left / (texts + usize::from(self.string_keys != 0)),
        })
    }

    pub fn string_parts(&self) -> usize {
        self.string_keys.count_ones() as usize
    }

    /// Aggregates with a held state (a sketch, a text MIN or MAX): each has a trailer entry.
    pub fn sketches(&self) -> usize {
        self.aggs.iter().filter(|agg| agg.held().is_some()).count()
    }

    /// Which held states are text ([`run::Shape::texts`]): bit `j` for the `j`th.
    pub(crate) fn texts(&self) -> u32 {
        let held = self.aggs.iter().filter_map(|agg| agg.held()).enumerate();
        held.filter(|&(_, kind)| kind == Kind::Text)
            .fold(0, |mask, (j, _)| mask | 1 << j)
    }

    pub fn row_words(&self) -> usize {
        agg::row_words(&self.aggs)
    }

    /// A hash of everything a row's bytes depend on: its key parts' types and its aggregates.
    /// Every frame carries it, so a frame of another schema is rejected rather than misread.
    pub fn fingerprint(&self) -> u64 {
        let head = [self.key_parts as u8].into_iter();
        let head = head
            .chain(self.float_keys.to_le_bytes())
            .chain(self.string_keys.to_le_bytes());
        let specs = self.specs.iter().flat_map(|s| {
            let [c0, c1, c2, c3] = s.column.to_le_bytes();
            [s.kind as u8, c0, c1, c2, c3, s.agg as u8]
        });
        head.chain(specs).fold(0xcbf2_9ce4_8422_2325, fnv)
    }

    pub(crate) fn is_string(&self, part: usize) -> bool {
        (self.string_keys >> part) & 1 == 1
    }

    pub(crate) fn is_float(&self, part: usize) -> bool {
        (self.float_keys >> part) & 1 == 1
    }
}

/// One byte of FNV-1a: stable across builds and hosts, which every task's copy of a
/// fingerprint must be.
pub(crate) fn fnv(hash: u64, byte: u8) -> u64 {
    (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
}

/// Bits `0..parts` set.
fn parts_mask(parts: usize) -> u32 {
    match parts {
        32.. => u32::MAX,
        _ => (1 << parts) - 1,
    }
}

/// The bits of the parts of `kind`, of 32 parts at most.
fn parts_of(kind: KeyKind, kinds: &[KeyKind]) -> u32 {
    let parts = kinds.iter().enumerate().filter(|&(_, &k)| k == kind);
    parts.fold(0, |mask, (part, _)| mask | 1 << part)
}

/// What a schema's rows are keyed by: groups, or with an [`AggKind::CountDistinct`], (group, value)
/// pairs, which fold into groups of the same parts but the last, counted by COUNTs.
fn keys(kinds: &[KeyKind], specs: &[AggSpec]) -> Result<Keys, ConfigError> {
    let layout = |kinds: &[KeyKind]| {
        let strings = kinds.iter().filter(|&&k| k == KeyKind::String).count();
        Layout::new(kinds.len() - strings, strings)
    };
    let mut distinct = specs.iter().filter(|s| s.kind == AggKind::CountDistinct);
    let Some(first) = distinct.next() else {
        return Ok(Keys::Groups(layout(kinds)));
    };
    let Some((value, group)) = kinds.split_last() else {
        return Err(ConfigError::Invalid(Invalid::DistinctWithoutValue));
    };
    if distinct.any(|s| s.column != first.column) {
        return Err(ConfigError::Invalid(Invalid::DistinctColumns));
    }
    let counts = specs.iter().map(|&s| match s.kind {
        AggKind::CountDistinct => AggSpec {
            kind: AggKind::Count,
            ..s
        },
        _ => s,
    });
    let output = Schema::new(group, counts.collect())?;
    Ok(Keys::Pairs {
        value: layout(slice::from_ref(value)),
        output: Box::new(output),
    })
}

mod row_key;

#[cfg(feature = "test-support")]
pub use row_key::canonical_key_hash;
pub(crate) use row_key::{group_hash, is_canonical_key, packed_key_check};
pub use row_key::{key_hash, key_len, null_key, put_key, read_key, KeyError, Part};

#[cfg(test)]
mod tests;
