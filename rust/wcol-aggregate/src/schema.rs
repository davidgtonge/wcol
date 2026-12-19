//! What every partial a job sends carries: its key parts, their types and its aggregates
//! ([`Schema`]), and where each key part lies in a row's canonical key ([`crate::key`]).
//! [`put_key`] writes a key from one value per part.

use core::ops::Range;

use crate::agg::{self, Agg};
use crate::arena::Kind;
use crate::columns;
use crate::frame;
use crate::key::{self, Layout};
use crate::pack::{Fixed, Packing, Segment, CANONICAL};
use crate::run;
use crate::stream::MAX_PAYLOAD;
use crate::{ConfigError, Invalid};

/// The wire kind of `COUNT(DISTINCT col)`: in a partial, the state of each (group, value) pair,
/// the value being the last key part. It is a count nothing reads: a pair counts once when its
/// value is present, so a combiner whose every aggregate is one leaves it 0 ([`crate::fold`]).
pub const COUNT_DISTINCT: u8 = 7;

const KIND_COUNT_STAR: u8 = 0;
const KIND_COUNT: u8 = 1;

/// The wire kind of `approx_count_distinct(col)`: a count of the non-NULL rows and a sketch.
pub const APPROX_DISTINCT: u8 = 6;

/// What every partial frame of a job carries, fixed by the plan.
#[derive(Clone, Debug, PartialEq)]
pub struct Schema {
    key_parts: usize,
    float_keys: u32,
    string_keys: u32,
    specs: Vec<AggSpec>,
    aggs: Vec<Agg>,
    keys: Keys,
    proofs: Proofs,
    packing: Packing,
    /// The columns a table holds its states in, which [`Proofs::counts_rows`] shapes.
    columns: columns::Layout,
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
            counts_rows: specs.iter().map(|s| s.kind == KIND_COUNT_STAR).collect(),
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

/// One aggregate: its wire kind (0 COUNT(*), 1 COUNT, 2 SUM, 3 AVG, 4 MIN, 5 MAX,
/// [`APPROX_DISTINCT`], [`COUNT_DISTINCT`]), its wire column id, and the state the reducer keeps
/// for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AggSpec {
    pub kind: u8,
    pub column: u32,
    pub agg: Agg,
}

impl Schema {
    /// A schema of `key_parts` key parts, the parts in `float_keys` floats and those in
    /// `string_keys` strings. With a [`COUNT_DISTINCT`] aggregate, rows are (group, value) pairs
    /// whose value is the last key part, and every such aggregate must count it (the same wire
    /// column).
    pub fn new(
        key_parts: usize,
        float_keys: u32,
        string_keys: u32,
        specs: Vec<AggSpec>,
    ) -> Result<Self, ConfigError> {
        let within = |mask: u32| key_parts == 32 || mask >> key_parts == 0;
        if key_parts > 32 || !within(float_keys | string_keys) || float_keys & string_keys != 0 {
            return Err(ConfigError::Invalid(Invalid::KeyParts));
        }
        if key_parts == 0 && specs.is_empty() {
            return Err(ConfigError::Invalid(Invalid::Empty));
        }
        let fits = |s: &AggSpec| {
            use Agg::*;
            matches!(
                (s.kind, s.agg),
                (0 | 1 | COUNT_DISTINCT, Count)
                    | (2 | 3, SumInt | SumFloat)
                    | (4, MinInt | MinFloat | MinText)
                    | (5, MaxInt | MaxFloat | MaxText)
                    | (APPROX_DISTINCT, Sketch)
            )
        };
        if !specs.iter().all(fits) {
            return Err(ConfigError::Invalid(Invalid::AggregateState));
        }
        let keys = keys(key_parts, float_keys, string_keys, &specs)?;
        let aggs: Vec<Agg> = specs.iter().map(|s| s.agg).collect();
        let proofs = Proofs::none(key_parts, &specs);
        let columns = columns::Layout::new(&aggs, &proofs.counts_rows);
        let mut schema = Self {
            key_parts,
            float_keys,
            string_keys,
            specs,
            aggs,
            keys,
            proofs,
            packing: Packing::Canonical,
            columns,
        };
        schema.packing = schema.packing_of();
        if frame::one_row_bytes(&schema, schema.key_fixed()) > MAX_PAYLOAD {
            return Err(ConfigError::Invalid(Invalid::RowTooLarge));
        }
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
                .all(|(s, &rows)| !rows || !matches!(s.kind, KIND_COUNT | COUNT_DISTINCT));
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

    /// What a spill block holds, its states at `widths` ([`columns::Layout::put_state`]).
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

    /// How the keys a reducer of this schema outputs are held until a frame stores them: as
    /// its table stores them, or, for pairs, as their group parts lie in the pairs' stored keys
    /// ([`Schema::pair_group`]). Packed pairs pack their group parts as the output schema's
    /// tables pack its keys: the same parts, proven alike ([`Schema::with_proofs`]).
    pub fn output_packing(&self) -> &Packing {
        match (&self.keys, &self.packing) {
            (Keys::Groups(_), _) => &self.packing,
            (Keys::Pairs { output, .. }, Packing::Fixed(_)) => output.packing(),
            (Keys::Pairs { .. }, Packing::Canonical) => &CANONICAL,
        }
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
        self.pairs() && self.specs.iter().all(|spec| spec.kind == COUNT_DISTINCT)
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
    /// is its group's key as [`Schema::output_packing`] holds it, and whether its value is
    /// present (not NULL). Read where they lie: a packed pair is not unpacked.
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
    /// and every text value [`MAX_TEXT`](crate::text::MAX_TEXT) long.
    pub fn max_sketch_bytes(&self) -> usize {
        let held = self.aggs.iter().filter_map(|agg| agg.held());
        held.map(|kind| kind.max_bytes()).sum()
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
            [s.kind, c0, c1, c2, c3, s.agg as u8]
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

/// What a schema's rows are keyed by: groups, or with a [`COUNT_DISTINCT`], (group, value)
/// pairs, which fold into groups of the same parts but the last, counted by COUNTs.
pub(crate) fn keys(
    key_parts: usize,
    float_keys: u32,
    string_keys: u32,
    specs: &[AggSpec],
) -> Result<Keys, ConfigError> {
    let layout = |parts: Range<usize>| {
        let strings = parts
            .clone()
            .filter(|p| (string_keys >> p) & 1 == 1)
            .count();
        Layout::new(parts.len() - strings, strings)
    };
    let mut distinct = specs.iter().filter(|s| s.kind == COUNT_DISTINCT);
    let Some(first) = distinct.next() else {
        return Ok(Keys::Groups(layout(0..key_parts)));
    };
    if key_parts == 0 {
        return Err(ConfigError::Invalid(Invalid::DistinctWithoutValue));
    }
    if distinct.any(|s| s.column != first.column) {
        return Err(ConfigError::Invalid(Invalid::DistinctColumns));
    }
    let last = key_parts - 1;
    let group = (1u32 << last) - 1;
    let counts = specs.iter().map(|&s| match s.kind {
        COUNT_DISTINCT => AggSpec {
            kind: KIND_COUNT,
            ..s
        },
        _ => s,
    });
    let output = Schema::new(
        last,
        float_keys & group,
        string_keys & group,
        counts.collect(),
    )?;
    Ok(Keys::Pairs {
        value: layout(last..key_parts),
        output: Box::new(output),
    })
}

/// The hash of `key`, a row's key of `schema` as its tables store it ([`Schema::packing`]): its
/// segments' values folded in order ([`key::Fold`]).
pub fn key_hash(schema: &Schema, key: &[u8]) -> u64 {
    fold(schema, schema.packing(), key, 2).finish()
}

/// The hash of `key`, a row's canonical key of `schema` ([`put_key`]): the one it has stored
/// ([`key_hash`]).
pub fn canonical_key_hash(schema: &Schema, key: &[u8]) -> u64 {
    fold(schema, &CANONICAL, key, 2).finish()
}

/// For pairs, the hash of a row's group, `key` as the tables store it: its key's fold stopped
/// after the group's segment, the hash the group's key has in [`Schema::output`]. A group's own
/// key's, otherwise.
pub(crate) fn group_hash(schema: &Schema, key: &[u8]) -> u64 {
    fold(schema, schema.packing(), key, 1).finish()
}

/// The hash of a group folded from pairs of `schema`, its key held as
/// [`Schema::output_packing`] says: the [`group_hash`] of its pairs.
pub(crate) fn folded_key_hash(schema: &Schema, key: &[u8]) -> u64 {
    fold(schema.output(), schema.output_packing(), key, 2).finish()
}

/// The fold of `key`'s first `segments` segments, `key` stored as `packing` says.
fn fold(schema: &Schema, packing: &Packing, key: &[u8], segments: usize) -> key::Fold {
    match packing {
        Packing::Fixed(fixed) => fixed.fold(key::Fold::START, key, segments),
        Packing::Canonical => {
            let (mut fold, mut at) = (key::Fold::START, 0);
            for (layout, _) in &schema.segments()[..segments] {
                let len;
                (fold, len) = layout.fold(fold, &key[at..]);
                at += len;
            }
            fold
        }
    }
}

/// Write at the start of `key` the key whose every part is NULL, and return its length: none for
/// an ungrouped group, a NULL value's for an ungrouped pair.
pub fn null_key(schema: &Schema, key: &mut [u8]) -> usize {
    let mut at = 0;
    for (layout, parts) in schema
        .segments()
        .iter()
        .filter(|(_, parts)| !parts.is_empty())
    {
        let segment = &mut key[at..][..layout.fixed()];
        segment.fill(0);
        key::put_mask(segment, ((1u64 << parts.len()) - 1) as u32);
        at += segment.len();
    }
    at
}

/// Whether `key` is a row's key as [`put_key`] writes it: a whole canonical key per segment and
/// nothing after, no NULL bit past a segment's parts, NULL parts zero or empty, and floats
/// canonical.
pub(crate) fn is_canonical_key(schema: &Schema, key: &[u8]) -> bool {
    let mut at = 0;
    for (layout, parts) in schema.segments() {
        let Some(len) = layout.checked_len(&key[at..]) else {
            return false;
        };
        let segment = &key[at..at + len];
        at += len;
        if parts.is_empty() {
            continue;
        }
        let mask = key::mask(segment);
        if u64::from(mask) >> parts.len() != 0 {
            return false;
        }
        let (mut q, mut j) = (0, 0);
        for (bit, part) in parts.enumerate() {
            let null = (mask >> bit) & 1 == 1;
            let ok = match (schema.is_string(part), schema.is_float(part)) {
                (true, _) => {
                    j += 1;
                    !null || layout.string(segment, j - 1).is_empty()
                }
                (false, float) => {
                    let word = layout.numeric(segment, q);
                    q += 1;
                    match (null, float) {
                        (true, _) => word == 0,
                        (false, true) => agg::canonical(f64::from_bits(word)).to_bits() == word,
                        (false, false) => true,
                    }
                }
            };
            if !ok {
                return false;
            }
        }
    }
    at == key.len()
}

/// Whether a key packed by `fixed`, the schema's packing, is the packing of a canonical key,
/// checked on its fields with no key unpacked. A field holds its canonical word's low bytes
/// and the rest follow from them, so only what [`is_canonical_key`] checks of a word can fail:
/// a mask bit past its segment's parts, a NULL part's word not zero, a float not canonical.
pub(crate) fn packed_key_check<'a>(
    schema: &'a Schema,
    fixed: &'a Fixed,
) -> impl Fn(&[u8]) -> bool + 'a {
    let segments = schema.segments();
    move |key| {
        for (s, (_, parts)) in segments.iter().enumerate() {
            if parts.is_empty() {
                continue;
            }
            let mask = fixed.field(key, fixed.mask_field(s));
            let floats = (schema.float_keys >> parts.start) & parts_mask(parts.len());
            if mask >> parts.len() != 0 {
                return false;
            }
            // A part neither NULL nor a float holds any word.
            let checked = mask | u64::from(floats);
            for bit in (0..parts.len()).filter(|bit| checked >> bit & 1 == 1) {
                let word = fixed.field(key, fixed.part_field(s, bit));
                let ok = match mask >> bit & 1 == 1 {
                    true => word == 0,
                    false => agg::canonical(f64::from_bits(word)).to_bits() == word,
                };
                if !ok {
                    return false;
                }
            }
        }
        true
    }
}

/// The parts of `key`, a row's key of `schema` that a frame's check accepted, in order: what
/// [`put_key`] wrote, floats canonical.
pub fn read_key<'k>(schema: &'k Schema, key: &'k [u8]) -> impl Iterator<Item = Part<'k>> + 'k {
    let value_at = schema.pair_value_at(key).unwrap_or(key.len());
    let [group, value] = schema.segments();
    let segments = [(group, &key[..value_at]), (value, &key[value_at..])];
    segments
        .into_iter()
        .flat_map(move |((layout, parts), segment)| {
            let mask = if parts.is_empty() {
                0
            } else {
                key::mask(segment)
            };
            let (mut q, mut j) = (0, 0);
            parts.enumerate().map(move |(bit, part)| {
                let null = (mask >> bit) & 1 == 1;
                match (schema.is_string(part), schema.is_float(part)) {
                    (true, _) => {
                        j += 1;
                        match null {
                            true => Part::Null,
                            false => Part::Bytes(layout.string(segment, j - 1)),
                        }
                    }
                    (false, float) => {
                        q += 1;
                        let word = layout.numeric(segment, q - 1);
                        match (null, float) {
                            (true, _) => Part::Null,
                            (false, true) => Part::Float(f64::from_bits(word)),
                            (false, false) => Part::Int(word as i64),
                        }
                    }
                }
            })
        })
}

/// One key part's value, as [`put_key`] writes it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Part<'a> {
    Null,
    Int(i64),
    Float(f64),
    Bytes(&'a [u8]),
}

/// Why [`put_key`] wrote no key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyError {
    /// Not one part for each of the schema's key parts.
    Parts,
    /// A part's value is not of the part's type: an integer for a float part, say.
    Type(usize),
    /// The key is longer than [`Schema::max_key_bytes`]: no frame could hold its group.
    TooLong,
}

/// The length of the key `parts` make in `schema`: its fixed bytes and its string values'.
pub fn key_len(schema: &Schema, parts: &[Part]) -> usize {
    let strings = parts
        .iter()
        .enumerate()
        .filter(|&(p, _)| schema.is_string(p));
    strings.fold(schema.key_fixed(), |sum, (_, part)| match part {
        Part::Bytes(b) => sum.saturating_add(b.len()),
        _ => sum,
    })
}

/// Write `parts`, a value for each key part, as `schema`'s key at the start of `key`, which
/// holds [`Schema::max_key_bytes`], and return its length. Floats are written canonical, so
/// equal values make equal keys whoever writes them.
pub fn put_key(schema: &Schema, parts: &[Part], key: &mut [u8]) -> Result<usize, KeyError> {
    if parts.len() != schema.key_parts {
        return Err(KeyError::Parts);
    }
    if key_len(schema, parts) > schema.max_key_bytes() {
        return Err(KeyError::TooLong);
    }
    let mut at = 0;
    for (layout, range) in schema.segments() {
        if range.is_empty() {
            continue;
        }
        let segment = &mut key[at..];
        let mut mask = 0u32;
        let mut q = 0;
        for (bit, p) in range.clone().enumerate() {
            let word = match (parts[p], schema.is_string(p), schema.is_float(p)) {
                (Part::Null, string, _) => {
                    mask |= 1 << bit;
                    match string {
                        true => continue,
                        false => 0,
                    }
                }
                (Part::Bytes(_), true, _) => continue,
                (Part::Int(v), false, false) => v as u64,
                (Part::Float(v), false, true) => agg::canonical(v).to_bits(),
                _ => return Err(KeyError::Type(p)),
            };
            layout.put_numeric(segment, q, word);
            q += 1;
        }
        key::put_mask(segment, mask);
        let values = range
            .filter(|&p| schema.is_string(p))
            .map(|p| match parts[p] {
                Part::Bytes(b) => b,
                _ => &[],
            });
        at += layout.put_strings(segment, values);
    }
    Ok(at)
}

#[cfg(test)]
mod tests;
