//! A segment of the lent batch, keyed: each run of one key written and hashed once
//! ([`build`]), given its group, and updated from its kept rows' values.

use std::mem::size_of;
use std::ops::Range;

use wcol_aggregate::agg::{Input, KeptRows, Runs};
use wcol_aggregate::combine::{CombineError, Combiner, CombinerConfig, Forwarded};
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::HEADER_BYTES;
use wcol_aggregate::{key_hash, Fold};
use wcol_data::error::WcolResult;

use super::agg_inputs::{agg_inputs, emptied, Failed};
use super::{
    build, combine_error, words, AggInput, Columns, Inputs, KeyingStats, NO_KEY, STRING_KEY_BYTES,
};

/// A segment of the lent batch's rows, keyed: each distinct key once, and each row's key.
pub(super) struct Keyed {
    /// The longest key a frame holds.
    longest: usize,
    /// The key's parts: none puts every row in one group.
    key_parts: usize,
    /// The batch's rows the filter kept: bit `r % 32` of word `r / 32`.
    pub(super) kept: Box<[u32]>,
    /// The kept rows that start a run of one key, as `kept` lays its bits out
    /// ([`Keyed::mark_runs`]).
    starts: Box<[u32]>,
    /// Each new key's row, its word of the part being written and its hash's fold, as they are
    /// written ([`build::write_keys`]).
    pub(super) heads: Box<[u32]>,
    words: Box<[u64]>,
    folds: Box<[Fold]>,
    /// The segment's keys, as the schema's tables store them: key `k` is
    /// `keys[key_offsets[k]..key_offsets[k + 1]]`, and its hash `hashes[k]`, made with it and
    /// carried with it from here on.
    pub(super) key_offsets: Box<[u32]>,
    pub(super) keys: Box<[u8]>,
    pub(super) hashes: Box<[u64]>,
    pub(super) n_keys: usize,
    /// Each kept row's key: its run's. A dropped row's is neither written nor read.
    pub(super) refs: Box<[u32]>,
    /// Each key's group: the first `given` keys have one.
    pub(super) ids: Box<[u32]>,
    given: usize,
    /// Room for the lent batch's aggregates' inputs, a batch's at a time ([`inputs`]).
    pub(super) values: Vec<(Input<'static>, i8)>,
    /// Rows keyed, and keys written and hashed, by this output.
    pub(super) stats: KeyingStats,
}

impl Keyed {
    /// The longest key a frame holds, and the bytes a segment's keys take at most.
    fn key_room(config: &CombinerConfig, batch_rows: usize) -> (usize, usize) {
        let schema = &config.schema;
        let longest = schema.max_key_bytes_in(config.frame_bytes - HEADER_BYTES);
        let strings = match schema.string_parts() {
            0 => 0,
            _ => longest + STRING_KEY_BYTES,
        };
        (
            longest,
            batch_rows * schema.min_stored_key_bytes() + strings,
        )
    }

    /// The rows a segment keys, and the most keys it holds: a key a kept row at most, or, with
    /// no key part, no row keyed and the one empty key.
    fn keyed_rows(config: &CombinerConfig, batch_rows: usize) -> (usize, usize) {
        match config.schema.key_parts() {
            0 => (0, 1),
            _ => (batch_rows, batch_rows),
        }
    }

    /// The most [`Keyed::new`]'s keying holds: its batch's buffers, and its aggregates' inputs.
    pub(super) fn bytes(config: &CombinerConfig, batch_rows: usize) -> usize {
        let ((_, key_bytes), (rows, keys)) = (
            Self::key_room(config, batch_rows),
            Self::keyed_rows(config, batch_rows),
        );
        // `kept`; `starts` and `refs`; `key_offsets`, `ids` and `heads`, then `words`, `hashes`
        // and `folds`.
        let words = batch_rows.div_ceil(32) + rows.div_ceil(32) + rows + 3 * keys + 1;
        let inputs = config.schema.aggs().len() * size_of::<(Input<'static>, i8)>();
        words * size_of::<u32>() + 3 * keys * size_of::<u64>() + key_bytes + inputs
    }

    pub(super) fn new(config: &CombinerConfig, batch_rows: usize) -> Self {
        let ((longest, key_bytes), (rows, keys)) = (
            Self::key_room(config, batch_rows),
            Self::keyed_rows(config, batch_rows),
        );
        Self {
            longest,
            key_parts: config.schema.key_parts(),
            kept: vec![0; batch_rows.div_ceil(32)].into(),
            starts: vec![0; rows.div_ceil(32)].into(),
            heads: vec![0; keys].into(),
            words: vec![0; keys].into(),
            folds: vec![Fold::START; keys].into(),
            key_offsets: vec![0; keys + 1].into(),
            keys: vec![0; key_bytes].into(),
            hashes: vec![0; keys].into(),
            n_keys: 0,
            refs: vec![NO_KEY; rows].into(),
            ids: vec![0; keys].into(),
            given: 0,
            values: Vec::with_capacity(config.schema.aggs().len()),
            stats: KeyingStats::default(),
        }
    }

    pub(super) fn keep_words(&mut self, words: Option<&[u32]>, rows: usize) {
        let dest = &mut self.kept[..rows.div_ceil(32)];
        match words {
            Some(kept) => dest.copy_from_slice(&kept[..dest.len()]),
            None => dest.fill(u32::MAX),
        }
    }

    /// The segment's keys, and `inputs`, to forward.
    pub(super) fn forwarded<'a>(&'a self, inputs: &'a [(Input<'a>, i8)]) -> Forwarded<'a> {
        Forwarded {
            key_offsets: &self.key_offsets[..=self.n_keys],
            keys: &self.keys,
            hashes: &self.hashes[..self.n_keys],
            refs: &self.refs,
            inputs,
        }
    }

    /// The rows that head the segment's keys: with a key a kept row ([`Keyed::start_each`]),
    /// its kept rows.
    pub(super) fn forwarded_rows(&self) -> &[u32] {
        &self.heads[..self.n_keys]
    }

    /// Mark which kept rows of `rows` start a run of one key, for [`Keyed::key`] to key them a
    /// segment at a time.
    pub(super) fn mark_runs(&mut self, columns: Columns<'_, '_>, parts: usize, rows: Range<usize>) {
        // The one empty key has no runs to find.
        if self.key_parts > 0 {
            build::mark_runs(&mut self.starts, &self.kept, rows, columns, parts);
        }
    }

    /// Start a key at each kept row of `rows`, runs or not: forwarded rows are mostly of
    /// distinct keys, which is why they forward, so finding their runs costs more than it saves.
    pub(super) fn start_each(&mut self, rows: Range<usize>) {
        let words = rows.start >> 5..rows.end.div_ceil(32);
        self.starts[words.clone()].copy_from_slice(&self.kept[words]);
    }

    /// Key `rows`, their runs marked ([`Keyed::mark_runs`]), as a new segment, until its key
    /// bytes are full: each kept row that starts a run takes a new key, and every other row its
    /// run's. The new keys are written, as the schema's tables store them, and hashed, a key
    /// part at a time ([`build::write_keys`]). Returns the row after the segment's last.
    pub(super) fn key(
        &mut self,
        schema: &Schema,
        inputs: &Inputs,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> WcolResult<usize> {
        (self.n_keys, self.given, self.key_offsets[0]) = (0, 0, 0);
        let Some(first) = KeptRows::new(&self.kept, rows.clone()).next(&self.kept) else {
            return Ok(rows.end);
        };
        if self.key_parts == 0 {
            // The one key, the empty one, its run from the first kept row.
            (self.n_keys, self.key_offsets[1], self.heads[0]) = (1, 0, first as u32);
            self.hashes[0] = key_hash(schema, &[]);
            self.stats.keys_built += 1;
            return Ok(rows.end);
        }
        // The segment's first kept row starts a run, whatever the row before it.
        self.starts[first >> 5] |= 1 << (first & 31);
        let end = self
            .heads(schema, columns, rows.clone())
            .map_err(|e| combine_error(e, inputs))?;
        self.point_at_runs(rows.start..end);
        let n = self.n_keys;
        let scratch = build::Scratch {
            heads: &self.heads[..n],
            words: &mut self.words[..n],
            folds: &mut self.folds[..n],
        };
        build::write_keys(
            schema,
            columns,
            inputs.text,
            scratch,
            build::Written {
                offsets: &mut self.key_offsets[..=n],
                keys: &mut self.keys,
                hashes: &mut self.hashes[..n],
            },
        )
        .map_err(|fault| match fault {
            build::Fault::Unproven => format!(
                "a key of columns {:?} breaks what the plan proved of it: a value wider \
                     than proven, or NULL",
                inputs.keys
            ),
            build::Fault::Type(p) => format!(
                "a key the combiner cannot hold: key part {p}'s column holds values of \
                 another type"
            ),
        })?;
        self.stats.keys_built += n as u64;
        self.stats.key_bytes_constructed += u64::from(self.key_offsets[n]);
        Ok(end)
    }

    /// Give each kept row of `rows` that starts a run a new key, its row its head, until the
    /// segment's key bytes are full. Returns the row after the segment's last: the head that
    /// did not fit, or the end of `rows`.
    fn heads(
        &mut self,
        schema: &Schema,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> Result<usize, CombineError> {
        let (base, strings) = (schema.min_stored_key_bytes(), schema.string_keys());
        let texts = (0..schema.key_parts()).filter(|&p| strings >> p & 1 == 1);
        let (heads, offsets, room) = (
            &mut self.heads[..],
            &mut self.key_offsets[..],
            self.keys.len(),
        );
        let (mut n, mut at, mut end) = (0, 0, rows.end);
        let mut starts = KeptRows::new(&self.starts, rows);
        while let Some(row) = starts.next(&self.starts) {
            let need = match strings {
                0 => base,
                _ => {
                    base + texts
                        .clone()
                        .map(|p| build::text_len(columns.key(p), row))
                        .sum::<usize>()
                }
            };
            if need > self.longest {
                return Err(CombineError::KeyTooLong);
            }
            if at + need > room {
                // The segment's key bytes are full: the next segment takes this row.
                end = row;
                break;
            }
            heads[n] = row as u32;
            at += need;
            n += 1;
            offsets[n] = at as u32;
        }
        self.n_keys = n;
        Ok(end)
    }

    /// Point each kept row of `rows` at its run's key, the runs' heads given their keys in
    /// order, a word of rows at a time. Counts the kept rows keyed.
    fn point_at_runs(&mut self, rows: Range<usize>) {
        let (kept, starts, refs) = (&self.kept, &self.starts, &mut self.refs);
        // The last run's key.
        let mut key = NO_KEY;
        let mut keyed = 0;
        for (w, bits) in words(rows) {
            let (kept, starts) = (kept[w] & bits, starts[w] & bits);
            // Runs start only at kept rows.
            if kept == 0 {
                continue;
            }
            keyed += kept.count_ones();
            if kept == u32::MAX {
                let mut starts = starts;
                for at in &mut refs[w << 5..][..32] {
                    key = key.wrapping_add(starts & 1);
                    starts >>= 1;
                    *at = key;
                }
                continue;
            }
            let mut rest = kept;
            while rest != 0 {
                let bit = rest.trailing_zeros();
                rest &= rest - 1;
                let started = (starts & (u32::MAX >> (31 - bit))).count_ones();
                refs[(w << 5) + bit as usize] = key.wrapping_add(started);
            }
            key = key.wrapping_add(starts.count_ones());
        }
        self.stats.rows += u64::from(keyed);
    }

    /// Give the segment's keys their groups, as many as the combiner holds.
    pub(super) fn look_up(&mut self, combiner: &mut Combiner) -> Result<(), CombineError> {
        let n = self.n_keys;
        self.stats.keys_hashed += n as u64;
        self.given = combiner.group_ids(
            &self.key_offsets[..=n],
            &self.keys,
            &self.hashes[..n],
            &mut self.ids[..n],
        )?;
        Ok(())
    }

    /// Update the groups of `rows`, keyed in this segment, with their values: a run a key, up
    /// to the first key without a group, the combiner full. Keys have groups in order, so that
    /// key's head is where it stops. Returns the row the combiner filled at, if it did: the
    /// rows before it are taken, and the rest are not.
    pub(super) fn update(
        &mut self,
        combiner: &mut Combiner,
        aggs: &[AggInput],
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> Result<Option<usize>, Failed> {
        let stop = match self.given < self.n_keys {
            true => self.heads[self.given] as usize,
            false => rows.end,
        };
        let taken = match stop > rows.start {
            true => {
                let values = agg_inputs(&mut self.values, aggs, columns, rows.start..stop)?;
                let runs = Runs {
                    groups: &self.ids[..self.given],
                    heads: &self.heads[..self.given],
                    kept: Some(&self.kept),
                    start: rows.start,
                    end: stop,
                };
                let taken = combiner.update(runs, &values);
                self.values = emptied(values);
                taken?
            }
            false => 0,
        };
        let at = rows.start + taken;
        Ok((at < rows.end).then_some(at))
    }
}
