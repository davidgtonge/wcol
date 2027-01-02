//! A segment of the lent batch, keyed: each run of one key written and hashed once
//! ([`build`]), given its group, and updated from its kept rows' values.

use std::mem::size_of;
use std::ops::Range;

use wcol_aggregate::agg::{Input, KeptRows};
use wcol_aggregate::combine::{CombineError, CombinerConfig, Combining, Forwarded, KeyRows};
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::HEADER_BYTES;
use wcol_aggregate::{key_hash, Fold};
use wcol_data::error::WcolResult;

use super::agg_inputs::{agg_inputs, emptied, Failed};
use super::few::{self, FEW};
use super::{
    build, combine_error, words, AggInput, Columns, Inputs, KeyingStats, NO_KEY, STRING_KEY_BYTES,
};
use crate::tasks::scan::timings::{since, tick, Timings};

/// A segment of the lent batch's rows, keyed: each run has a key of its own, or, of few, the one
/// of every run that equals it.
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
    /// Each run's first row, and how many runs there are, of few keys those past the segment too.
    pub(super) heads: Box<[u32]>,
    pub(super) runs: usize,
    /// How many numbers the batch's keys take, when few ([`few::numbers`]) and not forwarded.
    pub(super) few: Option<usize>,
    /// Of few keys, each number's key, [`NO_KEY`] before a run has it, and each key's first row.
    numbered: Box<[u32]>,
    firsts: Box<[u32]>,
    /// Each new key's word of the part being written and its hash's fold, as they are written
    /// ([`build::write_keys`]).
    words: Box<[u64]>,
    folds: Box<[Fold]>,
    /// The segment's keys, as the schema's tables store them: key `k` is
    /// `keys[key_offsets[k]..key_offsets[k + 1]]`, and its hash `hashes[k]`, made with it and
    /// carried with it from here on.
    pub(super) key_offsets: Box<[u32]>,
    pub(super) keys: Box<[u8]>,
    pub(super) hashes: Box<[u64]>,
    pub(super) n_keys: usize,
    /// Each forwarded row's key ([`Keyed::point_at_keys`]), or, of few, each run's, until its
    /// group takes its place.
    pub(super) refs: Box<[u32]>,
    /// Room for each key's group, as the combiner gives them.
    ids: Box<[u32]>,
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
        // `kept`; `starts` and `refs`; `numbered` and `firsts`; `key_offsets`, `ids` and
        // `heads`, then `words`, `hashes` and `folds`.
        let words =
            batch_rows.div_ceil(32) + rows.div_ceil(32) + rows + 2 * rows.min(FEW) + 3 * keys + 1;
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
            runs: 0,
            few: None,
            numbered: vec![NO_KEY; rows.min(FEW)].into(),
            firsts: vec![0; rows.min(FEW)].into(),
            words: vec![0; keys].into(),
            folds: vec![Fold::START; keys].into(),
            key_offsets: vec![0; keys + 1].into(),
            keys: vec![0; key_bytes].into(),
            hashes: vec![0; keys].into(),
            n_keys: 0,
            refs: vec![NO_KEY; rows].into(),
            ids: vec![0; keys].into(),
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
            self.few = few::numbers(columns, parts, self.numbered.len());
        }
    }

    /// Start a key at each kept row of `rows`, runs or not: forwarded rows are mostly of
    /// distinct keys, which is why they forward, so finding their runs costs more than it saves.
    pub(super) fn start_each(&mut self, rows: Range<usize>) {
        let words = rows.start >> 5..rows.end.div_ceil(32);
        self.starts[words.clone()].copy_from_slice(&self.kept[words]);
        self.few = None;
    }

    /// Point each of the segment's forwarded rows at its key, one each ([`Keyed::start_each`]).
    pub(super) fn point_at_keys(&mut self) {
        for (k, &row) in self.heads[..self.n_keys].iter().enumerate() {
            self.refs[row as usize] = k as u32;
        }
    }

    /// Key `rows`, their runs marked ([`Keyed::mark_runs`]), as a new segment, until its key
    /// bytes are full: each run takes a new key, or, of few, the one an earlier run has. The new
    /// keys are written, as the schema's tables store them, and hashed, a key part at a time
    /// ([`build::write_keys`]). Returns the row after the segment's last.
    pub(super) fn key(
        &mut self,
        schema: &Schema,
        inputs: &Inputs,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> WcolResult<usize> {
        (self.n_keys, self.runs, self.key_offsets[0]) = (0, 0, 0);
        let Some(first) = KeptRows::new(&self.kept, rows.clone()).next(&self.kept) else {
            return Ok(rows.end);
        };
        if self.key_parts == 0 {
            // The one key, the empty one, its run from the first kept row.
            (self.n_keys, self.runs) = (1, 1);
            (self.key_offsets[1], self.heads[0]) = (0, first as u32);
            self.hashes[0] = key_hash(schema, &[]);
            self.stats.keys_built += 1;
            return Ok(rows.end);
        }
        // The segment's first kept row starts a run, whatever the row before it.
        self.starts[first >> 5] |= 1 << (first & 31);
        let end = self
            .heads(schema, columns, rows.clone())
            .map_err(combine_error)?;
        let kept = words(rows.start..end).map(|(w, bits)| (self.kept[w] & bits).count_ones());
        self.stats.rows += u64::from(kept.sum::<u32>());
        let n = self.n_keys;
        let scratch = build::Scratch {
            heads: match self.few {
                Some(_) => &self.firsts[..n],
                None => &self.heads[..n],
            },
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
        )?;
        self.stats.keys_built += n as u64;
        self.stats.key_bytes_constructed += u64::from(self.key_offsets[n]);
        Ok(end)
    }

    /// Give each run of `rows` its key, and each key its room, until the segment's key bytes are
    /// full. Returns the row after the segment's last: the first of the key that did not fit, or
    /// the end of `rows`.
    fn heads(
        &mut self,
        schema: &Schema,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> Result<usize, CombineError> {
        let (longest, bytes) = (self.longest, self.keys.len());
        let (keys, full) = match self.few {
            Some(numbers) => {
                let keys = self.number_runs(columns, numbers, rows.clone());
                let firsts = self.firsts[..keys].iter().map(|&row| row as usize);
                let ends = &mut self.key_offsets[1..];
                fit(schema, columns, firsts, (longest, bytes, ends))?
            }
            None => {
                let mut starts = KeptRows::new(&self.starts, rows.clone());
                let starts = std::iter::from_fn(|| starts.next(&self.starts));
                let firsts = starts.zip(&mut self.heads).map(|(row, head)| {
                    *head = row as u32;
                    row
                });
                let ends = &mut self.key_offsets[1..];
                let (keys, full) = fit(schema, columns, firsts, (longest, bytes, ends))?;
                self.runs = keys;
                (keys, full)
            }
        };
        self.n_keys = keys;
        Ok(full.unwrap_or(rows.end))
    }

    /// Find the keys of the runs of `rows` by their numbers, below `numbers`: each run's in
    /// `refs`, and each key's first row in `firsts`, in row order. Returns how many keys there are.
    fn number_runs(
        &mut self,
        columns: Columns<'_, '_>,
        numbers: usize,
        rows: Range<usize>,
    ) -> usize {
        self.numbered[..numbers].fill(NO_KEY);
        let (mut keys, mut runs) = (0, 0);
        let mut starts = KeptRows::new(&self.starts, rows);
        while let Some(row) = starts.next(&self.starts) {
            let key = &mut self.numbered[few::number(columns, self.key_parts, row)];
            if *key == NO_KEY {
                *key = keys as u32;
                self.firsts[keys] = row as u32;
                keys += 1;
            }
            (self.heads[runs], self.refs[runs]) = (row as u32, *key);
            runs += 1;
        }
        self.runs = runs;
        keys
    }

    /// Give the segment's keys their groups, as many as the combiner holds, and update those
    /// with the values of `rows`, keyed in this segment: a run a key, up to the first key
    /// without a group, the combiner full. Keys have groups in order, so that key's head is
    /// where it stops. Returns the row the combiner filled at, if it did: the rows before it are
    /// taken, and the rest are not.
    pub(super) fn combine(
        &mut self,
        combiner: &mut Combining<'_>,
        aggs: &[AggInput],
        columns: Columns<'_, '_>,
        rows: Range<usize>,
        timings: &mut Timings,
    ) -> Result<Option<usize>, Failed> {
        let n = self.n_keys;
        self.stats.keys_hashed += n as u64;
        let started = tick();
        let groups = combiner.group_ids(
            &self.key_offsets[..=n],
            &self.keys,
            &self.hashes[..n],
            &mut self.ids[..n],
        );
        timings.lookup += since(started);
        let groups = groups?;
        let started = tick();
        let firsts = match self.few {
            Some(_) => &self.firsts[..n],
            None => &self.heads[..n],
        };
        let stop = match firsts.get(groups.count()) {
            Some(&row) => row as usize,
            None => rows.end,
        };
        let heads = &self.heads[..self.runs];
        let heads = &heads[..heads.partition_point(|&row| (row as usize) < stop)];
        let groups = match self.few {
            Some(_) => groups.by_run(&mut self.refs[..heads.len()]),
            None => groups,
        };
        let taken = match stop > rows.start {
            true => {
                let values = agg_inputs(&mut self.values, aggs, columns, rows.start..stop)?;
                let keyed = KeyRows {
                    heads,
                    kept: &self.kept,
                    start: rows.start,
                    end: stop,
                };
                let taken = groups.update(keyed, &values);
                self.values = emptied(values);
                taken?
            }
            false => 0,
        };
        timings.update += since(started);
        let at = rows.start + taken;
        Ok((at < rows.end).then_some(at))
    }
}

/// Give the key of each of `rows` its room: `longest` bytes at most, and `bytes` for them all,
/// each one's end in `ends`. Returns how many have it, and the row of the first that has not.
fn fit(
    schema: &Schema,
    columns: Columns<'_, '_>,
    rows: impl Iterator<Item = usize>,
    (longest, bytes, ends): (usize, usize, &mut [u32]),
) -> Result<(usize, Option<usize>), CombineError> {
    let (base, strings) = (schema.min_stored_key_bytes(), schema.string_keys());
    let texts = (0..schema.key_parts()).filter(|&p| strings >> p & 1 == 1);
    let (mut keys, mut at) = (0, 0);
    for (row, end) in rows.zip(ends) {
        let need = match strings {
            0 => base,
            _ => {
                base + texts
                    .clone()
                    .map(|p| build::text_len(columns.key(p), row))
                    .sum::<usize>()
            }
        };
        if need > longest {
            return Err(CombineError::KeyTooLong);
        }
        if at + need > bytes {
            // The segment's key bytes are full: the next segment takes this row.
            return Ok((keys, Some(row)));
        }
        at += need;
        keys += 1;
        *end = at as u32;
    }
    Ok((keys, None))
}
