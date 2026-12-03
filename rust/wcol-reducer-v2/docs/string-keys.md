# String keys: design

Status: revised after review, for sign-off before any signed-off file changes.

## Why

By a rough count, 13 of ClickBench's 33 GROUP BY queries group by a string or computed key
(SearchPhrase, URL, Title, MobilePhoneModel, …), and 3 more do so with COUNT(DISTINCT). v2
rejects every partial whose header has a string key.

## What arrives

A PWCL partial carries a string key part in two places:

- its key column in the directory, whose values are placeholders (0) and whose nulls are the
  part's NULL flags;
- a trailer after the columns, one entry per string part: its key index (`u8`), `rows + 1`
  little-endian `u32` offsets, a `u32` byte length and the bytes, then a `u32` length and one
  byte per row (1 present, 0 NULL).

The header's `string_mask` says which parts are strings. A key part is a string in every frame of
a job or in none, so it is part of the `Schema`, like `float_keys`.

What the engine does, and v2 must accept or deliberately reject:

- The engine's encoder writes the trailer in ascending key index, with a NULL's flag in both
  places and an empty byte span for it.
- Its decoder treats a part as NULL if either flag says so. v2 instead rejects a frame whose two
  flags disagree, or whose NULL row has a non-empty span: the engine never writes either, and
  guessing which is right would be a silent fallback.
- An empty partial (0 rows) may declare a string part and carry no trailer entry for it.
- A group whose frame would exceed the payload limit is an error in the engine too
  ("WCS frame exceeds maximum size"); there is no larger-record protocol.

## The change: one canonical key, as bytes

Today a key is `key_words` words: a NULL mask, then one word per part. Every module relies on
that fixed width: the table stores keys in fixed slots, spill records are a fixed size, merge
reads count records, and output frames hold a fixed number of rows.

Proposed: every key, numeric or not, becomes one canonical byte string, and fixed width goes
everywhere it is assumed:

```text
ungrouped: no bytes
grouped:
  mask: u32 BE (bit p set: part p is NULL)
  then each integer or float part, in part order:
    8 bytes BE (zero when NULL; floats canonical: -0.0 as 0.0, one NaN)
  then each string part, in part order:
    u32 BE length, then the bytes (length 0 when NULL)
```

Numeric parts come before string parts, so each numeric part sits at a fixed offset and is
decoded a column at a time, as now.

- Logically equal keys have identical bytes: NULL payloads are zero or empty, floats go through
  the existing `agg::canonical`, and strings compare as bytes, as the engine compares them (no
  collation or normalisation). The mask separates NULL from the empty string.
- Hashing, equality and spill order all use these bytes. A merge needs only a consistent total
  order, which byte order gives; it is not the SQL order, and nothing downstream relies on the
  reducer's output order: the engine's hash reducer has none either, and ordering is the
  finalizer's Sort step.
- A numeric-only key is `4 + 8k` bytes, so the same code serves it. There is no second key path.

## One bound: the longest key

`pwcl::max_key_bytes(schema)` is the longest canonical key v2 accepts: the most that leaves a
one-group output frame within the payload limit in the worst case. It is the one source for:

| Use | Bound |
|---|---|
| Decoding | A row whose key is longer fails the frame with `DecodeError::KeyTooLong`, before any cursor moves. |
| Table | `key_bytes` is at least `max_key_bytes`, so any key fits an empty table. |
| Decode workspace | The key buffer holds at least one longest key. |
| Spill record | `8 + max_key_bytes + 8 × row_words`, the longest record (`run::record_len` of the longest key, exposed as `Config::min_io_bytes`). |
| Merge blocks | `io_bytes` is at least one longest record. |
| Output | Every accepted key fits an empty frame, so encoding always makes progress. |

`Reducer::bytes_for` validates `key_bytes` and `io_bytes` against it (`ConfigError::Invalid`).

The cost: a key the engine could carry but that comes within a few bytes per stat column of the
limit is rejected explicitly, rather than accepted and then unencodable. The engine itself fails on
groups that large on its own output.

## Per module

### `table.rs`

```rust
struct GroupTable {
    len: usize,
    key_offsets: Box<[u32]>, // groups + 1 prefix offsets; key_offsets[0] == 0
    keys: Box<[u8]>,         // the arena, key_bytes long
    rows: Box<[u64]>,
    slots: Box<[u64]>,       // the index, unchanged
}
```

- A group's key is `keys[key_offsets[id]..key_offsets[id + 1]]`. The arena's used length is
  `key_offsets[len]`; there is no separate cursor. `key_bytes` must fit `u32`.
- Insertion is atomic: an upsert first looks the key up; an existing group updates even when the
  arena is full. Only a new group checks both `len < groups` and the key's length against the
  remaining arena bytes, before anything is modified, and either failure is the existing
  `Full`. `Consumed::Full(n)` is unchanged: the reducer need not know which capacity ran out.
- Clearing sets `len = 0`. Stale arena bytes stay but are unreachable, since only
  `key_offsets[..=len]` is meaningful.

### `pwcl.rs`

- The `Schema` gains `string_keys`.
- `open` accepts the trailer. It checks that there is one entry per string part in ascending
  index (none when there are 0 rows), that offsets are monotonic and in range, that the two NULL
  flags agree and that NULL rows are empty. It then places a cursor on each string part.
- **Decoding progress.** `open` rejects a key over the bound with `KeyTooLong`. `decode_rows`
  sizes every key in a slice from the string offsets and places it before any column cursor
  moves, so a slice whose keys do not fit fails with `Rows` having decoded nothing: a row is
  either fully decoded or no decoding progress for it has been made. The reducer's key buffer
  holds the keys of any slice (`frame_rows` rows' fixed parts, plus a payload of string values),
  so that failure is a bug, not a case to resume from. Decoding stays column by column.
- `encode` writes placeholder key columns plus the trailer. A frame fills by bytes: groups are
  added while the worst-case size of the frame, including the trailer, stays within the payload
  limit. Since every accepted key fits an empty frame, a frame never closes with no rows while
  groups remain. `frame_rows` becomes this worst-case size function.

### `run.rs` and `spill.rs`

- A record (`run.rs`) is a `u32` LE key length, the key, the row words (LE), then a `u32` check
  of all of those. A `Run` records its byte length.
- Merge inputs read blocks of bytes. A record cut off at a block's end is moved to the front of
  the block before the next read.
- A key length over `max_key_bytes`, a check that does not match, or a record running past the
  run's recorded end fails the job with `Error::CorruptRun` before the record is used. The check
  weights each 4-byte word by a distinct odd number, so any change within one word is always
  caught; it guards against storage corruption, not tampering.

### `lib.rs`

`Config` replaces `io_records` with `io_bytes` and adds `key_bytes`. `bytes_for` stays exact. The
decode slice is bounded by rows and by key bytes.

### `agg.rs`, `stream.rs`

Unchanged.

## Memory and progress

- **Arena:** a table holds at most `groups` groups and `key_bytes` key bytes. A key always fits an
  empty table, so every spill makes progress, as now.
- **Merge buffers:** each merge input's block holds one longest record, so `io_bytes` is at least
  about 64 KiB. With `fan_in` 16 that puts a floor of about 1 MiB on merge buffers, below
  today's 8.8 MiB default.
- **Exact sizing:** `bytes_for` stays exact, and steps still allocate nothing.

## Performance

The likely costs for numeric keys are the extra offset loads, hashing bytes rather than words,
writing the canonical key, and parsing variable-length spill records. The arena may also pack
keys more densely. If the benchmark shows a regression, the first step is to speed up the
kernels: hash and compare word-at-a-time and write numeric parts directly. Only after that is
measured would fixed-width numeric keys be considered. Specialise computation before
specialising representation.

## Decisions (approved in review)

1. One canonical byte key for every key; any separate numeric representation waits on
   measurement.
2. Explicit `groups` and `key_bytes` (and `io_bytes`) in `Config`; the planner derives them from
   its budget.
3. Order of work, file by file for sign-off: `table.rs`, then `pwcl.rs`, `spill.rs`, `lib.rs`,
   then the simulation and benchmark gaining string-key shapes.

## Tests

- The differential simulation gains string-key schemas from the engine's own encoder: mixed
  NULL and empty strings, long keys near `max_key_bytes`, keys sharing prefixes, a string part
  that is all NULL in a frame, and empty partials. All of it runs under fragmentation, tiny tables
  and arenas, spills and stale completions.
- Identical string keys from independently encoded streams merge into one group.
- Empty global aggregation under the new key representation.
- Table:
  - arena exhaustion before group exhaustion, and the reverse;
  - existing groups updating when the arena is full;
  - a failed insert that leaves the table unchanged;
  - repeated clearing with stale arena bytes.
- Decoding:
  - the key buffer running out partway through a frame, with every row decoded exactly once;
  - a key one byte over `max_key_bytes`;
  - NULL flags that disagree between the key column and the trailer;
  - malformed offsets.
- Spill:
  - records cut off at every block boundary;
  - truncated length prefixes;
  - key lengths over the bound;
  - records running past a run's end.
- Output:
  - a one-group frame with a key of exactly `max_key_bytes`;
  - every frame within the payload limit and decoding in the engine.
- `step` still allocates nothing, and `new` still allocates exactly `bytes_for`.

## Not in scope

Dictionary frames (raw-row input), COUNT(DISTINCT), approx_count_distinct and ranking under
LIMIT are separate steps. This change only lets string-keyed partials through the reducer.
