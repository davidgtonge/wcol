# A native Vortex scanner, in a crate of its own

> **Open:** `rust/wcol-vortex` reads the files of the frozen edition `core2026.08.1` by itself, with no `vortex-*` crate. A query reads it under the feature `vortex`, which is off.

## Hypothesis

A Vortex file is a directory of segments, described by FlatBuffers, whose arrays are a small number of encodings nested in each other. Reading it takes no execution engine, no compressor and no async runtime, only the layout on disk, so it can be a second sans-I/O source beside the Parquet scanner's and lend the same batches.

Which encodings to read was measured: [vortex-clickbench-encodings.md](../experiments/vortex-clickbench-encodings.md).

## What runs

The 5 layouts and 12 array encodings of that survey, `vortex.bool` and `vortex.varbin` (which the writer uses for booleans and binary values), `vortex.alp` and `vortex.alprd` (in which it puts nearly all floating-point numbers), and NULLs. Dates, times, timestamps and decimals too, in `vortex.ext`, `vortex.datetimeparts`, `vortex.decimal` and `vortex.decimal_byte_parts`. Every column of the survey's sample of 1,000,000 rows reads as DuckDB reads it from Parquet, and so does every column of `hits`' first 500,000 rows written with columns that may be NULL. Of the compact writer's file, 13 columns read and 92 are refused, by `vortex.pco` or `vortex.zstd`. ClickBench's 43 queries answer over the sample as over its rows in Parquet, on 1 and on 4 threads.

## Design

**Shared, as it is:** `wcol-data`'s batches (`WcolColumn`), errors and their classes, `wcol-predicate`'s kernels and masks, and the reducers, which know nothing of files. **Not shared:** the footer, layouts and decoders. Parquet's path is not touched, and none of its code is copied.

**The interface** is the Parquet scanner's in small. `open` takes the file's last bytes, or says from where it needs them, and gives the columns, each a list of chunks with their segments. `Scanner::step` takes `Poll` or a finished read and answers `Read`, `Batch` (lent until the next step) or `Done`. The host does all I/O.

**Chunk boundaries** differ between columns, so a batch ends at the nearest of: the batch's row limit and the end of every planned column's current chunk. A column then has one data segment resident, and no value is copied to make up a batch. The writer's chunks are mostly multiples of 8,192 rows, so batches of that many or a divisor are rarely cut short.

**Memory** is one budget, `Config::memory_bytes`. A scan holds, per planned column, one data segment, and for a dictionary layout its dictionary's segment and the decoded dictionary; and the batch. The segments' sizes and a row's fixed bytes are in the footer, so a scan whose segments cannot fit is refused when it opens, naming the column. What is left is the room for dictionaries and text. Every dictionary, every text value of the batch, the values of runs and patches on their way to it, and OnPair's codes take from that one room before they are allocated, and a batch that does not fit is halved. A batch's text is allocated anew each time, so that what an earlier batch grew to is not held uncounted. A segment is decoded by ranges of rows, never whole, so a chunk of a million rows costs no more than its segment and a batch. The first version does not read part of a segment: one larger than the budget is an error. Not counted are the numbers a decoder holds on its way (eight bytes for each row of the batch, or entry of a dictionary, and each level of an array, and as much again for each of the three parts of a timestamp) and what a vector holds past its length. The footer is outside the budget: it is refused past 64 MiB of each of its three parts, and decodes to a small multiple of them. Reading an array's tree from the segment's end and then only the buffer ranges a batch needs is possible for fixed-width encodings, and is not built.

**Malformed input is an error, never a panic.** Offsets and lengths are checked, trees are limited in depth, as is one search of run ends or patches within another, and no allocation is sized by a number from the file without a bound from the budget, the batch or the footer's bytes.

**Offsets may share what they point at,** so a small file could name one large thing many times. Nothing is copied for each time it is named:

- An array's node is read where it lies, with its metadata, children and buffers borrowed from the segment. No tree of them is built.
- A footer lists at most 1,024 IDs of a kind, of at most 64 bytes each.
- Column names together may be no longer than the schema that holds them.
- A segment belongs to one layout, so there are no more chunks and dictionaries than entries in the segment map, which holds them in place. A count of layout nodes by their bytes would not do: the writer itself shares the nodes of columns of no rows.

**Nor does time go with them.** What is read again for each batch or each step of a search is bounded whatever the file says:

- A protobuf message may have 32 fields (Vortex's have 7 at most; the sample's files 6). Byte fields are stepped over whole, so this bounds a walk of any message, a long string constant's included.
- An FSST symbol table has 255 symbols at most, as its codes can name no more.
- A run end or a patch index may not be in a dictionary, which each step of its search would decode whole. A search may be within one other.

What a file claims of its rows is believed, as Parquet's runs are: a column of one constant costs little to hold and as long to scan as it claims.

**A dictionary within codes, lengths or offsets is decoded for each batch,** and not kept. On the 1,000,000-row sample, 92 of 154 such decodes were repeats, and they took under 1 ms of 8.2 s, so nothing was built for it.

**Text is lent as it is stored.** Like `wcol-parquet`, the scanner does not check that it is UTF-8: what only counts, groups or matches it does so by its bytes, and what needs text (a text function, Arrow) checks it.

**FlatBuffers are read by about 150 lines of our own.** Five tables are read and none written. The `flatbuffers` crate would bring generated code for Vortex's schemas, to be kept in step, and its readers reach the bytes with `unsafe` behind a verifier. The protobuf metadata is read the same way.

**Dependencies:** `fastlanes` 0.8 (Apache-2.0, Rust 1.91, about 450 KB of source, with `const_for`, `num-traits`, `pastey` and `seq-macro`) for unpacking blocks of 1,024 integers, whose layout is its authors'. FSST and OnPair decoding are each a table lookup per code, written here, so neither of their crates is needed.

**The edition** is `core2026.08.1`. A file does not name one, so the reader goes by IDs: each layout, array and type that it does not read is refused by its ID.

**What is not read is refused column by column.** `open` lists every column, each read or with why it is not, and a scan is made of columns that are read. Planning refuses a query that uses another, by its name, as it does one of a Parquet file or of a table in memory. An encoding is known only once a segment is read, so it is refused then.

**A float is the one written, to the bit.** `vortex.alp` holds an integer and two exponents, and the value is the integer times one power of ten and then times another, rounded after each, in that order. One power of both would give other last bits. A NaN, an infinity, -0.0 and any number that does not come back exactly are patches over the rest. Whether a row is NULL is said by the integers, or the left parts of `vortex.alprd`, and a patch does not change it.

**A date, a time or a decimal is the integer it is stored as.** A column has the type of that integer, which is what the decoders, filters and zone maps work with, and apart from it what Parquet would annotate the same values with (`wcol-data`'s `Logical`), which is what planning types them by. So nothing past planning knows of them, but for one array: a timestamp held as days, seconds and the rest is added up in the column's unit. A decimal's integer has 32 bits for up to 9 digits and 64 for up to 18, as in Parquet, and one wider than that is refused. A date in milliseconds and a time in seconds are refused, as in tables in memory.

## In a query

Under the feature `vortex` of `wcol-exec`, `wcol-plan` and `wcol`, a Vortex file is a third source of the scan task, beside Parquet and CSV ([vortex.md](../../vortex.md)). There is one graph, one scan task and one budget, and the reducers do not know which it was. The program carries what the footer says of the columns it reads, so a scan reads no footer.

**The scanner reads ranges of rows.** `Scanner::start` gives it the next split's, and what it holds of the last one it keeps: a scan that claims neighbouring splits reads a segment once.

**A scan keeps neighbouring splits.** Row groups of Parquet share no bytes, so their scans are dealt them dearest first, across all the scans, and each claim takes one from the fullest queue. Dealt so, neighbouring splits went to different scans, and each of these read and decoded the segments and dictionaries that they share. So a scan's queue is the splits planned for it, in order, and it claims from no other until that is empty. Then it takes the later half of the fullest queue, not one split: those are neighbours too, and a slow scan is still helped to the end. A filter that leaves much of the work in one part of the file costs more such halvings, and no more than that.

**A split is not a whole chunk.** In the sample, 8-byte columns have chunks of 131,072 rows, 4-byte columns of 262,144 and 2-byte columns of 524,288, and text is cut at other rows. Splits at the ends that all of them share would leave two for 1,000,000 rows. As a segment is decoded by ranges of rows, a cut inside one costs a second read of at most about 1 MB, and no row is decoded twice. So splits have up to 131,072 rows, and end where the segments cut have the fewest bytes.

**Where the last rows' runs and patches ended is remembered.** A batch is at most 8,192 rows, so each needs its first run and its first patch found in a segment of many. Searching for them took longer than reading them, as each step decodes a number that may itself be patched. So a segment carries, for each of its arrays, where the last range began and ended, and a search starts from the nearer of those that is not past the rows wanted. It is only where to look first: rows before the last ones are searched for from the start, and the positions go with the segment.

**A dictionary's codes are of 32 bits at most.** An array or layout with codes of 64 is refused, as no dictionary in memory has so many values.

**A batch that does not fit is halved,** not refused: planning cannot know how long the text of a batch is once decoded. Only when a batch of one row does not fit is it an error.

**Memory** is said by planning: the largest segments and a batch, from the footer, and room for text and dictionaries, or what the scan's floor leaves of the budget if that is less. A segment that does not fit is refused there, by the column's name. Two things are in no footer, so their room is a guess from what is: a segment may hold a dictionary, which for numbers has no more values than its rows or its type, and text may be larger than its segment, which is taken to be 16 times at most. One that is larger than its room stops the query, and the message says how many bytes it needed and how many there were.

**OnPair's tokens are copied 16 bytes at a time,** whatever their length, and the next overwrites what is past it: a call to copy a few bytes took longer than the copy, and was most of the time of a scan of a long text. The tokens have 16 bytes after the last for that, and are held while their segment is, rather than placed again for each batch. They count against the budget.

**The filter is the scanner's,** as a Parquet scan's is, by `wcol-predicate`'s kernels over the batch of one column at a time. It takes every predicate that a kernel tests, floats and NULL tests too. What it leaves is a mask, lent with the batch, so the rows dropped keep their places and no column is packed again. Numbers are decoded in runs of rows with at least 1,024 dropped between them, as a bit-packed block is unpacked whole; text is decoded row by row, as each value costs by its length. A batch that does not fit is halved and tested again from its first column.

**A column's segment is asked for when a batch first needs it,** so one whose rows all fail is never read. Columns that are tested are read one after another and not at once, which is more waits for a source whose reads are slow. That was not measured.

**A zone map only spares work.** It is a segment of its own, a table of a row for each zone, read before the first batch for each column tested, and planning counts it. If it would take over half of the room left, or is of a shape or encoding not read, the scan goes on without it. Damage in it is an error, as bounds the wrong way round are. A batch ends where a tested zone does, so the next may be passed over. The metadata's other layout, `vortex.stats` of older writers, is not read. On the 43 ClickBench queries it spares little, as few of them filter by what their rows are ordered by.

**Text that lies in a dictionary stays there.** Its rows are lent as places in it, as a Parquet scan's are, so a filter tests each entry once and a reducer hashes each once: both already remember what they found by the dictionary's scope. A scope is a number that no other dictionary of the scan has, and lasts while batches have that one, over more than one segment of places too. A row whose entry is NULL is made a NULL row. What a filter remembers, a byte an entry for each test, counts against the budget.

The values themselves are lent where the dictionary takes over 2 MiB, which is what a scan's computed columns are given room for, and where the output keeps rows, as each batch kept would copy the whole dictionary. They are made after the filter, for the rows that pass.

Not built: numbers lent as places in a dictionary, and a filter over a run's value. The compact writer's encodings are refused.
