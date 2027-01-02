# Raw Snappy blocks, in the caller's buffers

This crate compresses and decompresses [raw Snappy
blocks](https://github.com/google/snappy/blob/main/format_description.txt), such as the pages of a
Parquet file. Its functions read and write buffers that you give them. They allocate nothing, and
the crate has no `unsafe`, no dependencies and no `std`.

```toml
[dependencies]
wcol-snappy = "0.3"
```

- **`compress`** makes a block of bytes, with a table of yours to work in. `max_compressed_len` says
  how much room is always enough.
- **`decompress`** gives a block's bytes back. `decompressed_len` says how many there are.
- **`Decoder`** does the same for a block that arrives in pieces of any size. Between them it keeps
  a few numbers, and none of the input.

```rust
use wcol_snappy::{compress, decompress, decompressed_len, max_compressed_len, Decoder};

let text = b"the cat sat on the mat, and the cat sat on the hat";

// The table's size sets how many repeats are found: here, as many as in any input this long.
let mut table = [0; 64];
let mut block = [0; max_compressed_len(50)];
let len = compress(text, &mut block, &mut table)?;
let block = &block[..len];
assert!(len < text.len());

let mut out = [0; 50];
assert_eq!(decompressed_len(block)?, out.len());
decompress(block, &mut out)?;
assert_eq!(&out, text);

// The same, from pieces.
let mut out = [0; 50];
let mut decoder = Decoder::default();
for piece in block.chunks(7) {
    decoder.feed(piece, &mut out)?;
}
decoder.finish(&out)?;
assert_eq!(&out, text);
# Ok::<(), Box<dyn std::error::Error>>(())
```

## What it does not do

- **`compress` does not look for every repeat.** It looks within each 64 KiB of the input alone, and
  the longer it finds none there, the fewer places it tries. A table of 16,384 slots finds the most.
- **The framed format** (`.sz` files, and streams with checksums) is another one, around blocks like
  these. This crate neither reads nor writes it.
- **A block has no checksum.** One that is damaged is an error or other bytes, never a panic.
- **The output is one buffer.** `Decoder` takes its input in pieces, but a copy may reach back to the
  start of the block, so all of its output stays in place until the end.
- **`decompressed_len` believes the block.** It may say up to 4 GiB of a block of a few bytes, so
  bound it before you allocate as much. No sound block decompresses to more than 64 bytes for
  every 3 of its own.

It is part of [WCOL](https://wcol.dev), a SQL query engine, whose Parquet reader decompresses with
it.

## Tests

From `rust/` of [the repository](https://github.com/davidgtonge/wcol):

```sh
cargo test -p wcol-snappy
```
