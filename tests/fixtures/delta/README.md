# Delta Lake tables that other programs wrote

Sixteen of the small tables that Delta Lake tests its own readers with, each in `delta/`, beside the rows it holds in `expected/`. Spark wrote them. They are from [delta-kernel-rs](https://github.com/delta-io/delta-kernel-rs/tree/7cc00c24fa7c427f5b699db375229eb46c342b33/kernel/tests/golden_data), under the Apache License 2.0 (`LICENSE`), as they are there but for the checksum files, left out. `rust/wcol/tests/runtime/delta.rs` reads them.
