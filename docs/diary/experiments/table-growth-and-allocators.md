# Table growth: `realloc` vs alloc+copy, mimalloc purge delay, and vacant-slot rebuild

<!-- area: aggregation -->

> **Partial** (native alloc+copy & mimalloc adopted; #57 closed) · [PR #48](https://github.com/davidgtonge/wcol/pull/48) · [PR #57](https://github.com/davidgtonge/wcol/pull/57) · [`35b4bbb4`](https://github.com/davidgtonge/wcol/commit/35b4bbb4)

## Hypothesis

Growing high-cardinality hash tables triggers OS page-fault storms and wasted tag comparisons during index rebuilds. Changing how buffers grow and how freed pages are retained should cut wall time on Q18, Q32, and Q33.

## What was tried & results

- **Alloc+copy vs `realloc` ([`35b4bbb4`](https://github.com/davidgtonge/wcol/commit/35b4bbb4), merged):** On macOS/native, `realloc` on multi-MiB buffers hit `vm_copy`/`madvise` stalls (15–50 ms per call; 3.5× slower under 4 threads). Switching native table growth to allocate-copy-free eliminated the stall; Wasm kept `realloc` because `dlmalloc` extends in place and avoids +0.5–1.1 MiB peak Wasm memory.
- **Native allocator switch ([PR #48](https://github.com/davidgtonge/wcol/pull/48), merged):** Switched native binaries to `mimalloc`.
- **Retain freed pages + `Slots::vacant` rebuild ([PR #57](https://github.com/davidgtonge/wcol/pull/57), closed):** Set mimalloc `purge_delay` to never (avoiding 4 KiB refaulting after `MADV_DONTNEED`) and added a tag-free `Slots::vacant` probe for index rebuilds. Cut Q32 page faults from 3.09M → 3.1K, `grow_reserve` −30%, `grow_slots` −47%, and `grow_reindex` −11%, but end-to-end arm64 wall time on Neoverse-N2 stayed flat (**×0.999** against main) while holding +3–8% more resident memory until exit and duplicating the probe sequence.

## Decision

Kept alloc+copy on native ([`35b4bbb4`](https://github.com/davidgtonge/wcol/commit/35b4bbb4)) and `mimalloc` ([PR #48](https://github.com/davidgtonge/wcol/pull/48)). Closed [PR #57](https://github.com/davidgtonge/wcol/pull/57) unmerged—micro-gains did not move wall time enough to justify duplicated probe code or higher RSS.
