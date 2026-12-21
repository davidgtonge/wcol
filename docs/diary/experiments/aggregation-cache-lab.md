# Set-associative aggregation cache (S3-FIFO / CLOCK / two-hit)

<!-- area: aggregation -->

> **Rejected** (lab closed unmerged) · [PR #32](https://github.com/davidgtonge/wcol/pull/32)

## Hypothesis

A cache-aware selective hash aggregation layer in the scanner—keeping hot keys in a fixed-capacity set-associative cache while forwarding cold rows raw—should cut L2/L3 misses and upstream traffic on skewed high-cardinality workloads.

## What was tried & results

- Built an isolated benchmark harness under `wcol-aggregate --features lab` ([PR #32](https://github.com/davidgtonge/wcol/pull/32)) implementing a 1–8 way set-associative aggregation cache with FIFO, rotating, and CLOCK replacement, optional two-hit admission via a 16-bit fingerprint filter, and exact oracle verification.
- Evicted groups emitted `States` frames; cold runs of ≥2 identical keys still folded to preserve WCOL's run optimisation.
- Interleaved wall-time and `perf stat` runs on x86-64 and arm64 runners over synthetic skew workloads and captured ClickBench row streams (500k and 2M samples) against WCOL's production adaptive combiner + reducer.
- Across replacement and admission policies, cache-lookup and eviction overhead outweighed the savings; no cache configuration outperformed the existing adaptive combiner.

## Decision

Closed [PR #32](https://github.com/davidgtonge/wcol/pull/32) unmerged with no production changes. Kept WCOL's byte-weighted adaptive combiner ([PR #37](https://github.com/davidgtonge/wcol/pull/37)).
