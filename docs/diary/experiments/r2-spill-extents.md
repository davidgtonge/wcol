# Partitioned spill extents vs per-block multipart runs on R2

<!-- area: memory-spill -->

> **Open** (prototype measured on Cloudflare; an unpublished lab)

## Hypothesis

When Cloudflare Durable Object node reducers spill to R2, flushing individual blocks via 5 MiB multipart part buffers generates thousands of small `PUT`/`GET` requests. Pooling spilled blocks per partition and flushing the largest partition as a single contiguous extent should slash R2 request counts and wall time.

## What was tried & results

- Built an extents prototype (unpublished): replaced per-run multipart uploads and the 5 MiB part buffer with a per-partition block pool flushed as whole extents (`put` extent / `read` extent), giving Workers +5 MiB of pool memory at the same `bytes_for` budget, with write-behind puts on native and Workers.
- **Hosted Cloudflare A/B on full hits** (`REDUCERS=node`, 128 DO reducers spilling to R2):
  - **Q13:** 12.3 s → 7.1 s (**−42%**), PUTs 43 → 0, GETs 546 → 0 (36.8 MiB → 0).
  - **Q16:** 17.9 s → 6.9 s (**−62%**), PUTs 109 → 0, GETs 1,654 → 0 (82.6 MiB → 0).
  - **Q32:** 25.5 s → 17.4 s (**−32%**), GETs 7,175 → 254 (−96%), bytes 869 → 251 MiB (−71%).
  - **Q33:** 46.7 s → 18.3 s (**−61%**), GETs 17,438 → 1,455 (−92%), bytes 2,746 → 2,114 MiB (−23%).
- Note: under default `auto` routing on Cloudflare, queries whose estimated group state exceeds the 2 GiB DO pool route to container reducers (local disk spill), so extents specifically benefit DO-hosted spilling.

## Decision

Proven 32–62% faster on R2-spilling DO reducers; kept as an unpublished lab for landing once spill-path changes on `main` stabilise.
