# Per-key aggregation cost: runs-based combiner updates & lean key loop

<!-- area: aggregation -->

> **Adopted** (`runs` merged; `lean` left in lab) · [PR #80](https://github.com/davidgtonge/wcol/pull/80) · [PR #89](https://github.com/davidgtonge/wcol/pull/89) · [`839b0b2b`](https://github.com/davidgtonge/wcol/commit/839b0b2b)

## Hypothesis

After batched key probing ([`839b0b2b`](https://github.com/davidgtonge/wcol/commit/839b0b2b)), per-key aggregation still paid twice: scans expanded `(group, head)` runs into a per-row `groups: Vec<u32>` array only for `Columns::update` to re-scan it for runs, and key probing carried per-row bounds checks. Passing runs + selection bits directly and unrolling key probes should cut CPU across almost every grouped query.

## What was tried & results

- **Lab ([PR #80](https://github.com/davidgtonge/wcol/pull/80)):** Isolated two env-gated knobs on full hits (same-runner interleaved on EPYC 9V45, Xeon 6975P-C, Neoverse-N2):
  - `WCOL_LAB_GROUP=lean` (16-key unrolled slice probe without redundant room checks): geomean 0.967–0.975× (find-or-insert 124–158 → 106–131 instructions/key).
  - `WCOL_LAB_UPDATE=runs` (pass scan runs + selection bitmask directly; popcount for `COUNT(*)`): geomean **0.915–0.930×** alone; **0.905–0.912×** combined (`COUNT(*)` 95–250 → ~33 instructions/run).
- **Production PR ([PR #89](https://github.com/davidgtonge/wcol/pull/89), merged [`b332d902`](https://github.com/davidgtonge/wcol/commit/b332d902)):** Shipped `Combiner::update(agg::Runs)` at **+1 net production line**, deleting `Keyed::groups` (−128 KiB per 32k-row scan). Same-runner full-hits geomean: **0.912× arm64 / 0.914× x86** (Q7 −38–45%, Q15 −17%, Q35 −15–17%, Q9 −8–9%). Full 43-query arm64 CI bench geomean: 0.944×.

## Decision

Merged `runs` in [PR #89](https://github.com/davidgtonge/wcol/pull/89). Left `lean_keys` in lab [PR #80](https://github.com/davidgtonge/wcol/pull/80) as an optional smaller follow-up.
