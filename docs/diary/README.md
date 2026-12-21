# Engineering diary

`decisions/` and `experiments/` hold concise engineering notes grouped by area (`aggregation`, `memory-spill`, `parquet-scan`, `planning-runtime`) via `<!-- area: <id> -->`:

- `decisions/` — architectural design records summarizing committed design choices, linking to full in-repo design docs and PRs.
- `experiments/` — architectural alternatives evaluated via lab PRs, closed drafts, microbenchmarks, and spikes, including approaches that were rejected.

Every note follows the same three-part structure:

1. **Hypothesis** — what we expected to improve and why
2. **What was tried & results** — the design or experiment, measurement setup, key numbers, and links to docs, PRs, or commits
3. **Decision** — `Adopted`, `Partial`, `Rejected`, or `Open`, and what shipped instead

Run `npm run sync:diary` to check whether any new GitHub lab/experiment PRs are not yet summarised here.
