<!-- The title is one plain sentence that says what changed, like the commit subjects in `git log`. -->

## What changed, and why

## Checks

- [ ] `npm run check` passes locally (or `npm run check:fast`, and I say below what I did not run).
- [ ] The change has tests: a test that failed before a fix, or tests of the new behaviour.
- [ ] The docs say what the code now does (`docs/sql.md` for SQL, for example).

## Speed

<!--
The `speed-gate` job compares counts of work and instructions with `scripts/speed-gate-baseline.json`.
If it fails and the change is meant to cost that, commit the measured baseline from the job's
`speed-gate` artifact in this PR and say why here. If it is not meant, the change needs fixing.
Timed benchmarks (`bench.yml`) run only on a PR with the `bench` label, which a maintainer sets:
ask for it here if the change touches a hot path.
-->

## AI assistance

<!--
AI-assisted changes are welcome. Say which tool, if any, wrote a real part of this, and confirm:
-->

- [ ] I understand every line of this change and have run it.
