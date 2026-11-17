# Data-quality findings: MarketSim Milestone 2

The problems Milestone 2 finds that Milestone 1 did not cover: what the contracts catch at each door
(T3, T4), and the live stream, `stream_bars.json` (T12 to T15). The findings on the batch files are
in [M1's findings](../../M1/docs/data_quality_findings.md) and are not repeated here.

## Format

The same four parts as M1, so the two documents read alike. Every finding has an ID (letters for its
file or step, then a number) and:

- **Evidence:** what was found, with counts.
- **Detected by:** the check that found it, and the notebook section or test it lives in.
- **Decision:** what the pipeline does about it: a reject reason from DD §4 (`ENUM`), a non-fatal flag
  (`flag:NAME`), or why the data is kept as it is.
- **Rows affected:** the final count, after deduplication and the §4 order give each rejected row one
  reason.

## Index

| ID | Problem | Decision | Rows affected (final) |
|---|---|---|---|

No findings yet: the first come from the door checks in T3.
