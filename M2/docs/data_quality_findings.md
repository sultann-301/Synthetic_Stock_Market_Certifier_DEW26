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

No final rejection counts yet: reader routing starts in T3.

## T2 preliminary stream inspection

The contract test inspected all 1,814 entries without changing them: 1,787 bar objects pass
the raw shape check, 13 strings contain truncated JSON, 13 bar objects have `close: "N/A"`
instead of a number, and one object is the `EOS` end marker. The marker has its own contract.
These are structural counts, not final accept/reject totals: duplicates, symbol/run checks,
sessions and lateness still need the later pipeline stages. Reason assignment is deliberately
not implemented by T2. Evidence: `RecordTests.test_stream_shapes_and_known_broken_inputs` in
[test_contracts.py](../tests/test_contracts.py).
