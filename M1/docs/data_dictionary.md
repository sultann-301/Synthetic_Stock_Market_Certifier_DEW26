# Data dictionary: MarketSim Milestone 1

Every decision the pipeline makes, stated and justified, and every column of the two curated tables.
Each decision carries a tag:

- **Given:** written in the project brief or the Dataset Description; the section is cited.
- **Ours:** a choice the brief leaves to us; the reason is given.

## Policies

The five policies the brief asks for, plus the others the pipeline depends on. Each is filled in by the task that settles it.

### Null policy

### Time-convention policy (T10)

### Symbol-resolution policy (T11)

### Deduplication policy (T13)

### Reconciliation policy (T16)

### Rejection precedence (T13)

### Late bars (T10)

### Price adjustment (T14)

### Non-fatal quality flags (T15)

## Decisions by task

### T0: repository and environment

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T0-1 | The course pack is committed in `data/raw/` and never edited. `SHA256SUMS` records each file's checksum. | Ours | A clean clone must have the data to run. The largest file is 56 MB, under GitHub's 100 MB limit. Raw stays raw; everything else is rebuilt from it. |
| D-T0-2 | Git never converts line endings in `data/raw/` (`.gitattributes`: `-text`), and Parquet is binary. | Ours | Git on Windows rewrites text files to CRLF on checkout, which would change the raw CSV and JSON bytes and break the checksums. |
| D-T0-3 | Packages pinned: pandas 2.3.3, SQLAlchemy 2.0.54, psycopg 3.3.5, ipykernel 7.3.0 as in Lab 3; numpy 2.2.6 and pyarrow 19.0.1 inside the first profile's bounds (pandas < 3, pyarrow < 20). | Ours | pandas 3 changes some defaults. Pinning makes every laptop and the Docker image give the same numbers. |

## Tables

### canonical_bars (T15)

### rejects (T13, T15)
