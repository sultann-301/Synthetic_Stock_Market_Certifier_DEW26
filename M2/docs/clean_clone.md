# T26: clean-clone verification

## Final check, 25 November 2026: passed

From a fresh clone and an empty Docker project, `docker compose up --build` ran all fourteen workflow stages to exit 0,
the warehouse matched T24's run table by table, and the full test suite passed. Getting there took four attempts; each
failure is kept below with its cause and fix (decisions M2-T26-6 to M2-T26-9 in the
[data dictionary](data_dictionary.md#t26-clean-clone-and-full-suite-verification)). Structured evidence:
[t26_signoff.json](evidence/t26_signoff.json).

### Machine and method

- Windows 11, Docker Desktop with Compose 2.38.2 and the containerd image store, 7.7 GiB of memory for Docker;
  Git for Windows with its default `core.autocrlf=true`, the setting most Windows users have.
- Commit `a17e921` (the 25 November blocker fixes) cloned from GitHub into an empty folder, plus the three fixes this
  check found. The passing run used a fresh `git clone --no-local` of that state, so files were checked out exactly as
  for anyone cloning the fix commit. No `.env` file: every setting came from the defaults in `docker-compose.yml`.
- Docker started with no images, build cache, containers or volumes for M2 (only M1's database volume, untouched).
  Every image was downloaded and built from nothing in attempt 2. Attempt 4 reused those images with an empty
  database volume, a new Kafka container and no `M2/data`.

### Attempts

| # | What happened | Cause | Fix |
|---|---|---|---|
| 1 | `docker compose up --build` failed before any job: `image "docker.io/library/marketsim_m2-workbench:py3.11": already exists`. | `workbench` and `workflow` shared one build through a YAML anchor; on a Docker without the image, Compose built it twice in parallel and the second export collided. | M2-T26-6: only `workbench` builds; `workflow` reuses the image. |
| 2 | All images built from nothing. Stages 1–11 passed; Kafka answered `NOT_COORDINATOR` twice and the retry of M2-T26-4 waited 0.5 s and 1 s, then went on. Stage 12 stopped: `Saved regime score no longer matches regime.py; refusing to rescore`. | The Windows clone checked `regime.py` out with CRLF, so its SHA-256 differed from the recorded one (LF). | M2-T26-7: `M2/** text=auto eol=lf` in `.gitattributes`. |
| 3 | Stage 1 stopped: a PostgreSQL backend exited (code 2) while the batch read the bars back; the server recovered by itself. | Not reproduced. Docker was under memory pressure (batch process near 4 GB, `work_mem` 512 MB). | None (M2-T26-9); the 8 GB guidance stands. |
| 4 | `COMPLETE: all 14 workflow stages passed`, 23 min 12 s. | | |

### Results of attempt 4

| Check | Result |
|---|---|
| One command | All fourteen stages exit 0. Longest: storage benchmark 434 s, batch and warehouse 424 s, broken input 147 s, stream 120 s; the last eight stages (Spark, score and metrics) together 224 s. |
| Memory | Peak 6.4 GiB for the whole stack (workflow 4.8, Spark 2.0, PostgreSQL 1.5, Kafka 0.6), sampled every 5 s. |
| Warehouse | All fifteen tables of T24's [rerun comparison](evidence/workflow_rerun.json) have the same row count and fingerprint, including 4,242,126 minute bars, 35,865 rejects and 10,926 daily bars. |
| Analytics | 369 regime rows, 15 certification rows, 385 metric rows covering metrics 1 to 12. The recorded regime score was reused; all three fingerprints matched. |
| Stream | 1,813 messages received, 1,671 accepted, 142 rejected; the watermark mode found no late record and built 360 windows. |
| Git after the run | No change to code, documents or data outputs. Twelve generated evidence files were rewritten with new measurements only (timings, timestamps, Spark partition sizes and shuffle counts); every correctness column in them is unchanged. |
| Test suite | Each of the 26 test files in a fresh process, with `T12_KAFKA_TEST` to `T15_KAFKA_TEST` on: 210 tests, all pass, none skipped. The first pass had one error, in the rewritten T9 test (M2-T26-8); after the fix its file passed 8 of 8. |
| Notebooks | All five run top to bottom in the workbench after the tests (`jupyter nbconvert --execute`, written outside the repository): 118 of 118 code cells, no errors; 02 took 7 min 23 s, the others under 80 s each. The committed notebooks are unchanged. |
| Members | `git shortlog -sn -- M2/` at `a17e921`: Daniel 11, Mohamed Albahaey 9, sultann-301 8. |

### Still open

- The three [audit findings](deliverables.md#open-audit-findings--recorded-not-fixed-by-t25) recorded by T25 are
  unchanged; this check did not touch them.
- Only Windows with Docker Desktop was tested. The memory note above applies to a 7.7 GiB Docker; give it about 8 GB.

## First attempt, 23–24 November 2026: sign-off blocked

Executed 23–24 November 2026 (Cairo). Tested commit
`44f3f937a0151cb166502137e5a57b9182a9915d` (T25), which matched remote HEAD at the start.
**The verification was performed, but the project is not signed off:** the first clean start failed
and two tests still need correction. No production code or tests were changed during this task.

### Isolation and method

- A fresh `git clone --no-local` of the committed repository was made outside the working checkout.
  Remote HEAD was independently checked and matched the tested commit.
- The clone had a clean working tree, no generated M2 data and no local `.env`. All nine raw-file
  checksums matched. No M1 or implementation/test files changed during verification.
- Docker project `marketsim_t26_44f3f93` started with no containers or volumes. Its database was
  empty, and its generated files were built in the clone. Cached Docker images were reused;
  this was not a cache-free dependency-download test.
- The original services were stopped, without deleting their containers or data, to fit the
  machine's approximately 6 GB Docker allocation. Spark used the committed 1 GB default heap.
- Every committed `test_*.py` file was run, with T12/T13/T14/T15 live Kafka tests enabled.
  Each file ran in a fresh Python process to limit memory accumulation. Only the test Spark
  service was restarted before memory-heavy checks; the test database was not reset between files.

### Results

| Check | Result |
|---|---|
| Raw checksums | 9 of 9 match |
| Documentation links | 153 local targets/headings pass |
| Notebooks | All five parse; kernels were not rerun end to end |
| First one-command clean start | **Failed** at stream replay/consumers, after the first three workflow stages passed |
| Manual continuation from that stage | All eleven remaining stages passed, with unchanged code |
| Rebuilt results | Expected table counts and all twelve required metrics present |
| Full suite | **204 tests: 202 passed, 1 failure, 1 error, 0 skips**, across all 25 files |

After continuation: 4,242,126 minute facts (batch plus normal stream), 35,865 rejected records,
10,926 batch daily bars, 369 regime rows, 15 certification rows and 385 required-metric rows.
The continuation reused the recorded regime score without rescoring. These results do not turn
the initial failed clean start into a successful one-command run.

Evidence: [structured verification and test traces](evidence/t26_verification.json),
[initial startup failure](evidence/t26_startup_failure.txt).

### Blockers

#### T26-1: Kafka coordinator is not ready at the first offset request

The broker passed its health check, and the producer delivered the replay. The first consumer's
call to `consumer.committed(...)` then raised `NOT_COORDINATOR` and stopped the workflow.
Continuing the same stage later succeeded without changing code or clearing progress.

The [consumer](../marketsim_m2/stream/consumer.py) needs a bounded retry for transient coordinator
readiness errors, while still failing on permanent errors. Do not fix this by clearing offsets or
silently skipping the replay. After a fix, the cold-start test needs to be repeated from empty state.

#### T26-2: two T9 tests assume a batch-only database

In [test_idempotent_load.py](../tests/test_idempotent_load.py):

- `test_loading_twice_changes_nothing` expects 4,240,455 minute facts and 35,723 rejects after
  loading. The full workflow correctly retains another 1,671 stream bars and 142 stream rejects,
  so the actual totals are 4,242,126 and 35,865. The hardcoded batch-only count assertion fails.
- `test_the_batch_replaces_only_its_own_slice` tries to insert
  `RUN-2025A|INDEX|2025-07-01T13:30:00Z`, which already exists after streaming. PostgreSQL correctly
  refuses the duplicate primary key. Its later count assumptions also presume no pre-existing stream rows.

The fixtures and assertions should account for existing stream data while keeping the rollback,
repeat-load and preservation checks. These are test assumptions, not evidence that the batch loader
lost the stream rows. T9 was left unchanged, respecting the instruction not to modify T2–T11.

### Harness correction and remaining limits

An initial temporary runner used `python -c`. The installed Spark client mistook that entry point
for a doctest and looked for a local Spark installation. The six affected files were rerun through
a normal Python script with the M2 import path; all passed. The final counts above use those corrected
results, not the harness-induced failures. Project libraries and tests were not patched to bypass checks.

The three [earlier audit findings](deliverables.md#open-audit-findings--recorded-not-fixed-by-t25)
remain unresolved. No cold image download, other operating system, unbounded stream or full notebook
execution was tested. A fresh committed revision must be rechecked after the blockers are fixed.
The verification JSON records cleanup and restoration separately from the test outcome.

### Fixes, 25 November (not yet re-verified)

Both blockers were fixed in code after this report. No container was run for these fixes; the clean start must be
repeated before sign-off.

- **T26-1, the Kafka cold start (M2-T26-4).** Kafka creates `__consumer_offsets` on the first consumer-group request
  and answers `NOT_COORDINATOR` until it is loaded. The health check only proves that the broker answers, and Kafka has
  no volume, so every freshly created stack starts cold, not only a clean clone. The
  [consumer](../marketsim_m2/stream/consumer.py) now retries `consumer.committed(...)` and the transactional producer's
  `init_transactions(...)` on exactly three "not ready yet" codes (`NOT_COORDINATOR`, `COORDINATOR_LOAD_IN_PROGRESS`,
  `COORDINATOR_NOT_AVAILABLE`), with pauses of 0.5 s doubling to 8 s, for at most 60 s. Any other error, a fatal error or
  the deadline still stops the run, and offsets are never reset or skipped. Six tests in
  [`tests/test_kafka_readiness.py`](../tests/test_kafka_readiness.py) check this with Kafka's own error objects and a fake
  clock, with no broker: recovery after "not ready" answers, an immediate stop on other errors, and the 60 s bound.
- **T26-2, the two T9 tests (M2-T26-5).** [`test_idempotent_load.py`](../tests/test_idempotent_load.py) now:
  - counts the batch's own slice of each fact (`load.FACT_SLICES`) instead of whole tables;
  - measures the stream rows already in the warehouse;
  - plants its stream bar and reject on keys the real stream cannot have (15:59 on 1 July, source row 999,999),
    checking first that they are free.

  It also checks that every earlier stream bar survives the batch load.

**Checked so far, without containers:** 21 tests pass in 3.7 s (the retry tests, T13's cleaning and delivery tests,
T24's workflow tests, and T9's checks that need no database). Static checks confirm that the planted keys cannot collide
(the stream's bars run from 10:00 to 10:30, and its elements stop at 1,814).

**Still to run for sign-off:**
- the two rewritten T9 tests against PostgreSQL after the full workflow;
- the one-command clean start from an empty state, which needs about 8 GB of memory for Docker.

