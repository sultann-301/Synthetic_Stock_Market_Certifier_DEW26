# Streaming: T12 producer and T13 consumer

T12 publishes the supplied July session. T13 consumes one complete replay, reuses M1's cleaning,
then writes accepted bars to `dw.fact_bar_1m` and rejected inputs to `dw.fact_rejected_record`.
The matching Kafka outputs are `marketsim.bars.curated` and `marketsim.bars.rejected`.

## Run

Start the stack and load the T8 catalogue/dimensions first. From M2:

```sh
docker compose exec workbench python -m marketsim_m2.stream.producer
docker compose exec workbench python -m marketsim_m2.stream.consumer
```

If T12 already sent a replay, run only the consumer. Group `marketsim-t13` remembers its progress.
One invocation consumes one replay; rerunning without another replay reports no new replay after
30 seconds. The sender appends another replay when rerun. Its original source-row identities keep
the database facts unchanged on an identical replay; each separate replay still publishes Kafka
outputs. Use `bar_id`, or `(source_file, source_row)` for rejects, when deduplicating across replays.

## Cleaning and completion

The consumer pauses a partition at its end marker and waits for matching markers on all three
partitions. It buffers at most 10,000 data messages. An incomplete replay, malformed transport
header or exceeded limit stops without committing progress. This is a finite-session implementation:
results become available after the whole supplied session arrives, not minute by minute. A continuous
unbounded feed would need a different finalization policy; T15's optional windows are separate.

Buffering preserves M1's rule: keep the earliest `received_at`, even if that copy is invalid or
arrives later in Kafka. Input order across partitions cannot decide that rule. Shape failures use
T3's existing reason selection; readable records use M1's timestamp, symbol, session, price,
duplicate and split rules, in M1's order. Each rejected record retains its exact original text,
source position and one reason. The 13 broken JSON messages remain broken text in quarantine.
The synthetic INDEX's lookup coverage extends through the supplied calendar (including July 1);
M1's batch-only INDEX interval and all M1 files remain unchanged. Late bars are flagged, not
watermark-rejected. Malformed receipt timestamps are explicitly rejected on the M2 side.

## Failure and restart behavior

1. All data and all three end markers are collected without committing input offsets.
2. A database transaction upserts the two fact tables and saves the exact output records in
   `stream.completed_session`. A failure rolls back all three writes. Existing batch bars cannot
   be overwritten by a stream bar.
3. A Kafka transaction publishes both output topics and commits the three input offsets together.
   Downstream readers must set `isolation.level=read_committed` to exclude aborted transactions.
4. If the process stops between steps 2 and 3, Kafka replays the input. The journal identifies the
   same topic/group/end offsets, checks the input fingerprint and republishes the saved results.
   It does not recalculate them or insert another set of facts.

A database advisory lock allows one T13 process at a time; it is released on exit or connection
loss. This is deliberately a single-consumer local replay, not a consumer cluster. PostgreSQL and
Kafka are not one distributed transaction: the database can temporarily contain results before
Kafka publication, but restart completes publication without losing input progress. Do not delete
Kafka topics or reset offsets under an existing group; reused offsets with different contents halt.
The journal is persistent recovery state, not a temporary file to clear between retries.

## Checks

```sh
docker compose exec -e T13_KAFKA_TEST=1 workbench python -m unittest discover -s tests -p test_consumer.py -v
```

The live test uses its own raw/output topics and group, then deletes them. It writes the intended
stream facts into the real local M2 warehouse, so T8's dimensions must already exist. It checks a
mid-write database failure, interruption after the database commit, recovery using saved results,
output counts and committed input offsets. It does not reload the batch or test T14's late start.

## T14: start the consumer after production finishes

The isolated test sends and confirms the whole replay before creating a fresh consumer group.
It then checks that Kafka still holds 1,816 messages (1,813 data plus three end markers), and
that the group has no saved offsets. T13 explicitly starts each partition at its beginning when
there is no saved offset; it does not depend on Kafka's default offset-reset setting.

The late consumer reads all 1,813 data records: 1,671 accepted and 142 rejected. Its saved next
positions equal the retained end positions on all three partitions. The test reads both output
topics with `read_committed`, proving every source row occurs exactly once across the two outputs.
Restarting the same group finds no new replay, leaves warehouse checksums unchanged, adds no
Kafka outputs and leaves its saved offsets unchanged.

```sh
docker compose exec -e T14_KAFKA_TEST=1 -e T14_EVIDENCE=docs/evidence/late_start.json workbench python -m unittest discover -s tests -p test_late_start.py -v
```

The test removes only its temporary topics, group and recovery-journal entry. It uses the existing
T13 consumer and writes the same intended stream facts; it does not reset the real consumer group
or modify batch facts. T8's catalogue/dimensions must exist. Without `T14_KAFKA_TEST=1`, the live
test is skipped explicitly. The saved [evidence](evidence/late_start.json) is written only after all
assertions and cleanup succeed.

Starting a consumer late is not the same as a late market event. Kafka retains messages even when
no consumer is running, subject to its retention limits. This experiment proves delayed consumption
while the data remains retained; it does not prove recovery after retention expiry or broker data
loss. Starting a fresh group at the end would skip the already-published messages; this consumer
explicitly starts at the beginning. No producer/consumer code changes were needed for T14.

## T15: optional watermark and five-minute windows

Run a fresh optional group over the retained replay:

```sh
docker compose exec workbench python -m marketsim_m2.stream.consumer --watermark
docker compose exec -e T15_KAFKA_TEST=1 -e T15_EVIDENCE=docs/evidence/watermark.json workbench python -m unittest discover -s tests -p test_windows.py -v
```

`marketsim-t15` has its own saved progress. The default T13 command and warehouse facts keep their
original behavior. Run consumer commands and live tests sequentially: the shared advisory lock
intentionally permits only one active consumer.

For each `(run_id, ticker)`, the moving cutoff is the largest valid event minute seen so far,
minus 60 seconds. An event strictly older than that cutoff is marked late; exactly at the cutoff
is allowed. The clock advances only for records passing the existing shape, timestamp, symbol,
run, session and value checks. State is keyed by run/ticker so different partition read schedules
cannot change results. This is our keyed watermark policy, not Spark's global watermark behavior.
Arrival decisions happen in `collect`, not after sorting the replay by source position. A replay
restart reconstructs the same keyed state from uncommitted input; the recovery journal preserves
already-saved results. The state resets at the next finite session.

M1's earlier-priority reasons still win. A duplicate that is also late remains DUPLICATE_BAR; only
an otherwise accepted bar becomes LATE_BEYOND_WATERMARK. Every rejected record keeps one enum
reason and its original payload. The pre-existing LATE quality flag measures receipt delay;
watermark rejection measures event-time progress and is a different check.

The accepted curated branch feeds non-overlapping UTC five-minute windows, grouped by run and
security: start inclusive, end exclusive. Each summary contains first open, maximum high,
minimum low, last close, total volume and number of bars. Rejected and missing bars contribute
nothing; there is no filling. Since this consumer finalizes duplicate choices at EOS, summaries
are published at session completion. It does not incrementally close windows on an endless feed.

Optional Kafka outputs:

- `marketsim.bars.watermarked`: accepted bars after the cutoff.
- `marketsim.bars.watermark-rejected`: all optional-mode rejects, including existing reasons.
- `marketsim.bars.windows-5m`: the five-minute summaries.

Read these with `isolation.level=read_committed`. All outputs and input offsets share the Kafka
transaction. Database snapshots `stream.watermarked_record` and `stream.window_5m` hold the latest
optional replay, replaced together with the saved recovery results in one transaction. Baseline
`dw` facts are untouched. The journal includes a watermark-mode version in its identity so its
saved results cannot be confused with baseline results.

The live demonstration reorders four unchanged ASTR source records: 09:30, 09:34, 09:35, then
09:31. The last one is rejected as LATE_BEYOND_WATERMARK. The two window volumes are 15,464 and
5,130, independently calculated from the three accepted source records. The test also interrupts
after the optional database commit and verifies successful recovery from the saved results.
It restores the pre-test optional snapshots and removes its temporary topics/group. See
[watermark.json](evidence/watermark.json). The original raw pack is never edited.
