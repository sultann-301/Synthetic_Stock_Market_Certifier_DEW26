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
