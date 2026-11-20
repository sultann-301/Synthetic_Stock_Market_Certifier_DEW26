-- T5: events.json, flattened in DuckDB. One row per corporate event (Dataset Description §3.7).
-- M1's rules (M1 T6), now in SQL; marketsim_m2/flatten runs it.
--
-- The file is one object, {"exchange": ..., "events": [...]}: the events list becomes rows, and the
-- details object becomes one column per event type. The time stays text first (decision M2-T5-3) so
-- both its UTC instant and the local date written in it can be taken from it.

WITH file AS (
    SELECT CAST(content AS JSON) AS doc FROM read_text('{raw_dir}/events.json')
),

-- Lists become rows. The grain changes from one file to one event; the file's "exchange" label is not
-- carried onto the rows, so nothing of the file's is repeated 62 times (the grain trap of Lab 6).
-- source_index is the event's 0-based position in the list, as in M1's rejects table.
events AS (
    SELECT generate_subscripts(events, 1) - 1 AS source_index, unnest(events) AS event
    FROM (SELECT from_json(doc -> '$.events', '[{
        "event_id": "VARCHAR", "type": "VARCHAR", "security": {"ticker": "VARCHAR"}, "time": "VARCHAR",
        "details": {"session": "VARCHAR", "ratio": "VARCHAR", "duration_minutes": "BIGINT"}
    }]') AS events FROM file)
),

-- M1's rules that stop the flattening when broken: a known type, an event_id that never repeats, and
-- each type's own detail present on its events only.
guarded AS (
    SELECT *
    FROM events
    WHERE CASE
        WHEN event.type NOT IN ('earnings', 'split', 'halt')
            THEN error('unknown event type ' || coalesce(event.type, 'null') || ' at position ' || source_index)
        WHEN (SELECT count(*) - count(DISTINCT event.event_id) FROM events) > 0
            THEN error('an event_id repeats')
        WHEN (event.type = 'earnings') <> (event.details."session" IS NOT NULL)
          OR (event.type = 'split') <> (event.details.ratio IS NOT NULL)
          OR (event.type = 'halt') <> (event.details.duration_minutes IS NOT NULL)
            THEN error('event ' || event.event_id || ' has the details of another type')
        ELSE true
    END
)

SELECT
    event.event_id,
    source_index,
    event.type,
    upper(trim(event.security.ticker))              AS ticker_as_traded,   -- M1: one spelling per ticker
    event.time                                      AS time_raw,
    event.time::TIMESTAMPTZ                         AS event_time_utc,     -- converted with its own offset
    left(event.time, 10)::DATE                      AS event_date,         -- the local date written in it
    event.details."session"                         AS earnings_session,
    -- "2:1" means 2 new shares for each old share: the ratio as a number, 2.0.
    split_part(event.details.ratio, ':', 1)::BIGINT / split_part(event.details.ratio, ':', 2)::BIGINT AS split_ratio,
    event.details.duration_minutes                  AS halt_minutes
FROM guarded
ORDER BY source_index
