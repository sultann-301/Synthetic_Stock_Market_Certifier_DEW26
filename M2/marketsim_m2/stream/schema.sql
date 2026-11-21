-- Recovery journal kept outside dw so the graded warehouse model stays unchanged.
CREATE SCHEMA IF NOT EXISTS stream;
CREATE TABLE IF NOT EXISTS stream.completed_session (
    session_id text PRIMARY KEY,
    input_hash text NOT NULL,
    results jsonb NOT NULL,
    saved_at timestamptz NOT NULL DEFAULT now()
);

-- Optional bonus results remain separate from T13's baseline facts.
CREATE TABLE IF NOT EXISTS stream.watermarked_record (
    source_file text NOT NULL,
    source_row bigint NOT NULL,
    kind text NOT NULL CHECK (kind IN ('accepted', 'rejected')),
    reason dw.reject_reason,
    record jsonb NOT NULL,
    PRIMARY KEY (source_file, source_row),
    CHECK ((kind = 'rejected') = (reason IS NOT NULL))
);
CREATE TABLE IF NOT EXISTS stream.window_5m (
    run_id text NOT NULL,
    security_id text NOT NULL,
    window_start timestamptz NOT NULL,
    record jsonb NOT NULL,
    PRIMARY KEY (run_id, security_id, window_start)
);
