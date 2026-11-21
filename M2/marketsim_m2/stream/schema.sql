-- Recovery journal kept outside dw so the graded warehouse model stays unchanged.
CREATE SCHEMA IF NOT EXISTS stream;
CREATE TABLE IF NOT EXISTS stream.completed_session (
    session_id text PRIMARY KEY,
    input_hash text NOT NULL,
    results jsonb NOT NULL,
    saved_at timestamptz NOT NULL DEFAULT now()
);
