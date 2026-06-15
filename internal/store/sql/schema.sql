-- Durable event queue.
--
-- seq:  global arrival order (AUTOINCREMENT); per-user order is a subsequence
--       of it, which is what the forwarder's ordering guarantee builds on.
-- id:   producer-supplied; UNIQUE makes retried POSTs idempotent.
-- body: canonical JSON of the validated event, forwarded verbatim.
CREATE TABLE IF NOT EXISTS events (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    id         TEXT    NOT NULL UNIQUE,
    user_id    TEXT    NOT NULL,
    body       TEXT    NOT NULL,
    status     TEXT    NOT NULL DEFAULT 'pending',
    created_at TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

-- Covers the dispatcher's hot query: pending rows past a high-water mark.
CREATE INDEX IF NOT EXISTS idx_events_status_seq ON events (status, seq);
