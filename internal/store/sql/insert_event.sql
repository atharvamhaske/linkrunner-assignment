-- Idempotent ingest: a retried POST with the same id is a no-op (0 rows).
INSERT INTO events (id, user_id, body)
VALUES (?, ?, ?)
ON CONFLICT (id) DO NOTHING;
