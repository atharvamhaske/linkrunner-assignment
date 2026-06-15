-- Backlog size; served on GET /healthz.
SELECT COUNT(*)
FROM events
WHERE status = 'pending';
