-- Undelivered events past the dispatcher's high-water mark, oldest first.
-- ORDER BY seq is load-bearing: it is what feeds shard channels in arrival
-- order, which per-user ordering depends on.
SELECT seq, id, user_id, body
FROM events
WHERE status = 'pending'
  AND seq > ?
ORDER BY seq
LIMIT ?;
