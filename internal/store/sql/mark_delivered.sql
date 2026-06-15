-- Recorded after a 2xx from the downstream. If the process dies between the
-- 2xx and this UPDATE committing, the event is re-sent on restart — that gap
-- is the at-least-once duplicate window (README Decisions Q1).
UPDATE events
SET status = 'delivered'
WHERE seq = ?;
