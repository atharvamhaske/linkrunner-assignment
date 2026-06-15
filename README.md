# Linkrunner Take-Home: Durable Event Ingest + Ordered Forwarder

A Go service that ingests events over HTTP, persists them durably **before**
acking the producer, and forwards them to an unreliable downstream with
**at-least-once delivery** and **strict per-`user_id` ordering**.

## Demo

> **TODO:** record and embed your <30s Loom/YouTube link here.
> Suggested script: run `./scripts/demo.sh`, show a POST, the chaos log
> rejecting/accepting, and per-user ids landing in order.

## Quick start

```bash
go mod tidy                      # pulls modernc.org/sqlite (pure Go, no CGO)

# terminal 1: the flaky downstream
go run ./chaos/receiver.go --seed=42

# terminal 2: the service
go run . --addr :8080 --db events.db --downstream http://localhost:9000/events

# terminal 3: traffic
./scripts/send.sh                # or: N=50 ./scripts/send.sh
curl -s localhost:8080/healthz   # {"status":"ok","pending":N}
```

Or one command: `./scripts/demo.sh`. Tests: `go test ./... -v`.

## Architecture

```
producer ── POST /events ──> [validate] ──> [SQLite insert, fsync] ──> 202 ack
                                                  │
                                   (seq = arrival order, id UNIQUE)
                                                  │
                              dispatcher: SELECT pending ORDER BY seq
                                                  │ hash(user_id) % N
                          ┌──────────┬──────────┬──────────┐
                       shard 0    shard 1    ...      shard N-1     (FIFO chans,
                          │          │                   │           1 goroutine each)
                          └── POST downstream, retry w/ backoff ──> mark delivered
```

- **Ingest** (`POST /events`): validate → `INSERT ... ON CONFLICT(id) DO NOTHING`
  → ack. `202` = newly persisted, `200` = duplicate id (idempotent producer
  retries), `400` = invalid, `500` = persistence failed (producer must retry).
- **Forwarder**: a dispatcher reads `pending` rows in `seq` order and routes
  each to `hash(user_id) % shards`. Each shard is a single goroutine consuming
  a FIFO channel, retrying each event with capped exponential backoff + jitter
  until the downstream accepts it, then marking it `delivered`.
- **Shutdown** (SIGTERM/SIGINT): stop accepting → drain in-flight HTTP →
  cancel forwarder. Anything undelivered stays `pending` on disk and resumes
  on the next start. Recovery is just "start the dispatcher".

## Project layout

```text
main.go                  thin entrypoint: flags, wiring, graceful shutdown
chaos/receiver.go        provided chaos downstream (unchanged)
internal/event/          wire format + validation (no storage/transport deps)
internal/store/          SQLite durable queue; statements in store/sql/*.sql (go:embed)
internal/forwarder/      dispatcher, hash-sharded workers, retry/backoff
internal/server/         HTTP handlers only; decoupled via a Notifier interface
main_test.go             end-to-end tests across the internal packages
scripts/                 traffic generator + one-command demo
```

SQL lives in plain `.sql` files (embedded at compile time with `go:embed`), so
the schema and queries are reviewable without reading Go code, and the comments
on each statement explain why it is shaped the way it is.

## Decisions

### 1. Delivery guarantee and the exact failure window

**At-least-once**, end to end. Producer→service is safe because we ack only
after a `synchronous=FULL` SQLite commit. Service→downstream has two windows
where a duplicate (never a loss) occurs:

1. **Ambiguous outcome:** we POST, the downstream processes it, but the
   response is lost (the chaos receiver's timeout mode is exactly this). We
   can't distinguish "processed, response lost" from "never processed", so we
   retry → duplicate.
2. **Crash after success, before bookkeeping:** downstream returns 200, the
   process dies (`kill -9`) before `UPDATE status='delivered'` commits. On
   restart the row is still `pending` → re-sent → duplicate.

Both are inherent to at-least-once over HTTP without a transactional handshake.
Consumers must dedupe on `id` (which is why every event carries one).
Exactly-once would require the downstream to participate (idempotency keys it
honors, or 2PC) — not on offer here.

### 2. Per-`user_id` ordering, and its cost

Three mechanisms compose:

1. SQLite `AUTOINCREMENT seq` captures arrival order; per-user order is a
   subsequence of it.
2. The dispatcher reads `pending` rows in `seq` order, so events enter shard
   channels in order.
3. `user_id` always hashes to the same shard; each shard is **one** goroutine
   that won't start event N+1 until event N is delivered.

**Cost: head-of-line blocking within a shard.** One user stuck in a retry loop
stalls every other user on that shard (~1/N of all users). Max throughput is
roughly `shards / avg_downstream_latency` — with 8 shards and ~300ms effective
latency (retries included), ~25 events/s. It becomes the bottleneck the moment
per-shard arrival rate exceeds `1/avg_latency`. The fix (not built, see Q5) is
per-user queues with a bounded number of active users, which shrinks blocking
to exactly the affected user. I chose hash-sharding because it's ~40 lines,
trivially correct, and the ordering proof fits in three sentences.

### 3. Downstream down for 10 minutes? 10 hours?

**Same behavior, by design — only the backlog size differs.**

- **10 minutes:** workers back off to the 30s cap and keep probing. Ingestion
  is completely unaffected (decoupled via the DB queue); `pending` grows in
  SQLite. On recovery, the dispatcher drains the backlog in `seq` order. No
  intervention, no event loss, ordering intact.
- **10 hours:** mechanically identical. At, say, 100 events/s × 1KB, that's
  ~3.6M rows / ~4GB — well within SQLite's comfort zone. The real risks are
  operational, not correctness: disk filling up, and nobody noticing. What's
  missing is a backlog-age metric with alerting, and optionally backpressure
  (return 429 above a pending threshold) so the producer shares the pain.
  There's deliberately **no DLQ and no TTL**: the brief says events must
  eventually arrive, so dropping is not a policy I get to invent.

### 4. Where state lives; what `kill -9` does

All durable state is **one SQLite file** (WAL mode, `synchronous=FULL`). The
only other state — shard channels, the dispatcher's high-water mark, retry
timers — is in-memory and **fully reconstructible from the DB**.

On `kill -9`:

- **Acked events are safe**: the ack happens after the fsync'd commit, so
  WAL recovery restores every acknowledged event.
- **Events mid-forward stay `pending`** and are re-dispatched on restart, in
  `seq` order. Worst case is the duplicate window from Q1, never a loss.
- **A POST that hadn't been acked yet** may or may not have committed — but the
  producer never got a 2xx, so its contract is to retry, and `id UNIQUE` makes
  that retry idempotent.

Graceful shutdown (SIGTERM/SIGINT) is the polite version: drain HTTP so
in-flight POSTs persist and ack, stop workers, exit. Correctness never depends
on shutdown being graceful — that's the point of writing before acking.

### 5. What I didn't build, and what's next

Deliberately skipped:

- **Postgres** — a network hop, connection pool, and a container for a
  single-writer queue SQLite handles with one fsync'd file. Wrong
  complexity/benefit ratio at this scope.
- **Kafka/Redis** — this *is* a tiny single-node log with a consumer; importing
  a distributed one to avoid writing 150 lines is backwards (also: prompt says so).
- **BoltDB / hand-rolled WAL files** — BoltDB means hand-building the
  uniqueness check and ordered scan SQLite gives me declaratively; JSONL files
  mean writing compaction and crash-recovery code, the most bug-prone 20% for
  zero functional gain in 3 hours.
- **Per-user queues** — strictly better concurrency, meaningfully more state
  management (queue lifecycle, fairness, memory bounds). Sharding is the 80/20.
- **DLQ / retry caps** — conflicts with "events must eventually arrive".
- **Auth, rate limiting, TLS, config files, metrics endpoint** — scope.

**With one more day, in order:** (1) Prometheus metrics — backlog depth,
backlog *age*, delivery latency, retry counts — because an invisible 10-hour
outage is the actual production risk in Q3; (2) per-user queues to kill
head-of-line blocking; (3) batched inserts (group commit) to lift the ingest
ceiling, see Q6.

### 6. At 100x traffic, what breaks first?

In order of failure:

1. **The ingest write path.** One synchronous fsync per event on a single
   SQLite connection caps out around a few thousand inserts/s. At 100x this
   saturates first. First fix is software, not infra: batch concurrent inserts
   into one transaction (group commit) — roughly a 10x for one fsync per batch.
2. **Shard head-of-line blocking** (Q2): drain throughput is `shards/latency`,
   and adding shards only dilutes, not removes, the blocking. Fix: per-user
   dispatch with a bounded active-user set.
3. **Single-process ceiling.** Beyond one machine: ingest nodes behind an LB →
   a partitioned log (this is where Kafka earns its keep) keyed by `user_id`,
   so partition order *is* per-user order, with consumer groups forwarding.
   That's the same design as this service — `seq` becomes the partition offset,
   shards become partitions — which is exactly why I'm comfortable with the
   small version now.

Notably **not** first: SQLite read path (the dispatcher's indexed scan is
cheap) and the forwarder's HTTP client (connection pooling handles it).

## Dependencies

One: **`modernc.org/sqlite`** — pure-Go SQLite, no CGO. Buys durable fsync'd
writes, a UNIQUE constraint for dedupe, and ordered indexed scans for ~zero
operational cost, and keeps `go build` working everywhere (including
cross-compilation) without a C toolchain. Everything else is stdlib.

## Testing

`go test ./... -v` covers:

- **Validation**: malformed JSON / missing fields / bad timestamps → 400.
- **Durability + idempotent ingest**: same `id` twice → one row, 202 then 200.
- **Ordering under chaos**: 100 events across 5 users against a downstream that
  fails every 3rd request — asserts strict per-user order *and* exactly-once
  (exactly-once holds here because the injected failures are unambiguous 500s).
- **Crash recovery**: events persisted by a "previous process" are replayed in
  order by a fresh forwarder from the DB alone.
- **Shutdown safety**: with a downstream that always fails, cancellation leaves
  the event `pending` on disk — nothing lost, nothing falsely marked.

For manual chaos testing: `go run ./chaos/receiver.go --fail-rate=0.3 --seed=42`
then `N=50 ./scripts/send.sh`, and watch per-user order hold in the receiver log.
