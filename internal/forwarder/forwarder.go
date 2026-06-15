// Package forwarder delivers persisted events to the downstream with
// at-least-once semantics and strict per-user_id ordering.
//
// Ordering invariant: a user_id always hashes to the same shard, each shard is
// a single goroutine consuming a FIFO channel fed in seq order, and a shard
// never starts event N+1 for a user before event N succeeded.
package forwarder

import (
	"bytes"
	"context"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"linkrunner-ingest/internal/store"
)

// Config tunes the forwarder. Zero values get sane defaults via New.
type Config struct {
	Downstream     string        // downstream URL, e.g. http://localhost:9000/events
	Shards         int           // worker count; user_id is hashed onto a shard
	BatchSize      int           // rows fetched per dispatch query
	RequestTimeout time.Duration // per-attempt HTTP timeout (defeats the chaos 'timeout' mode)
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	PollInterval   time.Duration // fallback poll when no notifications arrive
}

func (c *Config) applyDefaults() {
	if c.Shards <= 0 {
		c.Shards = 8
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 256
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 10 * time.Second
	}
	if c.InitialBackoff <= 0 {
		c.InitialBackoff = 200 * time.Millisecond
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 30 * time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 500 * time.Millisecond
	}
}

// Forwarder reads pending events from the store in seq order and delivers
// them downstream via hash-sharded, single-goroutine workers.
type Forwarder struct {
	store  *store.Store
	cfg    Config
	client *http.Client
	shards []chan store.StoredEvent
	notify chan struct{}
}

func New(st *store.Store, cfg Config) *Forwarder {
	cfg.applyDefaults()
	f := &Forwarder{
		store:  st,
		cfg:    cfg,
		client: &http.Client{}, // per-attempt timeout comes from the request context
		shards: make([]chan store.StoredEvent, cfg.Shards),
		notify: make(chan struct{}, 1),
	}
	for i := range f.shards {
		f.shards[i] = make(chan store.StoredEvent, 64)
	}
	return f
}

// Notify wakes the dispatcher after a new event is persisted. Non-blocking;
// a single buffered slot coalesces bursts.
func (f *Forwarder) Notify() {
	select {
	case f.notify <- struct{}{}:
	default:
	}
}

// Run blocks until ctx is cancelled and all workers have drained their current
// attempt. Undelivered events stay 'pending' in SQLite and are re-dispatched on
// the next start (recovery is just "start the dispatcher").
func (f *Forwarder) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := range f.shards {
		wg.Add(1)
		go func(ch <-chan store.StoredEvent) {
			defer wg.Done()
			f.worker(ctx, ch)
		}(f.shards[i])
	}
	f.dispatch(ctx)
	wg.Wait()
}

func (f *Forwarder) dispatch(ctx context.Context) {
	// lastSeq tracks the high-water mark of dispatched (not necessarily
	// delivered) events, so in-flight events are never re-read while running.
	// It resets to 0 on restart, which is how crash recovery happens for free.
	var lastSeq int64
	for {
		batch, err := f.store.PendingAfter(ctx, lastSeq, f.cfg.BatchSize)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("dispatch: query pending: %v", err)
			batch = nil
		}
		for _, ev := range batch {
			select {
			case f.shards[shardFor(ev.UserID, len(f.shards))] <- ev:
				lastSeq = ev.Seq
			case <-ctx.Done():
				return
			}
		}
		if len(batch) > 0 {
			continue // keep draining while there is backlog
		}
		select {
		case <-f.notify:
		case <-time.After(f.cfg.PollInterval):
		case <-ctx.Done():
			return
		}
	}
}

func (f *Forwarder) worker(ctx context.Context, ch <-chan store.StoredEvent) {
	for {
		select {
		case ev := <-ch:
			if f.deliver(ctx, ev) {
				// Use Background here: if shutdown raced the successful send,
				// we still want the mark to land, otherwise the event would be
				// re-sent on restart (a needless duplicate).
				if err := f.store.MarkDelivered(context.Background(), ev.Seq); err != nil {
					// Row stays 'pending' but is past the dispatcher's high-water
					// mark, so it is only re-sent after a restart. Loud log on
					// purpose; this should never happen on a healthy disk.
					log.Printf("CRITICAL: mark delivered seq=%d id=%s: %v", ev.Seq, ev.ID, err)
				}
			}
		case <-ctx.Done():
			return
		}
	}
}

// deliver retries until the downstream accepts the event or ctx is cancelled.
// Infinite retries are deliberate: the mandate is at-least-once, so giving up
// is not an option; backoff caps the pressure we put on a struggling peer.
func (f *Forwarder) deliver(ctx context.Context, ev store.StoredEvent) bool {
	backoff := f.cfg.InitialBackoff
	for attempt := 1; ; attempt++ {
		reqCtx, cancel := context.WithTimeout(ctx, f.cfg.RequestTimeout)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, f.cfg.Downstream, bytes.NewReader(ev.Body))
		if err != nil {
			cancel()
			log.Printf("deliver id=%s: build request: %v", ev.ID, err)
			return false
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := f.client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				cancel()
				return true
			}
			err = fmt.Errorf("downstream returned %d", resp.StatusCode)
		}
		cancel()

		if ctx.Err() != nil {
			return false // shutting down; event stays 'pending' in the DB
		}

		sleep := backoff + time.Duration(rand.Int63n(int64(backoff/2)+1)) // jitter
		log.Printf("deliver id=%s attempt=%d failed (%v); retrying in %s", ev.ID, attempt, err, sleep)
		select {
		case <-time.After(sleep):
		case <-ctx.Done():
			return false
		}
		backoff = min(backoff*2, f.cfg.MaxBackoff)
	}
}

func shardFor(userID string, n int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(userID))
	return int(h.Sum32() % uint32(n))
}
