// End-to-end tests exercising the internal packages together: ingest API,
// durable store, and the ordered forwarder against flaky downstreams.
package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"linkrunner-ingest/internal/event"
	"linkrunner-ingest/internal/forwarder"
	"linkrunner-ingest/internal/server"
	"linkrunner-ingest/internal/store"
)

func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func testForwarderCfg(downstream string) forwarder.Config {
	return forwarder.Config{
		Downstream:     downstream,
		Shards:         4,
		BatchSize:      64,
		RequestTimeout: 2 * time.Second,
		InitialBackoff: 5 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
		PollInterval:   20 * time.Millisecond,
	}
}

func waitDrained(t *testing.T, st *store.Store, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		n, err := st.CountPending(context.Background())
		if err != nil {
			t.Fatalf("count pending: %v", err)
		}
		if n == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	n, _ := st.CountPending(context.Background())
	t.Fatalf("events not drained within %s (%d still pending)", timeout, n)
}

// recordingDownstream records delivery order per user and can inject failures.
type recordingDownstream struct {
	mu        sync.Mutex
	calls     int
	failEvery int // every Nth call returns 500; 0 = never fail
	perUser   map[string][]string
	seen      map[string]int
}

func newRecordingDownstream(failEvery int) *recordingDownstream {
	return &recordingDownstream{
		failEvery: failEvery,
		perUser:   map[string][]string{},
		seen:      map[string]int{},
	}
}

func (rd *recordingDownstream) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var ev event.Event
		if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		rd.mu.Lock()
		defer rd.mu.Unlock()
		rd.calls++
		if rd.failEvery > 0 && rd.calls%rd.failEvery == 0 {
			http.Error(w, "injected failure", http.StatusInternalServerError)
			return
		}
		rd.perUser[ev.UserID] = append(rd.perUser[ev.UserID], ev.ID)
		rd.seen[ev.ID]++
		w.WriteHeader(http.StatusOK)
	}
}

func postEvent(t *testing.T, url string, ev event.Event) *http.Response {
	t.Helper()
	body, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	resp, err := http.Post(url+"/events", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func validEvent(id, user string) event.Event {
	return event.Event{
		ID:        id,
		UserID:    user,
		EventType: "install",
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Payload:   json.RawMessage(`{"k":"v"}`),
	}
}

func TestValidationRejectsBadEvents(t *testing.T) {
	st := newTestStore(t)
	fwd := forwarder.New(st, testForwarderCfg("http://unused.invalid"))
	srv := httptest.NewServer(server.New(st, fwd))
	defer srv.Close()

	cases := []struct {
		name string
		body string
	}{
		{"not json", `{{`},
		{"missing id", `{"user_id":"u1","event_type":"x","timestamp":"2026-01-01T00:00:00Z"}`},
		{"missing user_id", `{"id":"e1","event_type":"x","timestamp":"2026-01-01T00:00:00Z"}`},
		{"missing event_type", `{"id":"e1","user_id":"u1","timestamp":"2026-01-01T00:00:00Z"}`},
		{"bad timestamp", `{"id":"e1","user_id":"u1","event_type":"x","timestamp":"yesterday"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := http.Post(srv.URL+"/events", "application/json", bytes.NewReader([]byte(tc.body)))
			if err != nil {
				t.Fatalf("post: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("want 400, got %d", resp.StatusCode)
			}
		})
	}
}

func TestIngestIsDurableAndIdempotent(t *testing.T) {
	st := newTestStore(t)
	fwd := forwarder.New(st, testForwarderCfg("http://unused.invalid"))
	srv := httptest.NewServer(server.New(st, fwd))
	defer srv.Close()

	ev := validEvent("evt-1", "u1")

	if resp := postEvent(t, srv.URL, ev); resp.StatusCode != http.StatusAccepted {
		t.Fatalf("first post: want 202, got %d", resp.StatusCode)
	}
	// Producer retry with the same id must not create a second row.
	if resp := postEvent(t, srv.URL, ev); resp.StatusCode != http.StatusOK {
		t.Fatalf("duplicate post: want 200, got %d", resp.StatusCode)
	}

	n, err := st.CountPending(context.Background())
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Fatalf("want exactly 1 pending row, got %d", n)
	}
}

func TestPerUserOrderingWithFlakyDownstream(t *testing.T) {
	rd := newRecordingDownstream(3) // every 3rd request fails with 500
	ds := httptest.NewServer(rd.handler())
	defer ds.Close()

	st := newTestStore(t)
	fwd := forwarder.New(st, testForwarderCfg(ds.URL))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); fwd.Run(ctx) }()

	srv := httptest.NewServer(server.New(st, fwd))
	defer srv.Close()

	const perUser = 20
	users := []string{"alice", "bob", "carol", "dave", "erin"}
	want := map[string][]string{}
	for i := 0; i < perUser; i++ {
		for _, u := range users {
			id := fmt.Sprintf("evt-%s-%03d", u, i)
			if resp := postEvent(t, srv.URL, validEvent(id, u)); resp.StatusCode != http.StatusAccepted {
				t.Fatalf("post %s: want 202, got %d", id, resp.StatusCode)
			}
			want[u] = append(want[u], id)
		}
	}

	waitDrained(t, st, 15*time.Second)
	cancel()
	<-done

	rd.mu.Lock()
	defer rd.mu.Unlock()
	for _, u := range users {
		got := rd.perUser[u]
		if len(got) != perUser {
			t.Fatalf("user %s: want %d events, got %d", u, perUser, len(got))
		}
		for i := range got {
			if got[i] != want[u][i] {
				t.Fatalf("user %s: order violated at index %d: want %s, got %s", u, i, want[u][i], got[i])
			}
		}
	}
	// With 500s only (no ambiguous timeouts), delivery should be exactly-once.
	for id, n := range rd.seen {
		if n != 1 {
			t.Fatalf("event %s delivered %d times, want 1", id, n)
		}
	}
}

func TestRecoveryReplaysPendingEventsInOrder(t *testing.T) {
	// Simulates a restart: events were persisted by a "previous process" and a
	// fresh forwarder must pick them up from the DB alone.
	st := newTestStore(t)
	for i := 0; i < 10; i++ {
		if _, err := st.Insert(context.Background(), validEvent(fmt.Sprintf("evt-%03d", i), "u1")); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	rd := newRecordingDownstream(0)
	ds := httptest.NewServer(rd.handler())
	defer ds.Close()

	fwd := forwarder.New(st, testForwarderCfg(ds.URL))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); fwd.Run(ctx) }()

	waitDrained(t, st, 10*time.Second)
	cancel()
	<-done

	rd.mu.Lock()
	defer rd.mu.Unlock()
	got := rd.perUser["u1"]
	if len(got) != 10 {
		t.Fatalf("want 10 delivered, got %d", len(got))
	}
	for i := range got {
		want := fmt.Sprintf("evt-%03d", i)
		if got[i] != want {
			t.Fatalf("order violated at %d: want %s, got %s", i, want, got[i])
		}
	}
}

func TestShutdownKeepsUndeliveredEventsPending(t *testing.T) {
	// Downstream that always fails: the event must survive shutdown as 'pending'.
	ds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusInternalServerError)
	}))
	defer ds.Close()

	st := newTestStore(t)
	if _, err := st.Insert(context.Background(), validEvent("evt-stuck", "u1")); err != nil {
		t.Fatalf("insert: %v", err)
	}

	fwd := forwarder.New(st, testForwarderCfg(ds.URL))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); fwd.Run(ctx) }()

	time.Sleep(200 * time.Millisecond) // let it attempt and fail a few times
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("forwarder did not stop after cancel")
	}

	n, err := st.CountPending(context.Background())
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Fatalf("want 1 pending after shutdown, got %d", n)
	}
}
