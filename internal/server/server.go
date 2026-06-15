// Package server exposes the HTTP ingest API. Handlers are straightforward
// request/response plumbing: durability lives in store, delivery in forwarder.
package server

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"

	"linkrunner-ingest/internal/event"
	"linkrunner-ingest/internal/store"
)

const maxBodyBytes = 1 << 20 // 1 MiB; attribution events are small

// Notifier wakes the forwarder after a new event is persisted. Accepting a
// one-method interface (instead of *forwarder.Forwarder) keeps server
// decoupled and trivially testable.
type Notifier interface {
	Notify()
}

// New builds the ingest API handler.
func New(st *store.Store, n Notifier) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /events", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
		if err != nil {
			http.Error(w, `{"error":"read body"}`, http.StatusBadRequest)
			return
		}
		var ev event.Event
		if err := json.Unmarshal(body, &ev); err != nil {
			http.Error(w, `{"error":"invalid JSON"}`, http.StatusBadRequest)
			return
		}
		if err := ev.Validate(); err != nil {
			http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
			return
		}
		if len(ev.Payload) == 0 {
			ev.Payload = json.RawMessage("{}")
		}

		inserted, err := st.Insert(r.Context(), ev)
		if err != nil {
			log.Printf("ingest id=%s: %v", ev.ID, err)
			http.Error(w, `{"error":"persistence failure"}`, http.StatusInternalServerError)
			return
		}
		n.Notify()

		w.Header().Set("Content-Type", "application/json")
		if !inserted {
			// Same id seen before: producer retry. Already durable, already
			// queued (or delivered) — acking again is the idempotent thing.
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "duplicate", "id": ev.ID})
			return
		}
		// 202: durably persisted, delivery happens asynchronously.
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "accepted", "id": ev.ID})
	})

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		pending, err := st.CountPending(r.Context())
		if err != nil {
			http.Error(w, `{"status":"degraded"}`, http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "pending": pending})
	})

	return mux
}
