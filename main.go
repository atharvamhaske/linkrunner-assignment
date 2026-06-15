// Linkrunner take-home: event ingestion service.
//
// Thin entrypoint: flag parsing, wiring, and lifecycle (graceful shutdown).
// Business logic lives under internal/:
//
//	internal/event     — wire format + validation
//	internal/store     — SQLite-backed durable queue (SQL in internal/store/sql/)
//	internal/forwarder — ordered, retrying delivery to the downstream
//	internal/server    — HTTP ingest API
//
// Run:
//
//	go run . --addr :8080 --db events.db --downstream http://localhost:9000/events
//
// See README.md (## Decisions) for the trade-off discussion.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"linkrunner-ingest/internal/forwarder"
	"linkrunner-ingest/internal/server"
	"linkrunner-ingest/internal/store"
)

func main() {
	addr := flag.String("addr", ":8080", "ingest listen address")
	dbPath := flag.String("db", "events.db", "SQLite database path")
	downstream := flag.String("downstream", "http://localhost:9000/events", "downstream events URL")
	shards := flag.Int("shards", 8, "forwarder shard (worker) count")
	flag.Parse()

	st, err := store.Open(*dbPath)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer st.Close()

	fwd := forwarder.New(st, forwarder.Config{Downstream: *downstream, Shards: *shards})

	// Forwarder lifecycle is decoupled from the signal context so we can
	// sequence shutdown: stop accepting first, then stop forwarding.
	fwdCtx, stopFwd := context.WithCancel(context.Background())
	var fwdDone sync.WaitGroup
	fwdDone.Add(1)
	go func() {
		defer fwdDone.Done()
		fwd.Run(fwdCtx)
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		pending, err := st.CountPending(r.Context())
		if err != nil {
			http.Error(w, `{"status":"degraded"}`, http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "pending": pending})
	})
	mux.Handle("/", server.New(st, fwd))

	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("ingest listening on %s, forwarding to %s (db=%s, shards=%d)", *addr, *downstream, *dbPath, *shards)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	log.Printf("shutdown: draining HTTP server (in-flight POSTs finish and persist)")
	shCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}

	log.Printf("shutdown: stopping forwarder")
	stopFwd()
	fwdDone.Wait()
	log.Printf("shutdown complete; undelivered events remain in %s and resume on restart", *dbPath)
}
