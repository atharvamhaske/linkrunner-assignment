// Package store is the durable queue: a single SQLite file in WAL mode with
// synchronous=FULL, so an acked event is an fsync'd event.
//
// SQL statements live in sql/*.sql and are embedded at compile time — the
// queries are reviewable as plain SQL without reading Go code.
package store

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"fmt"

	"linkrunner-ingest/internal/event"

	_ "modernc.org/sqlite" // pure-Go SQLite driver, no CGO
)

var (
	//go:embed sql/schema.sql
	schemaSQL string
	//go:embed sql/insert_event.sql
	insertEventSQL string
	//go:embed sql/select_pending.sql
	selectPendingSQL string
	//go:embed sql/mark_delivered.sql
	markDeliveredSQL string
	//go:embed sql/count_pending.sql
	countPendingSQL string
)

// StoredEvent is a persisted event ready to be forwarded.
type StoredEvent struct {
	Seq    int64
	ID     string
	UserID string
	Body   []byte
}

// Store wraps SQLite. WAL keeps readers and the single writer from blocking
// each other; synchronous=FULL fsyncs before commit returns, which is what
// lets us ack the producer and mean it.
type Store struct {
	db *sql.DB
}

// Open opens (or creates) the database at path and applies the schema.
func Open(path string) (*Store, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// SQLite allows one writer at a time; a single connection sidesteps
	// SQLITE_BUSY entirely at the cost of serialized DB access. Fine at this
	// scope; see README Decisions Q6 for when it stops being fine.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

// Insert persists an event. Returns false if an event with the same id already
// exists (idempotent ingest: producer retries of the same POST are safe).
func (s *Store) Insert(ctx context.Context, e event.Event) (bool, error) {
	body, err := json.Marshal(e)
	if err != nil {
		return false, fmt.Errorf("marshal event: %w", err)
	}
	res, err := s.db.ExecContext(ctx, insertEventSQL, e.ID, e.UserID, string(body))
	if err != nil {
		return false, fmt.Errorf("insert event: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// PendingAfter returns undelivered events with seq > afterSeq, oldest first.
func (s *Store) PendingAfter(ctx context.Context, afterSeq int64, limit int) ([]StoredEvent, error) {
	rows, err := s.db.QueryContext(ctx, selectPendingSQL, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []StoredEvent
	for rows.Next() {
		var ev StoredEvent
		var body string
		if err := rows.Scan(&ev.Seq, &ev.ID, &ev.UserID, &body); err != nil {
			return nil, err
		}
		ev.Body = []byte(body)
		out = append(out, ev)
	}
	return out, rows.Err()
}

// MarkDelivered records a successful downstream delivery.
func (s *Store) MarkDelivered(ctx context.Context, seq int64) error {
	_, err := s.db.ExecContext(ctx, markDeliveredSQL, seq)
	return err
}

// CountPending reports the current backlog size.
func (s *Store) CountPending(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, countPendingSQL).Scan(&n)
	return n, err
}
