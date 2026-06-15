// Package event defines the wire format accepted on POST /events and its
// validation rules. It has no dependencies on storage or transport.
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Event is the JSON body accepted on POST /events.
type Event struct {
	ID        string          `json:"id"`
	UserID    string          `json:"user_id"`
	EventType string          `json:"event_type"`
	Timestamp string          `json:"timestamp"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

// Validate enforces the wire contract: id, user_id and event_type are
// required, and timestamp must be RFC3339.
func (e *Event) Validate() error {
	switch {
	case e.ID == "":
		return errors.New("id is required")
	case e.UserID == "":
		return errors.New("user_id is required")
	case e.EventType == "":
		return errors.New("event_type is required")
	}
	if _, err := time.Parse(time.RFC3339, e.Timestamp); err != nil {
		return fmt.Errorf("timestamp must be RFC3339: %w", err)
	}
	return nil
}
