// Package audit writes security-relevant events (an item linked, a webhook
// accepted or rejected) to the audit_log table, where they can be searched
// and counted after the process's own logs are gone.
package audit

import (
	"context"
	"encoding/json"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Logger writes audit events to Postgres.
type Logger struct {
	db *pgxpool.Pool
}

func NewLogger(db *pgxpool.Pool) *Logger {
	return &Logger{db: db}
}

// Log records one event. itemID may be empty if the event isn't tied to a
// specific linked account (e.g. a rejected webhook with no valid payload to
// read an item_id from at all).
//
// Errors are logged, not returned — a failure to WRITE an audit record
// should never be the reason a real request fails. Audit logging is meant
// to observe the system, not become a new way for it to break.
func (l *Logger) Log(ctx context.Context, eventType, itemID string, detail map[string]any) {
	if detail == nil {
		detail = map[string]any{}
	}

	detailJSON, err := json.Marshal(detail)
	if err != nil {
		log.Printf("audit: failed to marshal detail for event_type=%s: %v", eventType, err)
		return
	}

	// No item is NULL, not an empty string.
	var itemIDArg any
	if itemID != "" {
		itemIDArg = itemID
	}

	_, err = l.db.Exec(ctx,
		`INSERT INTO audit_log (event_type, item_id, detail) VALUES ($1, $2, $3)`,
		eventType, itemIDArg, detailJSON,
	)
	if err != nil {
		log.Printf("audit: failed to write event_type=%s: %v", eventType, err)
	}
}
