// Package events defines the event published to Kafka: the contract between
// the Go ingestion service and the Python intelligence service. The source of
// truth is schemas/normalized_transaction_event.v2.json; events_test.go fails
// if this struct drifts from it.
package events

import (
	"encoding/json"
	"time"
)

// NormalizedTransactionEvent is the message published to Kafka for every
// transaction, per the architecture plan (README Section 9a). Field names
// use explicit `json` tags so the wire format is snake_case, matching the
// rest of the project's JSON — Go's default (no tags) would serialize
// struct fields in CamelCase instead, which Python would then have to
// special-case around.
type NormalizedTransactionEvent struct {
	SchemaVersion        int             `json:"schema_version"`
	EventType            string          `json:"event_type"`
	AccountID            string          `json:"account_id"`
	PlaidTransactionID   string          `json:"plaid_transaction_id"`
	Amount               string          `json:"amount"`
	Currency             string          `json:"currency"`
	Pending              bool            `json:"pending"`
	PendingTransactionID *string         `json:"pending_transaction_id"`
	Timestamp            time.Time       `json:"timestamp"`
	RawPayload           json.RawMessage `json:"raw_payload"`
}

const (
	EventTypeAdded    = "added"
	EventTypeModified = "modified"
	EventTypeRemoved  = "removed"
)
