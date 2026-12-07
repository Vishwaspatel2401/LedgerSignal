package events

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

const (
	schemaPath  = "../../../schemas/normalized_transaction_event.v2.json"
	fixturePath = "../../../schemas/fixtures/event_v2.json"
)

func validate(t *testing.T, data []byte) error {
	t.Helper()
	sch, err := jsonschema.NewCompiler().Compile(schemaPath)
	if err != nil {
		t.Fatalf("compile schema: %v", err)
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("parse json: %v", err)
	}
	return sch.Validate(inst)
}

// What Go actually publishes must pass the shared schema.
func TestMarshalledEventMatchesSchema(t *testing.T) {
	event := NormalizedTransactionEvent{
		SchemaVersion:        2,
		EventType:            EventTypeAdded,
		AccountID:            "acc_1",
		PlaidTransactionID:   "txn_1",
		Amount:               "42.10",
		Currency:             "USD",
		Pending:              true,
		PendingTransactionID: nil, // must come out as JSON null
		Timestamp:            time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		RawPayload:           json.RawMessage(`{}`),
	}
	data, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if err := validate(t, data); err != nil {
		t.Fatalf("Go event does not match schema: %v\n%s", err, data)
	}
}

// The shared fixture must fit the Go struct exactly, with no unknown fields.
func TestFixtureDecodesIntoStruct(t *testing.T) {
	data, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := validate(t, data); err != nil {
		t.Fatalf("fixture does not match schema: %v", err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var event NormalizedTransactionEvent
	if err := dec.Decode(&event); err != nil {
		t.Fatalf("fixture has a field the Go struct doesn't: %v", err)
	}
}
