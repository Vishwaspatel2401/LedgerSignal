package api

// Test harness for the sync integration tests in sync_integration_test.go.
//
// Each test gets:
//   - a fake Plaid server that answers /transactions/sync from a script,
//     called through the real plaid-go client (only the base URL changes);
//   - a fresh Postgres schema built by the real migrations (the same files
//     the service runs on startup), dropped when the test ends;
//   - the real outbox relay, publishing to a shared Redpanda test topic that
//     is read back from where it ended when the test started, to check which
//     events this test published.
//
// So SyncItemTransactions runs exactly as in production: real HTTP, real SQL,
// real outbox, real Kafka. Only Plaid is scripted.

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/plaid/plaid-go/v46/plaid"
	kafkago "github.com/segmentio/kafka-go"

	"ledgersignal/ingestion/internal/crypto"
	"ledgersignal/ingestion/internal/events"
	kafkaproducer "ledgersignal/ingestion/internal/kafka"
	"ledgersignal/ingestion/internal/outbox"
	"ledgersignal/ingestion/internal/storage"
	"ledgersignal/ingestion/internal/testdb"
)

const (
	testKafkaAddr   = "localhost:19092"
	testItemID      = "item-it"
	testAccessToken = "access-sandbox-it"
	testAccountID   = "acct-1"
	// One fixed topic for every run, like the producer tests use. A brand-new
	// topic per test doesn't work: kafka-go's shared transport caches topic
	// metadata for several seconds, so a writer created right after a new
	// topic still thinks it doesn't exist. 1 partition keeps events in
	// publish order, so tests can compare the full sequence.
	testTopic = "sync-integration-test"
)

// ---------------------------------------------------------------------------
// Fake Plaid

// reply is one scripted HTTP response from the fake Plaid server.
type reply struct {
	status int
	body   string
	gate   <-chan struct{} // if set, the answer waits until this is closed
}

// after makes this reply wait until gate is closed: a slow Plaid answer, so a
// test can decide which of two overlapping syncs commits first.
func (r reply) after(gate <-chan struct{}) reply {
	r.gate = gate
	return r
}

// tx is a transaction as the fake Plaid server describes it.
type tx struct {
	ID        string
	Amount    float64
	Date      string // defaults to 2026-11-01
	Pending   bool
	PendingID string // pending_transaction_id: the pending transaction this posted one replaces
}

// page is one /transactions/sync response body.
type page struct {
	Added, Modified []tx
	Removed         []string
	Next            string
	HasMore         bool
}

func (t tx) json() map[string]any {
	date := t.Date
	if date == "" {
		date = "2026-11-01"
	}
	m := map[string]any{
		"account_id":        testAccountID,
		"transaction_id":    t.ID,
		"amount":            t.Amount,
		"iso_currency_code": "USD",
		"date":              date,
		"name":              "Merchant " + t.ID,
		"pending":           t.Pending,
	}
	if t.PendingID != "" {
		m["pending_transaction_id"] = t.PendingID
	}
	return m
}

func (p page) reply() reply {
	list := func(txs []tx) []map[string]any {
		out := make([]map[string]any, 0, len(txs))
		for _, t := range txs {
			out = append(out, t.json())
		}
		return out
	}
	removed := make([]map[string]any, 0, len(p.Removed))
	for _, id := range p.Removed {
		removed = append(removed, map[string]any{"account_id": testAccountID, "transaction_id": id})
	}
	body, _ := json.Marshal(map[string]any{
		"added":       list(p.Added),
		"modified":    list(p.Modified),
		"removed":     removed,
		"next_cursor": p.Next,
		"has_more":    p.HasMore,
		"request_id":  "req-it",
	})
	return reply{status: http.StatusOK, body: string(body)}
}

// plaidError is a Plaid-shaped error response.
func plaidError(status int, errorType, errorCode string) reply {
	body, _ := json.Marshal(map[string]any{
		"error_type":      errorType,
		"error_code":      errorCode,
		"error_message":   "scripted error: " + errorCode,
		"display_message": nil,
		"request_id":      "req-it",
	})
	return reply{status: status, body: string(body)}
}

var mutationDuringPagination = plaidError(http.StatusBadRequest,
	"TRANSACTIONS_ERROR", "TRANSACTIONS_SYNC_MUTATION_DURING_PAGINATION")

var plaidDown = plaidError(http.StatusInternalServerError, "API_ERROR", "INTERNAL_SERVER_ERROR")

// fakePlaid answers /transactions/sync from a script keyed by the request's
// cursor ("" for a first sync). Each cursor has a queue of replies: each
// request takes the next one, and the last one repeats forever.
type fakePlaid struct {
	t       *testing.T
	mu      sync.Mutex
	script  map[string][]reply
	cursors []string // every cursor requested, in order

	// holdUntil makes requests wait until this many have arrived, so tests
	// can force concurrent syncs to overlap. 0 means no waiting.
	holdUntil int
	released  chan struct{}
}

// overlap makes the next n requests wait for each other: none is answered
// until all n have arrived.
func (f *fakePlaid) overlap(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.holdUntil = n
	f.released = make(chan struct{})
}

func (f *fakePlaid) on(cursor string, replies ...reply) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.script[cursor] = append(f.script[cursor], replies...)
}

// waitForRequests waits until n requests have arrived in total.
func (f *fakePlaid) waitForRequests(n int) {
	deadline := time.Now().Add(5 * time.Second)
	for len(f.requested()) < n {
		if time.Now().After(deadline) {
			f.t.Fatalf("fake Plaid: waited for %d requests, got %v", n, f.requested())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (f *fakePlaid) requested() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cursors...)
}

func (f *fakePlaid) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/transactions/sync" {
		f.t.Errorf("fake Plaid: unexpected call to %s", r.URL.Path)
		http.NotFound(w, r)
		return
	}
	var req struct {
		AccessToken string `json:"access_token"`
		Cursor      string `json:"cursor"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		f.t.Errorf("fake Plaid: bad request body: %v", err)
	}
	// Proves the token went through encrypt -> Postgres -> decrypt intact.
	if req.AccessToken != testAccessToken {
		f.t.Errorf("fake Plaid: got access token %q, want %q", req.AccessToken, testAccessToken)
	}

	f.mu.Lock()
	f.cursors = append(f.cursors, req.Cursor)
	if f.holdUntil > 0 {
		released := f.released
		if len(f.cursors) == f.holdUntil {
			f.holdUntil = 0
			close(released)
		}
		f.mu.Unlock()
		select {
		case <-released:
		case <-time.After(5 * time.Second):
			f.t.Errorf("fake Plaid: timed out waiting for overlapping requests")
		}
		f.mu.Lock()
	}
	queue := f.script[req.Cursor]
	if len(queue) == 0 {
		f.mu.Unlock()
		f.t.Errorf("fake Plaid: no script for cursor %q", req.Cursor)
		http.Error(w, "no script", http.StatusInternalServerError)
		return
	}
	next := queue[0]
	if len(queue) > 1 {
		f.script[req.Cursor] = queue[1:]
	}
	f.mu.Unlock()

	if next.gate != nil {
		select {
		case <-next.gate:
		case <-time.After(5 * time.Second):
			f.t.Errorf("fake Plaid: gated reply for cursor %q never released", req.Cursor)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(next.status)
	w.Write([]byte(next.body))
}

// ---------------------------------------------------------------------------
// Harness

type harness struct {
	t        *testing.T
	ctx      context.Context
	db       *pgxpool.Pool
	plaid    *fakePlaid
	client   *plaid.APIClient
	producer *kafkaproducer.Producer
	relay    *outbox.Relay
	topic    string
	// Where the topic ended when this test started: published() only reads
	// this test's events. Tests run one at a time, so nothing else writes
	// in between.
	startOffset int64
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	ctx := context.Background()
	h := &harness{t: t, ctx: ctx}

	// A random key, just for this test: crypto reads it from the environment.
	key := make([]byte, 32)
	rand.Read(key)
	t.Setenv("ENCRYPTION_KEY", base64.StdEncoding.EncodeToString(key))

	h.db = testdb.NewSchema(t, ctx)

	h.plaid = &fakePlaid{t: t, script: map[string][]reply{}}
	server := httptest.NewServer(h.plaid)
	t.Cleanup(server.Close)
	cfg := plaid.NewConfiguration()
	cfg.Servers = plaid.ServerConfigurations{{URL: server.URL}}
	h.client = plaid.NewAPIClient(cfg)

	h.topic = ensureTestTopic(t)
	h.startOffset = lastOffset(t, h.topic)
	h.producer = kafkaproducer.NewProducer(testKafkaAddr, h.topic)
	t.Cleanup(func() { h.producer.Close() })
	h.relay = h.newRelay(h.producer)

	encrypted, err := crypto.Encrypt([]byte(testAccessToken))
	if err != nil {
		t.Fatalf("encrypt access token: %v", err)
	}
	if err := storage.SaveItem(ctx, h.db, testItemID, encrypted); err != nil {
		t.Fatalf("save item: %v", err)
	}
	return h
}

// newRelay returns an outbox relay for this test's schema that publishes
// through publisher, with its own lock key (see testdb.RandomLockID).
func (h *harness) newRelay(publisher outbox.Publisher) *outbox.Relay {
	return &outbox.Relay{DB: h.db, Publisher: publisher, LockID: testdb.RandomLockID()}
}

// sync runs the real sync once, then lets the relay publish whatever it
// queued, the way the service's background relay would.
func (h *harness) sync() (SyncResult, error) {
	result, err := h.syncOnly()
	h.drain()
	return result, err
}

// syncOnly runs the sync without publishing: events stay in the outbox.
func (h *harness) syncOnly() (SyncResult, error) {
	return SyncItemTransactions(h.ctx, h.client, h.db, testItemID)
}

// drain publishes every queued outbox row. Only Errorf, never Fatalf: tests
// call it from goroutines. ErrBusy means another goroutine's drain holds the
// lock, so wait for it and try again.
func (h *harness) drain() {
	for {
		_, err := h.relay.Drain(h.ctx)
		if errors.Is(err, outbox.ErrBusy) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if err != nil {
			h.t.Errorf("drain outbox: %v", err)
		}
		return
	}
}

// unpublished counts outbox rows the relay hasn't published yet.
func (h *harness) unpublished() int {
	h.t.Helper()
	var n int
	if err := h.db.QueryRow(h.ctx, "SELECT count(*) FROM outbox WHERE published_at IS NULL").Scan(&n); err != nil {
		h.t.Fatalf("count outbox: %v", err)
	}
	return n
}

// mustSync runs the sync and fails the test if it errors.
func (h *harness) mustSync() SyncResult {
	h.t.Helper()
	result, err := h.sync()
	if err != nil {
		h.t.Fatalf("sync failed: %v", err)
	}
	return result
}

func (h *harness) cursor() string {
	h.t.Helper()
	c, err := storage.GetSyncCursor(h.ctx, h.db, testItemID)
	if err != nil {
		h.t.Fatalf("get cursor: %v", err)
	}
	return c
}

// storedTxn is one row of the transactions table, as the tests compare it.
type storedTxn struct {
	Amount    string
	Pending   bool
	PendingID string // "" when NULL
	Removed   bool
}

// stored returns every row in the transactions table, keyed by Plaid ID,
// including removed ones.
func (h *harness) stored() map[string]storedTxn {
	h.t.Helper()
	rows, err := h.db.Query(h.ctx, `
		SELECT plaid_transaction_id, amount::text, pending,
		       COALESCE(pending_transaction_id, ''), removed_at IS NOT NULL
		FROM transactions`)
	if err != nil {
		h.t.Fatalf("query transactions: %v", err)
	}
	defer rows.Close()
	out := map[string]storedTxn{}
	for rows.Next() {
		var id string
		var s storedTxn
		if err := rows.Scan(&id, &s.Amount, &s.Pending, &s.PendingID, &s.Removed); err != nil {
			h.t.Fatalf("scan: %v", err)
		}
		out[id] = s
	}
	return out
}

// liveTotal is what a "total spend" query sees: live rows only.
func (h *harness) liveTotal() string {
	h.t.Helper()
	var total string
	err := h.db.QueryRow(h.ctx,
		`SELECT COALESCE(SUM(amount), 0)::numeric(12,2)::text FROM transactions WHERE removed_at IS NULL`,
	).Scan(&total)
	if err != nil {
		h.t.Fatalf("live total: %v", err)
	}
	return total
}

// published returns every event on this test's topic, in order, as
// "type:id:amount" strings, which keeps assertions short.
func (h *harness) published() []string {
	h.t.Helper()
	last := lastOffset(h.t, h.topic)
	if last == h.startOffset {
		return nil
	}

	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers: []string{testKafkaAddr}, Topic: h.topic, Partition: 0, MaxWait: 100 * time.Millisecond,
	})
	defer reader.Close()
	if err := reader.SetOffset(h.startOffset); err != nil {
		h.t.Fatalf("set offset: %v", err)
	}
	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()

	var out []string
	for i := h.startOffset; i < last; i++ {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			h.t.Fatalf("read event at offset %d (end %d): %v", i, last, err)
		}
		var e events.NormalizedTransactionEvent
		if err := json.Unmarshal(msg.Value, &e); err != nil {
			h.t.Fatalf("decode event: %v", err)
		}
		out = append(out, fmt.Sprintf("%s:%s:%s", e.EventType, e.PlaidTransactionID, e.Amount))
	}
	return out
}

// ---------------------------------------------------------------------------
// Postgres and Kafka setup

// ensureTestTopic checks Redpanda is reachable and creates the shared test
// topic if it doesn't exist yet.
func ensureTestTopic(t *testing.T) string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", testKafkaAddr, 2*time.Second)
	if err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("Redpanda not reachable in CI: %v", err)
		}
		t.Skipf("skipping: Redpanda not reachable (%v); start it with `docker compose up -d redpanda`", err)
	}
	conn.Close()
	if err := kafkaproducer.EnsureTopic(testKafkaAddr, testTopic, 1); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	return testTopic
}

// lastOffset is the offset the next message on partition 0 will get.
func lastOffset(t *testing.T, topic string) int64 {
	t.Helper()
	var lastErr error
	// Retried briefly: right after the topic is first created, its leader
	// may not be elected yet.
	for attempt := 0; attempt < 20; attempt++ {
		conn, err := kafkago.DialLeader(context.Background(), "tcp", testKafkaAddr, topic, 0)
		if err == nil {
			last, err := conn.ReadLastOffset()
			conn.Close()
			if err == nil {
				return last
			}
		}
		lastErr = err
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("read last offset of %s: %v", topic, lastErr)
	return 0
}

// newClosedProducer returns a producer that fails every publish, standing in
// for Kafka being down.
func newClosedProducer(h *harness) *kafkaproducer.Producer {
	p := kafkaproducer.NewProducer(testKafkaAddr, h.topic)
	p.Close()
	return p
}
