package api

// Tests for the webhook endpoint's limits (decision 63), through the real
// routes, the real signature check and the real Plaid client, which calls a
// fake key endpoint. Audit rows go to a fresh Postgres schema.

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/plaid/plaid-go/v46/plaid"

	"ledgersignal/ingestion/internal/audit"
	"ledgersignal/ingestion/internal/testdb"
	"ledgersignal/ingestion/internal/worker"
)

type webhookRig struct {
	t        *testing.T
	srv      *Server
	db       *pgxpool.Pool
	key      *ecdsa.PrivateKey
	kid      string // unique per test: webhookverify caches keys for the whole process
	keyCalls atomic.Int32
	keyDown  atomic.Bool
	started  chan string   // item IDs, as the pool starts syncing them
	release  chan struct{} // syncs wait until this is closed
}

// newWebhookRig builds a Server whose pool has `workers` workers and room for
// `queue` waiting jobs. Syncs block until the test ends, so a test can fill
// the pool and look at the queue.
func newWebhookRig(t *testing.T, workers, queue int) *webhookRig {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 6)
	rand.Read(b)
	g := &webhookRig{
		t: t, key: key, kid: "test-key-" + hex.EncodeToString(b),
		started: make(chan string, 100), release: make(chan struct{}),
	}
	t.Cleanup(func() { close(g.release) })

	fake := httptest.NewServer(http.HandlerFunc(g.serveKey))
	t.Cleanup(fake.Close)
	cfg := plaid.NewConfiguration()
	cfg.Servers = plaid.ServerConfigurations{{URL: fake.URL}}

	g.db = testdb.NewSchema(t, context.Background())
	pool := worker.NewPool(workers, queue, 1, time.Millisecond, func(ctx context.Context, job worker.Job) error {
		g.started <- job.ItemID
		<-g.release
		return nil
	})
	g.srv = NewServer(plaid.NewAPIClient(cfg), g.db, pool, audit.NewLogger(g.db))
	return g
}

// serveKey is Plaid's /webhook_verification_key/get: our key for our key ID,
// INVALID_INPUT for any other, or a 500 while keyDown is set.
func (g *webhookRig) serveKey(w http.ResponseWriter, r *http.Request) {
	g.keyCalls.Add(1)
	var req struct {
		KeyID string `json:"key_id"`
	}
	json.NewDecoder(r.Body).Decode(&req)
	w.Header().Set("Content-Type", "application/json")
	plaidError := func(status int, errorType, code string) {
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(map[string]any{
			"error_type": errorType, "error_code": code, "error_message": code,
			"display_message": nil, "request_id": "test",
		})
	}
	switch {
	case g.keyDown.Load():
		plaidError(http.StatusInternalServerError, "API_ERROR", "INTERNAL_SERVER_ERROR")
	case req.KeyID != g.kid:
		plaidError(http.StatusBadRequest, "INVALID_INPUT", "INVALID_WEBHOOK_VERIFICATION_KEY_ID")
	default:
		enc := base64.RawURLEncoding
		json.NewEncoder(w).Encode(map[string]any{
			"key": map[string]any{
				"alg": "ES256", "crv": "P-256", "kid": g.kid, "kty": "EC", "use": "sig",
				"x":          enc.EncodeToString(g.key.X.FillBytes(make([]byte, 32))),
				"y":          enc.EncodeToString(g.key.Y.FillBytes(make([]byte, 32))),
				"created_at": 1700000000, "expired_at": nil,
			},
			"request_id": "test",
		})
	}
}

func syncBody(item string) []byte {
	return []byte(fmt.Sprintf(`{"webhook_type":"TRANSACTIONS","webhook_code":"SYNC_UPDATES_AVAILABLE","item_id":%q}`, item))
}

func signWebhook(t *testing.T, key *ecdsa.PrivateKey, kid string, body []byte) string {
	h := sha256.Sum256(body)
	tok := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"iat": time.Now().Unix(), "request_body_sha256": hex.EncodeToString(h[:]),
	})
	tok.Header["kid"] = kid
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (g *webhookRig) post(header string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/webhooks/plaid", strings.NewReader(string(body)))
	req.Header.Set("Plaid-Verification", header)
	rec := httptest.NewRecorder()
	g.srv.Routes().ServeHTTP(rec, req)
	return rec
}

func (g *webhookRig) genuine(item string) *httptest.ResponseRecorder {
	body := syncBody(item)
	return g.post(signWebhook(g.t, g.key, g.kid, body), body)
}

// forged has the right key ID, signed with another key.
func (g *webhookRig) forged(item string) *httptest.ResponseRecorder {
	other, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	body := syncBody(item)
	return g.post(signWebhook(g.t, other, g.kid, body), body)
}

func (g *webhookRig) auditRows(eventType string) []map[string]any {
	g.t.Helper()
	rows, err := g.db.Query(context.Background(), "SELECT detail FROM audit_log WHERE event_type = $1 ORDER BY created_at", eventType)
	if err != nil {
		g.t.Fatal(err)
	}
	defer rows.Close()
	var out []map[string]any
	for rows.Next() {
		var d map[string]any
		if err := rows.Scan(&d); err != nil {
			g.t.Fatal(err)
		}
		out = append(out, d)
	}
	return out
}

// syncOutcome is what the latest accepted webhook for item did about a sync.
func (g *webhookRig) syncOutcome(item string) string {
	g.t.Helper()
	var outcome string
	err := g.db.QueryRow(context.Background(),
		`SELECT detail->>'sync' FROM audit_log WHERE event_type = 'webhook_accepted' AND item_id = $1
		ORDER BY created_at DESC LIMIT 1`, item).Scan(&outcome)
	if err != nil {
		g.t.Fatalf("audit row for %s: %v", item, err)
	}
	return outcome
}

func (g *webhookRig) expectStarted(item string) {
	g.t.Helper()
	select {
	case got := <-g.started:
		if got != item {
			g.t.Fatalf("sync started for %q, want %q", got, item)
		}
	case <-time.After(2 * time.Second):
		g.t.Fatalf("no sync started for %q", item)
	}
}

func expectStatus(t *testing.T, what string, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("%s: status %d, want %d (%s)", what, rec.Code, want, strings.TrimSpace(rec.Body.String()))
	}
}

func TestWebhook_GenuineWebhookStartsASync(t *testing.T) {
	g := newWebhookRig(t, 1, 10)
	expectStatus(t, "genuine", g.genuine("item-1"), http.StatusOK)
	g.expectStarted("item-1")
	expectEqual(t, "audit sync outcome", g.syncOutcome("item-1"), "queued")
}

// The drill sent five 100 MB bodies and the service grew from 18 MB to 804 MB.
// Now the body is refused once it passes 64 KiB, before any signature check.
func TestWebhook_OversizedBodyIsRefusedUnread(t *testing.T) {
	g := newWebhookRig(t, 1, 10)
	body := []byte(`{"pad":"` + strings.Repeat("x", 1<<20) + `"}`)
	expectStatus(t, "1 MB body", g.post(signWebhook(t, g.key, g.kid, body), body), http.StatusRequestEntityTooLarge)
	expectEqual(t, "key lookups", g.keyCalls.Load(), int32(0))
}

// Plaid never retries a 401, so answering 401 when we merely couldn't fetch
// the key loses a genuine webhook. It must be a status Plaid retries.
func TestWebhook_KeyOutageAsksPlaidToRetry(t *testing.T) {
	g := newWebhookRig(t, 1, 10)
	g.keyDown.Store(true)
	expectStatus(t, "during the outage", g.genuine("item-1"), http.StatusServiceUnavailable)

	g.keyDown.Store(false)
	expectStatus(t, "Plaid's retry", g.genuine("item-1"), http.StatusOK)
	g.expectStarted("item-1")
}

// A forger naming a new key ID each time used to cost a call to Plaid per
// request. Lookups are now limited; the rest get a retryable 503, so a
// genuine webhook with a newly rotated key would still get through on retry.
func TestWebhook_LookupsOfNewKeyIDsAreLimited(t *testing.T) {
	g := newWebhookRig(t, 1, 10)
	counts := map[int]int{}
	for i := 0; i < 30; i++ {
		body := syncBody("item-1")
		rec := g.post(signWebhook(t, g.key, fmt.Sprintf("made-up-%d", i), body), body)
		counts[rec.Code]++
	}
	expectEqual(t, "calls to Plaid", g.keyCalls.Load(), int32(keyLookupBurst))
	expectEqual(t, "replies", counts, map[int]int{http.StatusUnauthorized: keyLookupBurst, http.StatusServiceUnavailable: 30 - keyLookupBurst})
}

// Forgeries are refused by the signature check itself, with no shared limit
// for them to use up: a genuine webhook straight after a flood still gets in.
// (The drill measured 13 of 20 genuine webhooks refused when a rate limiter
// sat in front of the route.)
func TestWebhook_ForgeriesDontCrowdOutGenuineWebhooks(t *testing.T) {
	g := newWebhookRig(t, 1, 10)
	expectStatus(t, "first genuine", g.genuine("item-0"), http.StatusOK) // caches the key
	for i := 0; i < 200; i++ {
		expectStatus(t, "forged", g.forged("item-x"), http.StatusUnauthorized)
	}
	expectStatus(t, "genuine after the flood", g.genuine("item-1"), http.StatusOK)
}

// Every forged request used to write one audit row. Now the first 10 per
// window are written in full and the rest as one summary row.
func TestWebhook_ARejectionFloodWritesBoundedAuditRows(t *testing.T) {
	g := newWebhookRig(t, 1, 10)
	g.srv.rejections.window = 300 * time.Millisecond
	for i := 0; i < 50; i++ {
		g.forged("item-x")
	}
	expectEqual(t, "full rows", len(g.auditRows("webhook_rejected")), 10)

	time.Sleep(500 * time.Millisecond)
	summary := g.auditRows("webhook_rejections_summarized")
	if len(summary) != 1 || summary[0]["count"] != float64(40) {
		t.Fatalf("want one summary row counting 40, got %v", summary)
	}
}

// A full queue answers at once with 429 and Retry-After, which Plaid honours,
// instead of holding the request open while it waits for room.
func TestWebhook_FullQueueAsksPlaidToRetry(t *testing.T) {
	g := newWebhookRig(t, 1, 1)
	expectStatus(t, "a", g.genuine("item-a"), http.StatusOK)
	g.expectStarted("item-a") // the only worker is busy
	expectStatus(t, "b", g.genuine("item-b"), http.StatusOK)

	start := time.Now()
	rec := g.genuine("item-c")
	expectStatus(t, "c", rec, http.StatusTooManyRequests)
	expectEqual(t, "Retry-After", rec.Header().Get("Retry-After"), queueFullRetryAfter)
	if took := time.Since(start); took > time.Second {
		t.Fatalf("the reply took %s", took)
	}
	expectEqual(t, "audit sync outcome", g.syncOutcome("item-c"), "queue_full")
}

// A duplicate of a webhook whose sync is still waiting is acknowledged
// without a second job.
func TestWebhook_DuplicateOfAWaitingSyncAddsNoJob(t *testing.T) {
	g := newWebhookRig(t, 1, 10)
	g.genuine("item-a")
	g.expectStarted("item-a")
	expectStatus(t, "b", g.genuine("item-b"), http.StatusOK)
	expectStatus(t, "b again", g.genuine("item-b"), http.StatusOK)
	expectEqual(t, "audit sync outcome", g.syncOutcome("item-b"), "already_queued")
}

// Right after a restart the key isn't cached. A burst of genuine webhooks
// must share one lookup, not use up the lookup limit and get 503s: the drill
// saw 4 of 60 refused before lookups were shared.
func TestWebhook_ABurstOnAColdCacheMakesOneLookup(t *testing.T) {
	g := newWebhookRig(t, 1, 100)
	codes := make(chan int, 30)
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			codes <- g.genuine(fmt.Sprintf("item-%d", i)).Code
		}(i)
	}
	wg.Wait()
	close(codes)
	for code := range codes {
		expectEqual(t, "status", code, http.StatusOK)
	}
	expectEqual(t, "calls to Plaid", g.keyCalls.Load(), int32(1))
}
