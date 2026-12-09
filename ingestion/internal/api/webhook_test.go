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
	"errors"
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
	"ledgersignal/ingestion/internal/syncqueue"
	"ledgersignal/ingestion/internal/testdb"
)

type webhookRig struct {
	t        *testing.T
	srv      *Server
	db       *pgxpool.Pool
	key      *ecdsa.PrivateKey
	kid      string // unique per test: webhookverify caches keys for the whole process
	keyCalls atomic.Int32
	keyDown  atomic.Bool
	keySlow  atomic.Bool     // the key endpoint doesn't answer until the caller gives up
	reqCtx   context.Context // the context requests are sent with; cancelling it is the caller hanging up
	started  chan string     // item IDs, as the queue starts syncing them
	release  chan struct{}   // syncs wait until this is closed
}

// newWebhookRig builds a Server on a real sync queue in a fresh schema.
// Syncs block until the test ends. With run false the queue's workers never
// start, so requests stay waiting where a test can look at them.
func newWebhookRig(t *testing.T, run bool) *webhookRig {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 6)
	rand.Read(b)
	g := &webhookRig{
		t: t, key: key, kid: "test-key-" + hex.EncodeToString(b), reqCtx: context.Background(),
		started: make(chan string, 100), release: make(chan struct{}),
	}
	t.Cleanup(func() { close(g.release) })

	fake := httptest.NewServer(http.HandlerFunc(g.serveKey))
	t.Cleanup(fake.Close)
	cfg := plaid.NewConfiguration()
	cfg.Servers = plaid.ServerConfigurations{{URL: fake.URL}}

	g.db = testdb.NewSchema(t, context.Background())
	syncs := syncqueue.New(g.db, func(ctx context.Context, itemID string) error {
		g.started <- itemID
		<-g.release
		return nil
	})
	if run {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		syncs.Run(ctx)
	}
	g.srv = NewServer(plaid.NewAPIClient(cfg), g.db, syncs, audit.NewLogger(g.db))
	return g
}

// addItem stores an item, so a sync request for it has something to point at.
func (g *webhookRig) addItem(id string) {
	_, err := g.db.Exec(context.Background(),
		`INSERT INTO items (item_id, access_token_encrypted) VALUES ($1, '\x00') ON CONFLICT DO NOTHING`, id)
	if err != nil {
		g.t.Fatal(err)
	}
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
	if g.keySlow.Load() {
		<-r.Context().Done()
		return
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
	req := httptest.NewRequestWithContext(g.reqCtx, http.MethodPost, "/webhooks/plaid", strings.NewReader(string(body)))
	req.Header.Set("Plaid-Verification", header)
	rec := httptest.NewRecorder()
	g.srv.Routes().ServeHTTP(rec, req)
	return rec
}

// genuine sends a correctly signed webhook for a stored item.
func (g *webhookRig) genuine(item string) *httptest.ResponseRecorder {
	g.addItem(item)
	return g.genuineUnstored(item)
}

func (g *webhookRig) genuineUnstored(item string) *httptest.ResponseRecorder {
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
	g := newWebhookRig(t, true)
	expectStatus(t, "genuine", g.genuine("item-1"), http.StatusOK)
	g.expectStarted("item-1")
	expectEqual(t, "audit sync outcome", g.syncOutcome("item-1"), "queued")
}

// The drill sent five 100 MB bodies and the service grew from 18 MB to 804 MB.
// Now the body is refused once it passes 64 KiB, before any signature check.
func TestWebhook_OversizedBodyIsRefusedUnread(t *testing.T) {
	g := newWebhookRig(t, true)
	body := []byte(`{"pad":"` + strings.Repeat("x", 1<<20) + `"}`)
	expectStatus(t, "1 MB body", g.post(signWebhook(t, g.key, g.kid, body), body), http.StatusRequestEntityTooLarge)
	expectEqual(t, "key lookups", g.keyCalls.Load(), int32(0))
}

// Plaid never retries a 401, so answering 401 when we merely couldn't fetch
// the key loses a genuine webhook. It must be a status Plaid retries.
func TestWebhook_KeyOutageAsksPlaidToRetry(t *testing.T) {
	g := newWebhookRig(t, true)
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
	g := newWebhookRig(t, true)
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
	g := newWebhookRig(t, true)
	expectStatus(t, "first genuine", g.genuine("item-0"), http.StatusOK) // caches the key
	for i := 0; i < 200; i++ {
		expectStatus(t, "forged", g.forged("item-x"), http.StatusUnauthorized)
	}
	expectStatus(t, "genuine after the flood", g.genuine("item-1"), http.StatusOK)
}

// Every forged request used to write one audit row. Now the first 10 per
// window are written in full and the rest as one summary row.
func TestWebhook_ARejectionFloodWritesBoundedAuditRows(t *testing.T) {
	g := newWebhookRig(t, true)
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

// failingRequester is a sync queue whose database is down.
type failingRequester struct{}

func (failingRequester) Request(context.Context, string) (bool, error) {
	return false, errors.New("connection refused")
}

// If the sync request can't be written, answering 200 would tell Plaid we
// have it when we don't. 503 makes Plaid retry.
func TestWebhook_FailingToRecordTheSyncAsksPlaidToRetry(t *testing.T) {
	g := newWebhookRig(t, true)
	g.srv.Syncs = failingRequester{}
	expectStatus(t, "database down", g.genuine("item-1"), http.StatusServiceUnavailable)
}

// A genuine webhook for an item we don't hold has nothing to sync: it's
// acknowledged, so Plaid doesn't retry it for a day.
func TestWebhook_UnknownItemIsAcknowledged(t *testing.T) {
	g := newWebhookRig(t, true)
	expectStatus(t, "unknown item", g.genuineUnstored("item-gone"), http.StatusOK)
	expectEqual(t, "audit sync outcome", g.syncOutcome("item-gone"), "unknown_item")
}

// A duplicate of a webhook whose sync is still waiting is acknowledged
// and folded into the waiting request.
func TestWebhook_DuplicateOfAWaitingSyncAddsNoRequest(t *testing.T) {
	g := newWebhookRig(t, false)
	expectStatus(t, "first", g.genuine("item-b"), http.StatusOK)
	expectEqual(t, "audit sync outcome", g.syncOutcome("item-b"), "queued")
	expectStatus(t, "again", g.genuine("item-b"), http.StatusOK)
	expectEqual(t, "audit sync outcome", g.syncOutcome("item-b"), "already_queued")
}

// Right after a restart the key isn't cached. A burst of genuine webhooks
// must share one lookup, not use up the lookup limit and get 503s: the drill
// saw 4 of 60 refused before lookups were shared.
func TestWebhook_ABurstOnAColdCacheMakesOneLookup(t *testing.T) {
	g := newWebhookRig(t, true)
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
