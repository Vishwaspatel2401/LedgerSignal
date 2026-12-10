package api

// Tests for the routes the dashboard calls through Plaid Link: a linked item
// is stored and its first sync queued, and only the dashboard's origin may
// read the replies from a browser.

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/plaid/plaid-go/v46/plaid"

	"ledgersignal/ingestion/internal/audit"
	"ledgersignal/ingestion/internal/syncqueue"
	"ledgersignal/ingestion/internal/testdb"
)

// newLinkServer builds a Server on a fresh schema whose Plaid client calls a
// fake that answers link token creation and the public token exchange. The
// queue's workers never run, so a queued sync stays where the test can see it.
func newLinkServer(t *testing.T) *Server {
	key := make([]byte, 32)
	rand.Read(key)
	t.Setenv("ENCRYPTION_KEY", base64.StdEncoding.EncodeToString(key))

	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/link/token/create":
			json.NewEncoder(w).Encode(map[string]any{
				"link_token": "link-sandbox-test", "expiration": "2030-01-01T00:00:00Z", "request_id": "r",
			})
		case "/item/public_token/exchange":
			json.NewEncoder(w).Encode(map[string]any{
				"access_token": "access-sandbox-test", "item_id": "item-linked", "request_id": "r",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(fake.Close)
	cfg := plaid.NewConfiguration()
	cfg.Servers = plaid.ServerConfigurations{{URL: fake.URL}}

	db := testdb.NewSchema(t, context.Background())
	syncs := syncqueue.New(db, func(context.Context, string) error { return nil })
	return NewServer(plaid.NewAPIClient(cfg), db, syncs, audit.NewLogger(db))
}

func post(t *testing.T, h http.Handler, path, origin, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestExchangeStoresTheItemAndQueuesItsFirstSync(t *testing.T) {
	s := newLinkServer(t)
	rec := post(t, s.Routes(), "/link/exchange", DefaultDashboardOrigin, `{"public_token":"public-sandbox-test"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var got map[string]any
	json.NewDecoder(rec.Body).Decode(&got)
	if got["item_id"] != "item-linked" || got["sync_queued"] != true {
		t.Fatalf("reply %v", got)
	}
	if strings.Contains(rec.Body.String(), "access-sandbox-test") {
		t.Fatal("the access token was sent back to the browser")
	}

	ctx := context.Background()
	var stored []byte
	if err := s.DB.QueryRow(ctx, `SELECT access_token_encrypted FROM items WHERE item_id = 'item-linked'`).Scan(&stored); err != nil {
		t.Fatalf("item not stored: %v", err)
	}
	if strings.Contains(string(stored), "access-sandbox-test") {
		t.Fatal("the access token was stored in plain text")
	}
	var queued int
	s.DB.QueryRow(ctx, `SELECT count(*) FROM sync_requests WHERE item_id = 'item-linked'`).Scan(&queued)
	if queued != 1 {
		t.Fatalf("%d sync requests queued for the new item, want 1", queued)
	}
}

func TestLinkRoutesAllowOnlyTheDashboardOrigin(t *testing.T) {
	s := newLinkServer(t)
	s.DashboardOrigin = "http://dash.test"
	h := s.Routes()

	rec := post(t, h, "/link/token", "http://dash.test", "")
	if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Origin") != "http://dash.test" {
		t.Fatalf("dashboard: status %d, allow-origin %q", rec.Code, rec.Header().Get("Access-Control-Allow-Origin"))
	}

	// Another site's page: the request still runs (CORS isn't auth), but the
	// browser won't let that page read the reply.
	rec = post(t, h, "/link/token", "http://evil.test", "")
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("another origin was allowed: %q", got)
	}

	// The browser's preflight for a JSON POST.
	pre := httptest.NewRequest(http.MethodOptions, "/link/exchange", nil)
	pre.Header.Set("Origin", "http://dash.test")
	pre.Header.Set("Access-Control-Request-Method", "POST")
	pre.Header.Set("Access-Control-Request-Headers", "content-type")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, pre)
	if rec.Code != http.StatusNoContent || rec.Header().Get("Access-Control-Allow-Headers") != "Content-Type" {
		t.Fatalf("preflight: status %d, headers %v", rec.Code, rec.Header())
	}

	// Plaid's servers call the webhook, not a browser: no CORS there.
	rec = post(t, h, "/webhooks/plaid", "http://dash.test", "{}")
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("the webhook route allowed a browser origin: %q", got)
	}
}
