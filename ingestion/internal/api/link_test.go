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
// fake that answers the calls linking and a first sync make. The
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
		case "/sandbox/public_token/create":
			json.NewEncoder(w).Encode(map[string]any{"public_token": "public-sandbox-test", "request_id": "r"})
		case "/transactions/sync":
			json.NewEncoder(w).Encode(map[string]any{
				"added": []any{map[string]any{
					"account_id": "acct", "transaction_id": "txn-1", "amount": 12.5,
					"iso_currency_code": "USD", "date": "2026-11-01", "name": "Coffee", "pending": false,
				}},
				"modified": []any{}, "removed": []any{}, "next_cursor": "c1", "has_more": false, "request_id": "r",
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

// Every way of linking an item must do the same four things. They were three
// copies of the code once, and only one of them queued the first sync.
func TestEveryLinkRouteStoresTheItemAndQueuesItsFirstSync(t *testing.T) {
	routes := []struct{ path, body, via string }{
		{"/link/exchange", `{"public_token":"public-sandbox-test"}`, "exchange_public_token"},
		{"/dev/sandbox-link", "", "sandbox_shortcut"},
		{"/dev/sandbox-link/custom", `{"transactions":[{"date_transacted":"2026-11-01","date_posted":"2026-11-01","amount":5,"description":"X"}]}`, "custom_sandbox_shortcut"},
	}
	for _, route := range routes {
		t.Run(route.path, func(t *testing.T) {
			s := newLinkServer(t)
			rec := post(t, s.Routes(), route.path, "", route.body)
			reply := rec.Body.String()
			if rec.Code != http.StatusOK {
				t.Fatalf("status %d: %s", rec.Code, reply)
			}
			var got map[string]any
			if err := json.Unmarshal([]byte(reply), &got); err != nil {
				t.Fatal(err)
			}
			if got["item_id"] != "item-linked" || got["sync_queued"] != true {
				t.Fatalf("reply %v", got)
			}
			if strings.Contains(reply, "access-sandbox-test") {
				t.Fatal("the access token was sent back")
			}

			ctx := context.Background()
			var stored []byte
			if err := s.DB.QueryRow(ctx, `SELECT access_token_encrypted FROM items WHERE item_id = 'item-linked'`).Scan(&stored); err != nil {
				t.Fatalf("item not stored: %v", err)
			}
			if strings.Contains(string(stored), "access-sandbox-test") {
				t.Fatal("the access token was stored in plain text")
			}
			var queued, audited int
			s.DB.QueryRow(ctx, `SELECT count(*) FROM sync_requests WHERE item_id = 'item-linked'`).Scan(&queued)
			s.DB.QueryRow(ctx, `SELECT count(*) FROM audit_log WHERE event_type = 'item_linked' AND detail->>'via' = $1`, route.via).Scan(&audited)
			if queued != 1 || audited != 1 {
				t.Fatalf("%d sync requests queued and %d audit rows, want 1 of each", queued, audited)
			}
		})
	}
}

// The item is stored by the time the sync is queued, so failing to queue it
// isn't a failed link. The reply says so, and the dashboard tells the user.
func TestLinkingStillSucceedsWhenTheFirstSyncCantBeQueued(t *testing.T) {
	s := newLinkServer(t)
	s.Syncs = failingRequester{}
	rec := post(t, s.Routes(), "/link/exchange", "", `{"public_token":"public-sandbox-test"}`)
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if got["status"] != "linked" || got["sync_queued"] != false {
		t.Fatalf("reply %v, want linked with sync_queued false", got)
	}
	var items int
	s.DB.QueryRow(context.Background(), `SELECT count(*) FROM items WHERE item_id = 'item-linked'`).Scan(&items)
	if items != 1 {
		t.Fatalf("%d items stored, want 1", items)
	}
}

// A script seeding an item waits for its data by syncing until some is
// stored. The queue may have synced the item first, so "stored" has to count
// what's there, not what this call added.
func TestSyncReportsWhatIsStoredNotOnlyWhatItAdded(t *testing.T) {
	s := newLinkServer(t)
	h := s.Routes()
	post(t, h, "/dev/sandbox-link", "", "")
	if _, err := SyncItemTransactions(context.Background(), s.Plaid, s.DB, "item-linked"); err != nil {
		t.Fatal(err) // the queue's sync
	}
	rec := post(t, h, "/dev/sync-transactions?item_id=item-linked", "", "")
	var got struct{ Added, Stored *int }
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("status %d: %v", rec.Code, err)
	}
	if got.Added == nil || got.Stored == nil || *got.Stored != 1 {
		t.Fatalf("reply %s, want added and stored, with stored 1", rec.Body)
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

// The deployment waits for this before it starts the intelligence service.
func TestHealthNeedsPostgres(t *testing.T) {
	s := newLinkServer(t)
	check := func() int {
		rec := httptest.NewRecorder()
		s.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
		return rec.Code
	}
	if got := check(); got != http.StatusNoContent {
		t.Errorf("with Postgres: %d, want 204", got)
	}
	s.DB.Close()
	if got := check(); got != http.StatusServiceUnavailable {
		t.Errorf("without Postgres: %d, want 503", got)
	}
}
