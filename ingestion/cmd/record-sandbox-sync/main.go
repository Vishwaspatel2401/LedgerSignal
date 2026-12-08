// Command record-sandbox-sync records real Plaid Sandbox /transactions/sync
// responses for the dynamic test user, so a test can replay them through the
// real sync code in CI (see internal/api/sync_recorded_test.go).
//
// Run from ingestion/, with PLAID_CLIENT_ID and PLAID_SECRET in .env:
//
//	go run ./cmd/record-sandbox-sync
//
// What it does, against real Plaid Sandbox:
//  1. Links a new Item as "user_transactions_dynamic".
//  2. Waits until Plaid has pulled the Item's full history, then pages
//     through every transaction from an empty cursor ("initial").
//  3. Calls /transactions/refresh, which in Sandbox creates new pending
//     transactions and posts earlier pending ones, waits until those changes
//     are visible, and pages through them ("after_refresh").
//  4. Syncs once more ("steady"), which should normally be empty.
//
// Every /transactions/sync response is saved byte for byte, with the cursor
// it was requested with. Nothing secret is saved: requests (which carry the
// access token) aren't recorded, only responses, and it's all Sandbox data.
// It's a dev tool, not part of the service.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/joho/godotenv"
	"github.com/plaid/plaid-go/v46/plaid"

	"ledgersignal/ingestion/internal/plaidclient"
)

const (
	username     = "user_transactions_dynamic"
	outputPath   = "internal/api/testdata/sandbox_dynamic_sync.json.gz"
	pollInterval = 3 * time.Second
	pollTimeout  = 3 * time.Minute
	refreshWait  = 45 * time.Second
	maxRefreshes = 4
)

// Recording is the file format the replay test reads.
type Recording struct {
	RecordedAt string  `json:"recorded_at"`
	Username   string  `json:"username"`
	Note       string  `json:"note"`
	Rounds     []Round `json:"rounds"`
}

// Round is one complete sync: every page from StartCursor until has_more is false.
type Round struct {
	Label       string `json:"label"`
	StartCursor string `json:"start_cursor"`
	Pages       []Page `json:"pages"`
}

// Page is one /transactions/sync response, exactly as Plaid sent it.
type Page struct {
	Cursor string          `json:"cursor"` // the cursor this page was requested with
	Status int             `json:"status"`
	Body   json.RawMessage `json:"body"`
}

// recorder is an http.RoundTripper that keeps the last /transactions/sync
// response it saw, along with the cursor from the request.
type recorder struct {
	base http.RoundTripper
	mu   sync.Mutex
	last Page
}

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path != "/transactions/sync" {
		return r.base.RoundTrip(req)
	}
	reqBody, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	req.Body = io.NopCloser(bytes.NewReader(reqBody))
	var parsed struct {
		Cursor string `json:"cursor"`
	}
	json.Unmarshal(reqBody, &parsed)

	resp, err := r.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	respBody, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(respBody))

	r.mu.Lock()
	r.last = Page{Cursor: parsed.Cursor, Status: resp.StatusCode, Body: json.RawMessage(respBody)}
	r.mu.Unlock()
	return resp, nil
}

func (r *recorder) lastPage() Page {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.last
}

// summary is the part of a sync response this tool looks at.
type summary struct {
	Status   string            `json:"transactions_update_status"`
	Added    []json.RawMessage `json:"added"`
	Modified []json.RawMessage `json:"modified"`
	Removed  []json.RawMessage `json:"removed"`
}

func summarize(p Page) summary {
	var s summary
	json.Unmarshal(p.Body, &s)
	return s
}

type tool struct {
	ctx         context.Context
	client      *plaid.APIClient
	rec         *recorder
	accessToken string
}

func main() {
	if err := godotenv.Load(".env"); err != nil {
		log.Fatal("run this from ingestion/, where .env lives: ", err)
	}
	if os.Getenv("PLAID_CLIENT_ID") == "" || os.Getenv("PLAID_SECRET") == "" {
		log.Fatal("PLAID_CLIENT_ID and PLAID_SECRET must be set in .env")
	}

	// plaidclient.NewClient always targets Sandbox. Wrap its HTTP transport
	// so every /transactions/sync response is captured on the way back.
	client := plaidclient.NewClient(os.Getenv("PLAID_CLIENT_ID"), os.Getenv("PLAID_SECRET"))
	rec := &recorder{base: http.DefaultTransport}
	client.GetConfig().HTTPClient.Transport = rec

	t := &tool{ctx: context.Background(), client: client, rec: rec}
	if err := t.run(); err != nil {
		log.Fatal(err)
	}
}

func (t *tool) run() error {
	publicToken, err := plaidclient.CreateSandboxPublicTokenForUser(t.ctx, t.client, username)
	if err != nil {
		return fmt.Errorf("create sandbox item: %w", err)
	}
	t.accessToken, _, err = plaidclient.ExchangePublicToken(t.ctx, t.client, publicToken)
	if err != nil {
		return fmt.Errorf("exchange public token: %w", err)
	}
	log.Printf("linked a new Sandbox item as %s", username)

	// Found in live runs: for this user, a sync stays empty even after
	// "HISTORICAL_UPDATE_COMPLETE", until a /transactions/refresh. And a
	// refresh doesn't always take effect: once the data appeared within 2
	// seconds, another time not within 3 minutes. So refresh, and refresh
	// again if nothing shows up (refreshUntil).
	log.Print("waiting for Plaid to finish pulling the item's history...")
	if err := t.pollUntil("", pollTimeout, func(s summary) bool { return s.Status == "HISTORICAL_UPDATE_COMPLETE" }); err != nil {
		return err
	}
	log.Print("refreshing, to make the starting transactions appear...")
	if err := t.refreshUntil("", func(s summary) bool { return len(s.Added) > 0 }); err != nil {
		return err
	}
	initial, err := t.round("initial", "")
	if err != nil {
		return err
	}
	cursor1 := lastCursor(initial)

	// Wait specifically for a removal: that's how a pending transaction
	// posting shows up in a sync (pending ID removed, posted one added).
	log.Print("refreshing again, so pending transactions post...")
	if err := t.refreshUntil(cursor1, func(s summary) bool { return len(s.Removed) > 0 }); err != nil {
		return err
	}
	afterRefresh, err := t.round("after_refresh", cursor1)
	if err != nil {
		return err
	}

	steady, err := t.round("steady", lastCursor(afterRefresh))
	if err != nil {
		return err
	}

	recording := Recording{
		RecordedAt: time.Now().UTC().Format(time.RFC3339),
		Username:   username,
		Note:       "Real Plaid Sandbox /transactions/sync responses, recorded by cmd/record-sandbox-sync. Replayed by internal/api/sync_recorded_test.go.",
		Rounds:     []Round{initial, afterRefresh, steady},
	}
	// Compact and gzipped: the raw responses are about 500 KB of JSON, and
	// nobody reads this file by hand; the replay test does. To look inside:
	//   gunzip -c internal/api/testdata/sandbox_dynamic_sync.json.gz | jq .
	raw, err := json.Marshal(recording)
	if err != nil {
		return err
	}
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write(raw)
	if err := zw.Close(); err != nil {
		return err
	}
	out := gz.Bytes()
	if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(outputPath, out, 0o644); err != nil {
		return err
	}
	log.Printf("wrote %s (%d bytes, %d uncompressed)", outputPath, len(out), len(raw))
	return nil
}

// refreshUntil calls /transactions/refresh, then polls; if done isn't
// satisfied within refreshWait, it refreshes again, up to maxRefreshes times.
func (t *tool) refreshUntil(cursor string, done func(summary) bool) error {
	for i := 1; i <= maxRefreshes; i++ {
		log.Printf("  /transactions/refresh (%d of %d)", i, maxRefreshes)
		if err := plaidclient.RefreshTransactions(t.ctx, t.client, t.accessToken); err != nil {
			return fmt.Errorf("refresh: %w", err)
		}
		if err := t.pollUntil(cursor, refreshWait, done); err == nil {
			return nil
		}
	}
	return fmt.Errorf("nothing changed after %d refreshes", maxRefreshes)
}

// pollUntil requests a single page from cursor every few seconds until done
// says the response is ready, or timeout passes. These polling responses
// aren't recorded.
func (t *tool) pollUntil(cursor string, timeout time.Duration, done func(summary) bool) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_, err := plaidclient.SyncTransactionsPage(t.ctx, t.client, t.accessToken, cursor)
		if err != nil && !errors.Is(err, plaidclient.ErrSyncMutation) {
			return fmt.Errorf("poll sync: %w", err)
		}
		s := summarize(t.rec.lastPage())
		log.Printf("  status=%s added=%d modified=%d removed=%d", s.Status, len(s.Added), len(s.Modified), len(s.Removed))
		if err == nil && done(s) {
			return nil
		}
		time.Sleep(pollInterval)
	}
	return fmt.Errorf("gave up after %s", timeout)
}

// round pages from startCursor until has_more is false, recording every
// page. On a mutation during pagination it starts the round again from
// startCursor, as Plaid requires.
func (t *tool) round(label, startCursor string) (Round, error) {
	for attempt := 1; attempt <= 3; attempt++ {
		r := Round{Label: label, StartCursor: startCursor}
		cursor := startCursor
		restarted := false
		for {
			page, err := plaidclient.SyncTransactionsPage(t.ctx, t.client, t.accessToken, cursor)
			if errors.Is(err, plaidclient.ErrSyncMutation) {
				log.Printf("  %s: mutation during pagination, restarting the round", label)
				restarted = true
				break
			}
			if err != nil {
				return Round{}, fmt.Errorf("%s: sync: %w", label, err)
			}
			r.Pages = append(r.Pages, t.rec.lastPage())
			s := summarize(t.rec.lastPage())
			log.Printf("  %s page %d: added=%d modified=%d removed=%d has_more=%v",
				label, len(r.Pages), len(s.Added), len(s.Modified), len(s.Removed), page.HasMore)
			cursor = page.NextCursor
			if !page.HasMore {
				break
			}
		}
		if !restarted {
			return r, nil
		}
	}
	return Round{}, fmt.Errorf("%s: kept hitting mutations during pagination", label)
}

func lastCursor(r Round) string {
	var body struct {
		NextCursor string `json:"next_cursor"`
	}
	json.Unmarshal(r.Pages[len(r.Pages)-1].Body, &body)
	return body.NextCursor
}
