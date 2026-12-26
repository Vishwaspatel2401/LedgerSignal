package demo

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/plaid/plaid-go/v46/plaid"

	"ledgersignal/ingestion/internal/api"
	"ledgersignal/ingestion/internal/audit"
	"ledgersignal/ingestion/internal/plaidclient"
	"ledgersignal/ingestion/internal/syncqueue"
	"ledgersignal/ingestion/internal/testdb"
)

func TestDayFitsOneCallAndDependsOnlyOnTheDate(t *testing.T) {
	for n := 0; n < 800; n++ {
		day := epoch.AddDate(0, 0, n)
		got := Day(day)
		if len(got) == 0 || len(got) > plaidclient.MaxTransactionsPerAdd {
			t.Fatalf("%s has %d transactions", day.Format(time.DateOnly), len(got))
		}
		for _, txn := range got {
			if txn.DateTransacted != day.Format(time.DateOnly) || txn.DatePosted != txn.DateTransacted {
				t.Fatalf("%s has a transaction dated %s", day.Format(time.DateOnly), txn.DateTransacted)
			}
		}
		if !reflect.DeepEqual(got, Day(day)) {
			t.Fatalf("%s came out differently the second time", day.Format(time.DateOnly))
		}
	}
}

// fakePlaid keeps one item's transactions, and syncs them with the cursor
// being how many have been sent.
type fakePlaid struct {
	mu           sync.Mutex
	transactions []plaidclient.CustomSandboxTransaction
	notReady     int    // how many syncs come back empty first, as Plaid's do for a new item
	onWebhook    func() // what firing the webhook does
}

func (f *fakePlaid) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var body struct {
		Options struct {
			Password string `json:"override_password"`
		} `json:"options"`
		Transactions []plaidclient.CustomSandboxTransaction `json:"transactions"`
		Cursor       string                                 `json:"cursor"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	reply := map[string]any{"request_id": "r"}
	switch r.URL.Path {
	case "/sandbox/public_token/create":
		var user struct {
			Accounts []struct {
				Transactions []plaidclient.CustomSandboxTransaction `json:"transactions"`
			} `json:"override_accounts"`
		}
		json.Unmarshal([]byte(body.Options.Password), &user)
		f.transactions = user.Accounts[0].Transactions
		reply["public_token"] = "public"
	case "/item/public_token/exchange":
		reply["access_token"], reply["item_id"] = "access", "demo-item"
	case "/sandbox/transactions/create":
		f.transactions = append(f.transactions, body.Transactions...)
	case "/sandbox/item/fire_webhook":
		f.onWebhook()
		reply["webhook_fired"] = true
	case "/transactions/sync":
		sent, _ := strconv.Atoi(body.Cursor)
		ready := f.transactions
		if f.notReady > 0 {
			f.notReady--
			ready = nil
		}
		added := []any{}
		for i, txn := range ready[min(sent, len(ready)):] {
			added = append(added, map[string]any{
				"account_id": "acct", "transaction_id": fmt.Sprintf("txn-%d", sent+i), "amount": txn.Amount,
				"iso_currency_code": "USD", "date": txn.DatePosted, "name": txn.Description, "pending": false,
			})
		}
		reply["added"], reply["modified"], reply["removed"] = added, []any{}, []any{}
		reply["next_cursor"], reply["has_more"] = strconv.Itoa(sent+len(added)), false
	default:
		w.WriteHeader(http.StatusNotFound)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(reply)
}

// newJob sets up the job, the fake Plaid and, standing in for the running
// ingestion service, a queue whose workers do the real sync.
func newJob(t *testing.T) (*Job, *fakePlaid) {
	key := make([]byte, 32)
	rand.Read(key)
	t.Setenv("ENCRYPTION_KEY", base64.StdEncoding.EncodeToString(key))

	fake := &fakePlaid{notReady: 2}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	client := plaidclient.NewClient("id", "secret")
	client.GetConfig().Servers = plaid.ServerConfigurations{{URL: server.URL}}

	ctx, cancel := context.WithCancel(context.Background())
	db := testdb.NewSchema(t, ctx)
	t.Cleanup(cancel) // before the schema is dropped
	service := syncqueue.New(db, func(ctx context.Context, itemID string) error {
		_, err := api.SyncItemTransactions(ctx, client, db, itemID)
		return err
	})
	service.Run(ctx)
	fake.onWebhook = func() { service.Request(ctx, "demo-item") }

	return &Job{
		Server: api.NewServer(client, db, syncqueue.New(db, nil), audit.NewLogger(db)),
		Today:  time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC),
		Wait:   10 * time.Second,
		Poll:   20 * time.Millisecond,
	}, fake
}

// wantEveryDay checks every day in the demo's life is stored, once.
func wantEveryDay(t *testing.T, job *Job, from, to time.Time) {
	t.Helper()
	for day := from; !day.After(to); day = day.AddDate(0, 0, 1) {
		var stored int
		if err := job.Server.DB.QueryRow(context.Background(),
			"SELECT count(*) FROM transactions WHERE transaction_date = $1", day).Scan(&stored); err != nil {
			t.Fatal(err)
		}
		if stored != len(Day(day)) {
			t.Errorf("%s: %d transactions stored, want %d", day.Format(time.DateOnly), stored, len(Day(day)))
		}
	}
}

func TestRunLinksOnceThenFillsInEveryMissedDay(t *testing.T) {
	ctx := context.Background()
	job, _ := newJob(t)
	today := job.Today.Truncate(24 * time.Hour)
	start := today.AddDate(0, 0, -historyDays)

	// The first night, and the same night again: no day is added twice.
	for range 2 {
		if err := job.Run(ctx); err != nil {
			t.Fatal(err)
		}
		wantEveryDay(t, job, start, today)
	}

	// Back after three nights off, now with a webhook address.
	job.Server.WebhookURL = "https://demo.test/webhooks/plaid"
	job.Today = job.Today.AddDate(0, 0, 4)
	if err := job.Run(ctx); err != nil {
		t.Fatal(err)
	}
	wantEveryDay(t, job, start, today.AddDate(0, 0, 4))

	var items int
	job.Server.DB.QueryRow(ctx, "SELECT count(*) FROM items WHERE demo").Scan(&items)
	if items != 1 {
		t.Errorf("%d demo items, want 1", items)
	}
}

// A webhook that never comes must not leave the demo stale, and must not pass
// as a good night either.
func TestRunReportsAWebhookThatNeverArrives(t *testing.T) {
	job, fake := newJob(t)
	if err := job.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The first night may have asked for one sync more than it needed. Left
	// waiting, it would bring the new day in without the webhook.
	for waiting := 1; waiting > 0; time.Sleep(20 * time.Millisecond) {
		if err := job.Server.DB.QueryRow(context.Background(), "SELECT count(*) FROM sync_requests").Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	fake.onWebhook = func() {}
	job.Server.WebhookURL = "https://demo.test/webhooks/plaid"
	job.Today = job.Today.AddDate(0, 0, 1)
	job.Wait = time.Second

	if err := job.Run(context.Background()); !errors.Is(err, ErrWebhookMissing) {
		t.Fatalf("got %v, want ErrWebhookMissing", err)
	}
	today := job.Today.Truncate(24 * time.Hour)
	wantEveryDay(t, job, today, today)
}
