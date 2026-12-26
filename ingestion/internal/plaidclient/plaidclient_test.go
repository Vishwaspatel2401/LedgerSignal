package plaidclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/plaid/plaid-go/v46/plaid"
)

// newTestClient builds a real *plaid.APIClient, but points it at a local
// httptest server instead of Plaid's actual Sandbox — so these tests exercise
// the genuine HTTP request/response handling in the plaid-go SDK, without any
// network call ever leaving this machine. plaid-go's Configuration.Servers is
// just a list of base URLs it's willing to call, so overwriting it here is
// the only "trick" involved; everything else about the client is real.
func newTestClient(t *testing.T, handler http.HandlerFunc) *plaid.APIClient {
	t.Helper()

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close) // shuts the fake server down when this test finishes

	configuration := plaid.NewConfiguration()
	configuration.Servers = plaid.ServerConfigurations{
		{URL: server.URL},
	}
	return plaid.NewAPIClient(configuration)
}

// jsonHandler is a small helper for tests that only need to return one canned
// JSON response, regardless of what request came in.
func jsonHandler(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		w.Write([]byte(body))
	}
}

func TestNewClient_AttachesAuthHeaders(t *testing.T) {
	var gotClientID, gotSecret string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotClientID = r.Header.Get("PLAID-CLIENT-ID")
		gotSecret = r.Header.Get("PLAID-SECRET")
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"link_token":"test-token"}`))
	}))
	t.Cleanup(server.Close)

	// Build the client the real way — through NewClient — then point it at
	// the fake server afterward, so this test proves NewClient itself wires
	// the headers correctly, not just that headers CAN be set.
	client := NewClient("test-client-id", "test-secret")
	client.GetConfig().Servers = plaid.ServerConfigurations{{URL: server.URL}}

	if _, err := CreateLinkToken(context.Background(), client, ""); err != nil {
		t.Fatalf("CreateLinkToken returned an error: %v", err)
	}

	if gotClientID != "test-client-id" {
		t.Errorf("expected PLAID-CLIENT-ID header %q, got %q", "test-client-id", gotClientID)
	}
	if gotSecret != "test-secret" {
		t.Errorf("expected PLAID-SECRET header %q, got %q", "test-secret", gotSecret)
	}
}

func TestCreateLinkToken_Success(t *testing.T) {
	client := newTestClient(t, jsonHandler(http.StatusOK, `{"link_token":"link-sandbox-abc123"}`))

	got, err := CreateLinkToken(context.Background(), client, "")
	if err != nil {
		t.Fatalf("CreateLinkToken returned an error: %v", err)
	}
	if got != "link-sandbox-abc123" {
		t.Errorf("expected link_token %q, got %q", "link-sandbox-abc123", got)
	}
}

func TestCreateLinkToken_PropagatesServerError(t *testing.T) {
	client := newTestClient(t, jsonHandler(http.StatusInternalServerError, `{"error_message":"boom"}`))

	if _, err := CreateLinkToken(context.Background(), client, ""); err == nil {
		t.Fatal("expected CreateLinkToken to return an error on a 500 response, got nil")
	}
}

func TestExchangePublicToken_Success(t *testing.T) {
	client := newTestClient(t, jsonHandler(http.StatusOK, `{"access_token":"access-sandbox-xyz","item_id":"item-abc"}`))

	accessToken, itemID, err := ExchangePublicToken(context.Background(), client, "public-sandbox-123")
	if err != nil {
		t.Fatalf("ExchangePublicToken returned an error: %v", err)
	}
	if accessToken != "access-sandbox-xyz" {
		t.Errorf("expected access_token %q, got %q", "access-sandbox-xyz", accessToken)
	}
	if itemID != "item-abc" {
		t.Errorf("expected item_id %q, got %q", "item-abc", itemID)
	}
}

func TestCreateSandboxPublicToken_Success(t *testing.T) {
	client := newTestClient(t, jsonHandler(http.StatusOK, `{"public_token":"public-sandbox-999"}`))

	got, err := CreateSandboxPublicToken(context.Background(), client, "")
	if err != nil {
		t.Fatalf("CreateSandboxPublicToken returned an error: %v", err)
	}
	if got != "public-sandbox-999" {
		t.Errorf("expected public_token %q, got %q", "public-sandbox-999", got)
	}
}

func TestSyncTransactionsPage_ReturnsWholePage(t *testing.T) {
	var gotBody map[string]interface{}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{
			"added": [
				{"account_id": "acct-1", "transaction_id": "txn-new", "amount": 5.4, "iso_currency_code": "USD", "date": "2026-08-12", "name": "Uber", "pending": false}
			],
			"modified": [
				{"account_id": "acct-1", "transaction_id": "txn-changed", "amount": 12.0, "iso_currency_code": "USD", "date": "2026-08-10", "name": "Hotel", "pending": false}
			],
			"removed": [
				{"account_id": "acct-1", "transaction_id": "txn-gone"}
			],
			"next_cursor": "cursor-2",
			"has_more": true,
			"request_id": "req-1"
		}`))
	})

	page, err := SyncTransactionsPage(context.Background(), client, "access-sandbox-xyz", "cursor-1")
	if err != nil {
		t.Fatalf("SyncTransactionsPage returned an error: %v", err)
	}

	// The request must carry the cursor we passed in and ask for the biggest page.
	if gotBody["cursor"] != "cursor-1" {
		t.Errorf("expected request cursor %q, got %v", "cursor-1", gotBody["cursor"])
	}
	if gotBody["count"] != float64(syncPageSize) {
		t.Errorf("expected request count %d, got %v", syncPageSize, gotBody["count"])
	}

	// All three lists and both paging fields must come back, not just `added`.
	if len(page.Added) != 1 || page.Added[0].GetTransactionId() != "txn-new" {
		t.Errorf("unexpected added: %+v", page.Added)
	}
	if len(page.Modified) != 1 || page.Modified[0].GetTransactionId() != "txn-changed" {
		t.Errorf("unexpected modified: %+v", page.Modified)
	}
	if len(page.Removed) != 1 || page.Removed[0].GetTransactionId() != "txn-gone" {
		t.Errorf("unexpected removed: %+v", page.Removed)
	}
	if page.NextCursor != "cursor-2" {
		t.Errorf("expected next cursor %q, got %q", "cursor-2", page.NextCursor)
	}
	if !page.HasMore {
		t.Error("expected has_more to be true")
	}
}

func TestSyncTransactionsPage_FirstSyncSendsNoCursor(t *testing.T) {
	var gotBody map[string]interface{}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"added": [], "modified": [], "removed": [], "next_cursor": "cursor-1", "has_more": false, "request_id": "req-1"}`))
	})

	if _, err := SyncTransactionsPage(context.Background(), client, "access-sandbox-xyz", ""); err != nil {
		t.Fatalf("SyncTransactionsPage returned an error: %v", err)
	}
	if _, sent := gotBody["cursor"]; sent {
		t.Errorf("expected no cursor on a first sync, got %v", gotBody["cursor"])
	}
}

func TestSyncTransactionsPage_MutationDuringPagination(t *testing.T) {
	client := newTestClient(t, jsonHandler(http.StatusBadRequest, `{
		"error_type": "TRANSACTIONS_ERROR",
		"error_code": "TRANSACTIONS_SYNC_MUTATION_DURING_PAGINATION",
		"error_message": "Underlying transaction data changed since last page was fetched. Please restart pagination from last update.",
		"display_message": null,
		"request_id": "req-1"
	}`))

	_, err := SyncTransactionsPage(context.Background(), client, "access-sandbox-xyz", "cursor-1")
	if !errors.Is(err, ErrSyncMutation) {
		t.Fatalf("expected ErrSyncMutation, got %v", err)
	}
}

func TestSyncTransactionsPage_OtherErrorsAreNotMutation(t *testing.T) {
	client := newTestClient(t, jsonHandler(http.StatusBadRequest, `{
		"error_type": "ITEM_ERROR",
		"error_code": "ITEM_LOGIN_REQUIRED",
		"error_message": "the login details of this item have changed",
		"display_message": null,
		"request_id": "req-1"
	}`))

	_, err := SyncTransactionsPage(context.Background(), client, "access-sandbox-xyz", "cursor-1")
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if errors.Is(err, ErrSyncMutation) {
		t.Fatal("ITEM_LOGIN_REQUIRED must not be treated as a mutation during pagination")
	}
}

func TestUpdateWebhook_Success(t *testing.T) {
	var gotBody map[string]interface{}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"item":{},"request_id":"req-1"}`))
	})

	err := UpdateWebhook(context.Background(), client, "access-sandbox-xyz", "https://example.ngrok-free.dev/webhooks/plaid")
	if err != nil {
		t.Fatalf("UpdateWebhook returned an error: %v", err)
	}
	if gotBody["webhook"] != "https://example.ngrok-free.dev/webhooks/plaid" {
		t.Errorf("expected request body to include the new webhook URL, got %v", gotBody["webhook"])
	}
}

func TestFireSandboxWebhook_Success(t *testing.T) {
	var gotBody map[string]interface{}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"webhook_fired":true}`))
	})

	err := FireSandboxWebhook(context.Background(), client, "access-sandbox-xyz", "SYNC_UPDATES_AVAILABLE")
	if err != nil {
		t.Fatalf("FireSandboxWebhook returned an error: %v", err)
	}
	if gotBody["webhook_code"] != "SYNC_UPDATES_AVAILABLE" {
		t.Errorf("expected webhook_code %q in request body, got %v", "SYNC_UPDATES_AVAILABLE", gotBody["webhook_code"])
	}
}

func TestCreateSandboxPublicTokenForUser_SendsUsernameOverride(t *testing.T) {
	var gotBody map[string]interface{}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"public_token":"public-sandbox-dyn","request_id":"req-1"}`))
	})

	token, err := CreateSandboxPublicTokenForUser(context.Background(), client, "user_transactions_dynamic")
	if err != nil {
		t.Fatalf("CreateSandboxPublicTokenForUser returned an error: %v", err)
	}
	if token != "public-sandbox-dyn" {
		t.Errorf("expected public token %q, got %q", "public-sandbox-dyn", token)
	}
	options, _ := gotBody["options"].(map[string]interface{})
	if options["override_username"] != "user_transactions_dynamic" {
		t.Errorf("expected override_username in options, got %v", gotBody["options"])
	}
	if options["override_password"] == "" || options["override_password"] == nil {
		t.Errorf("expected a non-blank override_password, got %v", options["override_password"])
	}
}

// Plaid takes a custom user's account as JSON in the password field, and
// makes up its own transactions if it can't read it, so a mistake in the
// shape wouldn't show up as an error.
func TestCreateCustomSandboxPublicToken_SendsTheAccountAsThePassword(t *testing.T) {
	var body struct {
		InstitutionID string `json:"institution_id"`
		Options       struct {
			Username string `json:"override_username"`
			Password string `json:"override_password"`
		} `json:"options"`
	}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"public_token":"public-sandbox-custom","request_id":"req-1"}`))
	})

	token, err := CreateCustomSandboxPublicToken(context.Background(), client, 3800, []CustomSandboxTransaction{
		{DateTransacted: "2026-11-01", DatePosted: "2026-11-02", Amount: -1200.5, Description: "Acme Payroll"},
	}, "")
	if err != nil || token != "public-sandbox-custom" {
		t.Fatalf("token %q, error %v", token, err)
	}
	if body.InstitutionID != "ins_109508" || body.Options.Username != "user_custom" {
		t.Errorf("institution %q, username %q", body.InstitutionID, body.Options.Username)
	}
	want := `{"override_accounts":[{"meta":{"name":"Custom Checking"},"starting_balance":3800,"subtype":"checking",` +
		`"transactions":[{"date_transacted":"2026-11-01","date_posted":"2026-11-02","amount":-1200.5,"description":"Acme Payroll"}],` +
		`"type":"depository"}]}`
	if body.Options.Password != want {
		t.Errorf("account sent as\n%s\nwant\n%s", body.Options.Password, want)
	}
}

func TestRefreshTransactions_SendsAccessToken(t *testing.T) {
	var gotPath string
	var gotBody map[string]interface{}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"request_id":"req-1"}`))
	})

	if err := RefreshTransactions(context.Background(), client, "access-sandbox-xyz"); err != nil {
		t.Fatalf("RefreshTransactions returned an error: %v", err)
	}
	if gotPath != "/transactions/refresh" {
		t.Errorf("expected a call to /transactions/refresh, got %s", gotPath)
	}
	if gotBody["access_token"] != "access-sandbox-xyz" {
		t.Errorf("expected access_token in body, got %v", gotBody["access_token"])
	}
}

func TestCreateLinkToken_AsksFor180DaysOfHistory(t *testing.T) {
	var got struct {
		Transactions struct {
			DaysRequested int `json:"days_requested"`
		} `json:"transactions"`
	}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decoding the request: %v", err)
		}
		jsonHandler(http.StatusOK, `{"link_token":"test-token"}`)(w, r)
	})

	if _, err := CreateLinkToken(context.Background(), client, ""); err != nil {
		t.Fatalf("CreateLinkToken: %v", err)
	}
	if got.Transactions.DaysRequested != 180 {
		t.Errorf("days_requested = %d, want 180", got.Transactions.DaysRequested)
	}
}

// An item keeps the webhook URL it was linked with, so leaving it out means a
// deployed service never hears about that item again after its first sync.
func TestNewItemsGetTheWebhookURL(t *testing.T) {
	const hook = "https://demo.test/webhooks/plaid"
	var got struct {
		Webhook string `json:"webhook"`
		Options struct {
			Webhook string `json:"webhook"`
		} `json:"options"`
	}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		got.Webhook, got.Options.Webhook = "", ""
		json.NewDecoder(r.Body).Decode(&got)
		jsonHandler(http.StatusOK, `{"link_token":"l","public_token":"p"}`)(w, r)
	})
	ctx := context.Background()

	for _, want := range []string{hook, ""} {
		if _, err := CreateLinkToken(ctx, client, want); err != nil || got.Webhook != want {
			t.Errorf("link token: webhook %q, want %q (error %v)", got.Webhook, want, err)
		}
		if _, err := CreateSandboxPublicToken(ctx, client, want); err != nil || got.Options.Webhook != want {
			t.Errorf("sandbox item: webhook %q, want %q (error %v)", got.Options.Webhook, want, err)
		}
		if _, err := CreateCustomSandboxPublicToken(ctx, client, 1, nil, want); err != nil || got.Options.Webhook != want {
			t.Errorf("custom sandbox item: webhook %q, want %q (error %v)", got.Options.Webhook, want, err)
		}
	}
}
