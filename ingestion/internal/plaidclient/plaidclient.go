// Package plaidclient wraps every direct call to the Plaid SDK.
// Nothing outside this package should ever call the plaid-go library directly —
// this is the ONE place that knows Plaid's API shape, so if Plaid changes something,
// only this file needs to change.
package plaidclient

import (
	"context" // context.Context carries request-scoped data (like cancellation signals) through calls
	"encoding/json"
	"errors"
	"net/http"
	"time"

	// This is Plaid's official Go SDK — a third-party dependency we `go get`-ed earlier.
	"github.com/plaid/plaid-go/v46/plaid"
)

// plaidRequestTimeout caps how long any single call to Plaid is allowed to
// take. Without this, the SDK's underlying http.Client has no timeout at
// all — one slow or stuck Plaid response (seen in practice against Sandbox
// when a custom test user's transaction list is large) hangs the calling
// goroutine forever instead of returning an error the caller can retry.
const plaidRequestTimeout = 30 * time.Second

// NewClient builds and configures a Plaid API client, ready to make calls.
// It takes the Client ID and Secret as plain arguments rather than reading env vars itself —
// that keeps this function reusable/testable without depending on global environment state.
func NewClient(clientID, secret string) *plaid.APIClient {
	// plaid.NewConfiguration() creates a blank configuration object we then customize below.
	configuration := plaid.NewConfiguration()
	configuration.HTTPClient = &http.Client{Timeout: plaidRequestTimeout}

	// Plaid authenticates every request using these two HTTP headers.
	// AddDefaultHeader means "attach this header to every request this client ever makes."
	configuration.AddDefaultHeader("PLAID-CLIENT-ID", clientID)
	configuration.AddDefaultHeader("PLAID-SECRET", secret)

	// Tells the client to talk to Plaid's Sandbox environment (fake banks, fake data)
	// instead of Production. This is the one line that would change to go live for real.
	configuration.UseEnvironment(plaid.Sandbox)

	// plaid.NewAPIClient builds the actual client object using the configuration above,
	// and we return a pointer to it (*plaid.APIClient) so callers can reuse the same
	// client instance for every request, instead of rebuilding it each time.
	return plaid.NewAPIClient(configuration)
}

// UseServer points the client at baseURL instead of Plaid. Only for drills
// that run the real service against a fake Plaid (cmd/webhook-drill sets
// PLAID_API_URL); never set in normal use.
func UseServer(client *plaid.APIClient, baseURL string) {
	client.GetConfig().Servers = plaid.ServerConfigurations{{URL: baseURL}}
}

// CreateLinkToken asks Plaid for a link_token — the token a frontend uses to open
// Plaid Link and start a bank-connection flow.
func CreateLinkToken(ctx context.Context, client *plaid.APIClient) (string, error) {
	// This struct just identifies which user is linking an account, from Plaid's point of view.
	// In a real multi-user app, "dev-user-1" would instead be the real logged-in user's ID.
	user := plaid.LinkTokenCreateRequestUser{
		ClientUserId: "dev-user-1",
	}

	// plaid.NewLinkTokenCreateRequest builds the request body Plaid expects:
	// a display name for your app, a language code, and which countries to support.
	request := plaid.NewLinkTokenCreateRequest(
		"LedgerSignal",
		"en",
		[]plaid.CountryCode{plaid.COUNTRYCODE_US}, // a slice containing just one country code
	)

	// These two lines attach extra fields onto the request object we just built,
	// using "setter" methods (Go's SDK convention, since Go doesn't have named/optional
	// constructor arguments like some other languages).
	request.SetUser(user)
	request.SetProducts([]plaid.Products{plaid.PRODUCTS_TRANSACTIONS})

	// This is a "method chain" — each `.` calls another method on the result of the last one.
	// Read top to bottom: get the LinkTokenCreate call builder, attach our request to it,
	// then Execute() actually sends the HTTP request to Plaid and waits for the response.
	// It returns three things: the parsed response, the raw HTTP response (ignored via `_`),
	// and an error.
	resp, _, err := client.PlaidApi.LinkTokenCreate(ctx).
		LinkTokenCreateRequest(*request).
		Execute()
	if err != nil {
		// On failure, return an empty string alongside the error — the caller must check
		// the error before ever trusting the string.
		return "", err
	}

	// resp.GetLinkToken() reads the link_token field out of Plaid's response struct.
	return resp.GetLinkToken(), nil
}

// ExchangePublicToken takes a public_token (short-lived, from a completed Link flow)
// and exchanges it for a permanent access_token + item_id.
// Named return values `(accessToken, itemID string, err error)` mean the function
// signature itself documents what each returned value represents.
func ExchangePublicToken(ctx context.Context, client *plaid.APIClient, publicToken string) (accessToken, itemID string, err error) {
	resp, _, err := client.PlaidApi.ItemPublicTokenExchange(ctx).
		ItemPublicTokenExchangeRequest(
			// plaid.NewItemPublicTokenExchangeRequest builds the request body containing
			// the public_token. The `*` dereferences the pointer it returns, since the
			// method call here expects the actual struct value, not a pointer to it.
			*plaid.NewItemPublicTokenExchangeRequest(publicToken),
		).Execute()
	if err != nil {
		// Three-value return: on error, give back empty strings for both tokens plus the error.
		return "", "", err
	}
	// Pull both fields out of the response and return them together.
	return resp.GetAccessToken(), resp.GetItemId(), nil
}

// CreateSandboxPublicToken simulates a completed Link flow entirely on Plaid's side —
// no real bank login, no frontend needed. Sandbox-only; this endpoint doesn't exist in Production.
func CreateSandboxPublicToken(ctx context.Context, client *plaid.APIClient) (string, error) {
	resp, _, err := client.PlaidApi.SandboxPublicTokenCreate(ctx).
		SandboxPublicTokenCreateRequest(
			*plaid.NewSandboxPublicTokenCreateRequest(
				"ins_109508", // Plaid's canonical Sandbox test bank
				[]plaid.Products{plaid.PRODUCTS_TRANSACTIONS}, // which Plaid products to simulate
			),
		).Execute()
	if err != nil {
		return "", err
	}
	return resp.GetPublicToken(), nil
}

// CreateSandboxPublicTokenForUser is CreateSandboxPublicToken for one of
// Plaid's special Sandbox test users, such as "user_transactions_dynamic",
// whose transactions change each time RefreshTransactions is called. Those
// users accept any non-blank password.
func CreateSandboxPublicTokenForUser(ctx context.Context, client *plaid.APIClient, username string) (string, error) {
	options := plaid.NewSandboxPublicTokenCreateRequestOptions()
	options.SetOverrideUsername(username)
	options.SetOverridePassword("pass_good")

	request := plaid.NewSandboxPublicTokenCreateRequest(
		"ins_109508", // First Platypus Bank: a non-OAuth test bank, so the override is honoured
		[]plaid.Products{plaid.PRODUCTS_TRANSACTIONS},
	)
	request.SetOptions(*options)

	resp, _, err := client.PlaidApi.SandboxPublicTokenCreate(ctx).
		SandboxPublicTokenCreateRequest(*request).
		Execute()
	if err != nil {
		return "", err
	}
	return resp.GetPublicToken(), nil
}

// RefreshTransactions asks Plaid to check the bank for new transactions now,
// instead of waiting for its regular schedule. In Sandbox, for the
// "user_transactions_dynamic" user, this creates new pending transactions
// and posts earlier pending ones, which is how we test pending -> posted
// against real Plaid.
func RefreshTransactions(ctx context.Context, client *plaid.APIClient, accessToken string) error {
	_, _, err := client.PlaidApi.TransactionsRefresh(ctx).
		TransactionsRefreshRequest(*plaid.NewTransactionsRefreshRequest(accessToken)).
		Execute()
	return err
}

// CustomSandboxTransaction describes one transaction to seed into a Plaid
// Sandbox custom test user's account. Field names/shapes mirror what Plaid's
// Sandbox Custom Users feature expects in its JSON config — see
// https://plaid.com/docs/sandbox/user-custom/.
type CustomSandboxTransaction struct {
	DateTransacted string `json:"date_transacted"` // YYYY-MM-DD
	DatePosted     string `json:"date_posted"`     // YYYY-MM-DD
	// Plaid's sign convention: positive = money leaving the account (a debit),
	// negative = money coming in (a credit/deposit) — so a salary or gig
	// payment should be passed as a negative amount.
	Amount      float64 `json:"amount"`
	Description string  `json:"description"` // raw merchant/description text
}

// CreateCustomSandboxPublicToken is CreateSandboxPublicToken's sibling for
// when the built-in `user_good` test user's fixed, unvarying transaction set
// isn't enough — e.g. testing salary/gig-income detection, which no default
// Sandbox user has any examples of. It seeds a single custom checking account
// with exactly the transactions passed in, via Plaid's Sandbox Custom Users
// feature (override_username: "user_custom" plus a JSON-stringified account
// config passed as override_password). Unlike hand-written synthetic eval
// data, this flows through the real Plaid API and the real ingestion
// pipeline behind it.
func CreateCustomSandboxPublicToken(ctx context.Context, client *plaid.APIClient, startingBalance float64, transactions []CustomSandboxTransaction) (string, error) {
	config := map[string]any{
		"override_accounts": []map[string]any{
			{
				"type":             "depository",
				"subtype":          "checking",
				"starting_balance": startingBalance,
				"meta": map[string]any{
					"name": "Custom Checking",
				},
				"transactions": transactions,
			},
		},
	}

	configJSON, err := json.Marshal(config)
	if err != nil {
		return "", err
	}

	options := plaid.NewSandboxPublicTokenCreateRequestOptions()
	options.SetOverrideUsername("user_custom")
	options.SetOverridePassword(string(configJSON))

	request := plaid.NewSandboxPublicTokenCreateRequest(
		"ins_109508",
		[]plaid.Products{plaid.PRODUCTS_TRANSACTIONS},
	)
	request.SetOptions(*options)

	resp, _, err := client.PlaidApi.SandboxPublicTokenCreate(ctx).
		SandboxPublicTokenCreateRequest(*request).
		Execute()
	if err != nil {
		return "", err
	}
	return resp.GetPublicToken(), nil
}

// SyncPage is one page of Plaid's /transactions/sync response: everything
// that changed since the cursor we sent, plus the cursor to send next time.
type SyncPage struct {
	Added      []plaid.Transaction
	Modified   []plaid.Transaction
	Removed    []plaid.RemovedTransaction
	NextCursor string
	HasMore    bool
}

// ErrSyncMutation means the item's transactions changed while we were paging
// through them. The caller must throw away the pages it has fetched and
// restart from the cursor it started with, not from the latest page's cursor.
var ErrSyncMutation = errors.New("transactions changed during pagination; restart from the original cursor")

// syncPageSize is the largest page Plaid allows (the default is 100).
// Bigger pages mean fewer round trips for an item with a long history.
const syncPageSize = 500

// SyncTransactionsPage fetches one page of changes after `cursor`. An empty
// cursor means "never synced": Plaid starts from the beginning of the item's
// history. Callers loop, passing NextCursor back in, until HasMore is false.
func SyncTransactionsPage(ctx context.Context, client *plaid.APIClient, accessToken, cursor string) (SyncPage, error) {
	request := plaid.NewTransactionsSyncRequest(accessToken)
	if cursor != "" {
		request.SetCursor(cursor)
	}
	request.SetCount(syncPageSize)

	resp, _, err := client.PlaidApi.TransactionsSync(ctx).
		TransactionsSyncRequest(*request).
		Execute()
	if err != nil {
		// Turn this one Plaid error code into a sentinel error the caller can
		// check with errors.Is, instead of making every caller parse Plaid's
		// error JSON. Every other error is returned unchanged.
		if plaidErr, convErr := plaid.ToPlaidError(err); convErr == nil &&
			plaidErr.GetErrorCode() == "TRANSACTIONS_SYNC_MUTATION_DURING_PAGINATION" {
			return SyncPage{}, ErrSyncMutation
		}
		return SyncPage{}, err
	}

	return SyncPage{
		Added:      resp.GetAdded(),
		Modified:   resp.GetModified(),
		Removed:    resp.GetRemoved(),
		NextCursor: resp.GetNextCursor(),
		HasMore:    resp.GetHasMore(),
	}, nil
}

// UpdateWebhook tells Plaid which URL to POST webhooks to for a given item —
// this is what makes Plaid's servers actually able to reach ours, instead of
// us only ever reaching out to Plaid.
func UpdateWebhook(ctx context.Context, client *plaid.APIClient, accessToken, webhookURL string) error {
	request := plaid.NewItemWebhookUpdateRequest(accessToken)
	request.SetWebhook(webhookURL)

	_, _, err := client.PlaidApi.ItemWebhookUpdate(ctx).
		ItemWebhookUpdateRequest(*request).
		Execute()
	return err
}

// FireSandboxWebhook asks Plaid to actually send a real webhook — from Plaid's
// own servers, over the real internet — to whatever URL was set via
// UpdateWebhook. This is Sandbox-only; it's how we test the real delivery path
// without waiting for a webhook to happen to fire naturally.
func FireSandboxWebhook(ctx context.Context, client *plaid.APIClient, accessToken, webhookCode string) error {
	request := plaid.NewSandboxItemFireWebhookRequest(accessToken, webhookCode)

	_, _, err := client.PlaidApi.SandboxItemFireWebhook(ctx).
		SandboxItemFireWebhookRequest(*request).
		Execute()
	return err
}

// GetWebhookVerificationKey fetches Plaid's public key for one key ID (a
// "kid" pulled from an incoming webhook's Plaid-Verification header) — the
// key webhookverify.Verify checks that header's signature against. See
// https://plaid.com/docs/api/webhooks/webhook-verification/.
func GetWebhookVerificationKey(ctx context.Context, client *plaid.APIClient, keyID string) (plaid.JWKPublicKey, error) {
	resp, _, err := client.PlaidApi.WebhookVerificationKeyGet(ctx).
		WebhookVerificationKeyGetRequest(*plaid.NewWebhookVerificationKeyGetRequest(keyID)).
		Execute()
	if err != nil {
		return plaid.JWKPublicKey{}, err
	}
	return resp.GetKey(), nil
}
