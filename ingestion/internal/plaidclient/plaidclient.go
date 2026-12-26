// Package plaidclient makes every call to Plaid, so the rest of the service
// doesn't build SDK requests or parse Plaid's errors.
package plaidclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/plaid/plaid-go/v46/plaid"
)

// plaidRequestTimeout caps how long any single call to Plaid is allowed to
// take. The SDK's own http.Client has no timeout, so one stuck response (seen
// in Sandbox, for a custom user with many transactions) would hang the caller
// for good instead of returning an error it can retry.
const plaidRequestTimeout = 30 * time.Second

// NewClient builds a Plaid API client for the Sandbox environment.
func NewClient(clientID, secret string) *plaid.APIClient {
	configuration := plaid.NewConfiguration()
	configuration.HTTPClient = &http.Client{Timeout: plaidRequestTimeout}
	configuration.AddDefaultHeader("PLAID-CLIENT-ID", clientID)
	configuration.AddDefaultHeader("PLAID-SECRET", secret)
	configuration.UseEnvironment(plaid.Sandbox)
	return plaid.NewAPIClient(configuration)
}

// UseServer points the client at baseURL instead of Plaid. Only for drills
// that run the real service against a fake Plaid (cmd/webhook-drill sets
// PLAID_API_URL); never set in normal use.
func UseServer(client *plaid.APIClient, baseURL string) {
	client.GetConfig().Servers = plaid.ServerConfigurations{{URL: baseURL}}
}

// historyDays is how much transaction history to ask Plaid for. The default is
// 90 days; the risk rules compare with an account's past, so more is better.
// A bank may still give less, and it only applies to newly connected accounts.
const historyDays = 180

// CreateLinkToken asks Plaid for the token that opens Plaid Link in the
// dashboard. webhookURL is where Plaid sends the new item's webhooks; empty
// means nowhere, which is normal on a laptop Plaid can't reach.
func CreateLinkToken(ctx context.Context, client *plaid.APIClient, webhookURL string) (string, error) {
	request := plaid.NewLinkTokenCreateRequest("LedgerSignal", "en", []plaid.CountryCode{plaid.COUNTRYCODE_US})
	// One demo user for now; with sign-in, this would be the signed-in user's ID.
	request.SetUser(plaid.LinkTokenCreateRequestUser{ClientUserId: "dev-user-1"})
	request.SetProducts([]plaid.Products{plaid.PRODUCTS_TRANSACTIONS})
	request.SetTransactions(plaid.LinkTokenTransactions{DaysRequested: plaid.PtrInt32(historyDays)})
	if webhookURL != "" {
		request.SetWebhook(webhookURL)
	}

	resp, _, err := client.PlaidApi.LinkTokenCreate(ctx).
		LinkTokenCreateRequest(*request).
		Execute()
	if err != nil {
		return "", err
	}
	return resp.GetLinkToken(), nil
}

// ExchangePublicToken swaps the short-lived public token from a finished Link
// flow for the item's permanent access token.
func ExchangePublicToken(ctx context.Context, client *plaid.APIClient, publicToken string) (accessToken, itemID string, err error) {
	resp, _, err := client.PlaidApi.ItemPublicTokenExchange(ctx).
		ItemPublicTokenExchangeRequest(*plaid.NewItemPublicTokenExchangeRequest(publicToken)).
		Execute()
	if err != nil {
		return "", "", err
	}
	return resp.GetAccessToken(), resp.GetItemId(), nil
}

// CreateSandboxPublicToken does what a customer finishing Plaid Link would,
// for Sandbox's standard test user (`user_good`). Sandbox only. webhookURL is
// as in CreateLinkToken.
func CreateSandboxPublicToken(ctx context.Context, client *plaid.APIClient, webhookURL string) (string, error) {
	return sandboxPublicToken(ctx, client, "", "", webhookURL)
}

// CreateSandboxPublicTokenForUser is CreateSandboxPublicToken for one of
// Plaid's special Sandbox test users, such as "user_transactions_dynamic",
// whose transactions change each time RefreshTransactions is called. Those
// users accept any non-blank password.
func CreateSandboxPublicTokenForUser(ctx context.Context, client *plaid.APIClient, username string) (string, error) {
	return sandboxPublicToken(ctx, client, username, "pass_good", "")
}

// sandboxBank is First Platypus Bank, a Sandbox test bank that doesn't use
// OAuth, so a test user's name and password are honoured.
const sandboxBank = "ins_109508"

func sandboxPublicToken(ctx context.Context, client *plaid.APIClient, username, password, webhookURL string) (string, error) {
	request := plaid.NewSandboxPublicTokenCreateRequest(sandboxBank, []plaid.Products{plaid.PRODUCTS_TRANSACTIONS})
	if username != "" || webhookURL != "" {
		options := plaid.NewSandboxPublicTokenCreateRequestOptions()
		if username != "" {
			options.SetOverrideUsername(username)
			options.SetOverridePassword(password)
		}
		if webhookURL != "" {
			options.SetWebhook(webhookURL)
		}
		request.SetOptions(*options)
	}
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

// CustomSandboxTransaction is one transaction for a Sandbox custom user, in
// the shape Plaid expects: https://plaid.com/docs/sandbox/user-custom/.
type CustomSandboxTransaction struct {
	DateTransacted string `json:"date_transacted"` // YYYY-MM-DD
	DatePosted     string `json:"date_posted"`     // YYYY-MM-DD
	// Plaid's sign convention: positive = money leaving the account (a debit),
	// negative = money coming in (a credit/deposit) — so a salary or gig
	// payment should be passed as a negative amount.
	Amount      float64 `json:"amount"`
	Description string  `json:"description"` // raw merchant/description text
}

// CreateCustomSandboxPublicToken is CreateSandboxPublicToken for a user with
// one checking account holding exactly these transactions. Plaid takes the
// account, as JSON, in place of the password of the user "user_custom".
func CreateCustomSandboxPublicToken(ctx context.Context, client *plaid.APIClient, startingBalance float64, transactions []CustomSandboxTransaction, webhookURL string) (string, error) {
	account, err := json.Marshal(map[string]any{
		"override_accounts": []map[string]any{{
			"type":             "depository",
			"subtype":          "checking",
			"starting_balance": startingBalance,
			"meta":             map[string]any{"name": "Custom Checking"},
			"transactions":     transactions,
		}},
	})
	if err != nil {
		return "", err
	}
	return sandboxPublicToken(ctx, client, "user_custom", string(account), webhookURL)
}

// MaxTransactionsPerAdd is how many transactions Plaid takes in one
// AddSandboxTransactions call.
const MaxTransactionsPerAdd = 10

// AddSandboxTransactions adds transactions to an item that's already linked,
// as if the customer had made them. The next sync returns them. Plaid refuses
// dates in the future, and more than MaxTransactionsPerAdd at once. Sandbox only.
func AddSandboxTransactions(ctx context.Context, client *plaid.APIClient, accessToken string, transactions []CustomSandboxTransaction) error {
	added := make([]plaid.CustomSandboxTransaction, len(transactions))
	for i, t := range transactions {
		added[i] = *plaid.NewCustomSandboxTransaction(t.DateTransacted, t.DatePosted, t.Amount, t.Description)
	}
	_, _, err := client.PlaidApi.SandboxTransactionsCreate(ctx).
		SandboxTransactionsCreateRequest(*plaid.NewSandboxTransactionsCreateRequest(accessToken, added)).
		Execute()
	return err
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

// UpdateWebhook tells Plaid which URL to send an item's webhooks to.
func UpdateWebhook(ctx context.Context, client *plaid.APIClient, accessToken, webhookURL string) error {
	request := plaid.NewItemWebhookUpdateRequest(accessToken)
	request.SetWebhook(webhookURL)

	_, _, err := client.PlaidApi.ItemWebhookUpdate(ctx).
		ItemWebhookUpdateRequest(*request).
		Execute()
	return err
}

// FireSandboxWebhook makes Plaid send a real webhook for an item now, to the
// URL set with UpdateWebhook. Sandbox only.
func FireSandboxWebhook(ctx context.Context, client *plaid.APIClient, accessToken, webhookCode string) error {
	request := plaid.NewSandboxItemFireWebhookRequest(accessToken, webhookCode)

	_, _, err := client.PlaidApi.SandboxItemFireWebhook(ctx).
		SandboxItemFireWebhookRequest(*request).
		Execute()
	return err
}

// GetWebhookVerificationKey fetches the public key Plaid signs webhooks with,
// by the key ID in a webhook's Plaid-Verification header.
func GetWebhookVerificationKey(ctx context.Context, client *plaid.APIClient, keyID string) (plaid.JWKPublicKey, error) {
	resp, _, err := client.PlaidApi.WebhookVerificationKeyGet(ctx).
		WebhookVerificationKeyGetRequest(*plaid.NewWebhookVerificationKeyGetRequest(keyID)).
		Execute()
	if err != nil {
		return plaid.JWKPublicKey{}, err
	}
	return resp.GetKey(), nil
}
