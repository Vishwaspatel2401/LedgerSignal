// Package api is the HTTP layer: handlers read the request, call plaidclient,
// storage and syncqueue to do the work, and write the reply.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/plaid/plaid-go/v46/plaid"
	"github.com/shopspring/decimal"

	"ledgersignal/ingestion/internal/audit"
	"ledgersignal/ingestion/internal/crypto"
	"ledgersignal/ingestion/internal/events"
	"ledgersignal/ingestion/internal/plaidclient"
	"ledgersignal/ingestion/internal/ratelimit"
	"ledgersignal/ingestion/internal/storage"
	"ledgersignal/ingestion/internal/syncqueue"
	"ledgersignal/ingestion/internal/webhookverify"
)

// Server holds what the handlers need. There's no Kafka producer: a sync
// writes its events to the outbox table, and the outbox relay publishes them
// (decision 45).
type Server struct {
	Plaid *plaid.APIClient
	DB    *pgxpool.Pool
	Syncs SyncRequester // where HandleWebhook records that an item needs a sync
	Audit *audit.Logger // persistent log of security-relevant events

	keyLookups *ratelimit.Bucket // limits calls to Plaid for key IDs not yet cached
	rejections *rejectionAudit   // audit rows for rejected webhooks, summarized in a flood

	webhookBudget time.Duration // the constants below; fields so tests can shrink them
	auditTimeout  time.Duration

	// The one browser origin allowed to call the Link routes (cors.go).
	DashboardOrigin string

	// Where Plaid sends webhooks for items linked from now on. Empty on a
	// laptop, which Plaid can't reach.
	WebhookURL string
}

// Limits on the webhook endpoint (decision 63).
const (
	// A Plaid webhook body is well under 1 KB. Anything bigger is refused
	// before it's read, so a few huge requests can't use up memory.
	maxWebhookBody = 64 << 10

	// Looking up a key ID we haven't cached means a call to Plaid, so a
	// forger naming a new key ID each time could make us call Plaid once per
	// request. Plaid rotates keys rarely: 5 lookups, then 1 every 10 seconds.
	keyLookupBurst     = 5
	keyLookupPerSecond = 0.1
)

// Time limits on the webhook (decision 65). Plaid stops waiting after 10
// seconds, so the reply must not depend on anything that can hang past that.
const (
	// Everything that decides the reply (checking the signature, which may
	// mean asking Plaid for a key, then recording the sync) gets 8 seconds.
	// If that runs out the answer is 503 and Plaid retries; the 2 seconds
	// left are for the network.
	webhookBudget = 8 * time.Second

	// An audit row is a record of the request, not part of the answer: one
	// that can't be written in a second is logged to stdout and dropped,
	// rather than turning a recorded sync into a timeout that Plaid would
	// deliver again.
	auditTimeout = 1 * time.Second
)

// SyncRequester records that an item needs a sync. syncqueue.Queue is the
// real one: it writes the request to Postgres before HandleWebhook answers
// 200, so a crash can't lose it (decision 64). An interface so a test can
// make it fail.
type SyncRequester interface {
	Request(ctx context.Context, itemID string) (added bool, err error)
}

func NewServer(plaidClient *plaid.APIClient, db *pgxpool.Pool, syncs SyncRequester, auditLogger *audit.Logger) *Server {
	s := &Server{Plaid: plaidClient, DB: db, Syncs: syncs, Audit: auditLogger, DashboardOrigin: DefaultDashboardOrigin}
	s.keyLookups = ratelimit.NewBucket(keyLookupBurst, keyLookupPerSecond)
	s.rejections = newRejectionAudit(auditLogger.Log)
	s.webhookBudget, s.auditTimeout = webhookBudget, auditTimeout
	return s
}

// fetchWebhookVerificationKey is the webhookverify.KeyFetcher that asks Plaid.
//
// Only key IDs missing from webhookverify's cache get here, so this is where
// lookups are limited. It also decides what a failure means: Plaid saying
// the key ID is invalid means the webhook is forged (401), but anything else
// (Plaid down, a timeout, too many lookups) means we couldn't check, and
// wrapping ErrKeyUnavailable makes the handler answer with a status Plaid
// retries.
func (s *Server) fetchWebhookVerificationKey(ctx context.Context, keyID string) (plaid.JWKPublicKey, error) {
	if !s.keyLookups.Allow() {
		return plaid.JWKPublicKey{}, fmt.Errorf("%w: too many lookups of new key IDs", webhookverify.ErrKeyUnavailable)
	}
	key, err := plaidclient.GetWebhookVerificationKey(ctx, s.Plaid, keyID)
	if err == nil {
		return key, nil
	}
	if plaidErr, convErr := plaid.ToPlaidError(err); convErr == nil &&
		(plaidErr.ErrorType == plaid.PLAIDERRORTYPE_INVALID_INPUT || plaidErr.ErrorType == plaid.PLAIDERRORTYPE_INVALID_REQUEST) {
		return plaid.JWKPublicKey{}, err // Plaid says this isn't one of its keys
	}
	return plaid.JWKPublicKey{}, fmt.Errorf("%w: %v", webhookverify.ErrKeyUnavailable, err)
}

// buildTransactionEvent turns one raw Plaid transaction into the
// NormalizedTransactionEvent the rest of the system consumes. It only builds
// the event: the sync stores it in the outbox, and the relay publishes it.
func buildTransactionEvent(txn plaid.Transaction, eventType string) (events.NormalizedTransactionEvent, error) {
	rawPayload, err := json.Marshal(txn)
	if err != nil {
		return events.NormalizedTransactionEvent{}, err
	}

	// The day the transaction happened, not the time this event was made.
	transactionDate, err := time.Parse("2006-01-02", txn.GetDate())
	if err != nil {
		return events.NormalizedTransactionEvent{}, err
	}

	// Plaid's Go SDK gives us a float64. Convert it to an exact two-decimal
	// string once, here, so nothing downstream ever does float maths on money.
	amount := decimal.NewFromFloat(txn.GetAmount()).StringFixed(2)

	currency := txn.GetIsoCurrencyCode()
	if currency == "" {
		currency = txn.GetUnofficialCurrencyCode()
	}

	var pendingID *string
	if id := txn.GetPendingTransactionId(); id != "" {
		pendingID = &id
	}

	return events.NormalizedTransactionEvent{
		SchemaVersion:        2,
		EventType:            eventType,
		AccountID:            txn.GetAccountId(),
		PlaidTransactionID:   txn.GetTransactionId(),
		Amount:               amount,
		Currency:             currency,
		Pending:              txn.GetPending(),
		PendingTransactionID: pendingID,
		Timestamp:            transactionDate,
		RawPayload:           rawPayload,
	}, nil
}

// HandleHealth says whether the service is up and can reach Postgres. Docker
// checks it, and starts the intelligence service only once it answers, by
// when the migrations have run.
func (s *Server) HandleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.DB.Ping(ctx); err != nil {
		http.Error(w, "can't reach postgres", http.StatusServiceUnavailable)
		return
	}
	noContent(w, r)
}

// HandleCreateLinkToken gives the dashboard the token that opens Plaid Link.
func (s *Server) HandleCreateLinkToken(w http.ResponseWriter, r *http.Request) {
	linkToken, err := plaidclient.CreateLinkToken(r.Context(), s.Plaid, s.WebhookURL)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"link_token": linkToken})
}

// HandleExchangePublicToken finishes Plaid Link: the dashboard sends the
// public token Link gave it, and the item is stored.
func (s *Server) HandleExchangePublicToken(w http.ResponseWriter, r *http.Request) {
	var body struct {
		PublicToken string `json:"public_token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	s.linkItem(w, r, body.PublicToken, "exchange_public_token")
}

// HandleSandboxLink is a dev-only shortcut for the whole Link flow: Plaid's
// Sandbox makes the public token a customer would have got from Link.
func (s *Server) HandleSandboxLink(w http.ResponseWriter, r *http.Request) {
	publicToken, err := plaidclient.CreateSandboxPublicToken(r.Context(), s.Plaid, s.WebhookURL)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	s.linkItem(w, r, publicToken, "sandbox_shortcut")
}

// HandleCustomSandboxLink is HandleSandboxLink with the caller's own
// transactions, for what the fixed `user_good` data has no examples of, such
// as salary or gig income. They go through the real Plaid API and the same
// path as any other item, unlike hand-written evaluation data.
func (s *Server) HandleCustomSandboxLink(w http.ResponseWriter, r *http.Request) {
	var body struct {
		StartingBalance float64                                `json:"starting_balance"`
		Transactions    []plaidclient.CustomSandboxTransaction `json:"transactions"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	if len(body.Transactions) == 0 {
		http.Error(w, "transactions must not be empty", http.StatusBadRequest)
		return
	}
	publicToken, err := plaidclient.CreateCustomSandboxPublicToken(r.Context(), s.Plaid, body.StartingBalance, body.Transactions, s.WebhookURL)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	s.linkItem(w, r, publicToken, "custom_sandbox_shortcut")
}

// linkItem links the item and answers: the half every route above shares.
func (s *Server) linkItem(w http.ResponseWriter, r *http.Request, publicToken, via string) {
	itemID, syncQueued, err := s.Link(r.Context(), publicToken, via)
	if errors.Is(err, errExchange) {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	if err != nil {
		log.Printf("link: %v", err)
		http.Error(w, "failed to store item", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"item_id":     itemID,
		"status":      "linked",
		"sync_queued": syncQueued,
	})
}

// errExchange means Plaid, not this service, failed to link the item.
var errExchange = errors.New("exchanging the public token")

// Link swaps a public token for the access token, stores that encrypted and
// queues the item's first sync. The access token is never logged and never
// returned. The demo job links its item with this too (internal/demo).
func (s *Server) Link(ctx context.Context, publicToken, via string) (itemID string, syncQueued bool, err error) {
	accessToken, itemID, err := plaidclient.ExchangePublicToken(ctx, s.Plaid, publicToken)
	if err != nil {
		return "", false, fmt.Errorf("%w: %w", errExchange, err)
	}
	encryptedToken, err := crypto.Encrypt([]byte(accessToken))
	if err != nil {
		return "", false, fmt.Errorf("encrypting the access token: %w", err)
	}
	if err := storage.SaveItem(ctx, s.DB, itemID, encryptedToken); err != nil {
		return "", false, fmt.Errorf("storing the item: %w", err)
	}
	s.Audit.Log(ctx, "item_linked", itemID, map[string]any{"via": via})

	// Sync it now rather than waiting for Plaid's first webhook, which can't
	// reach a service running on a laptop. The request goes in the same
	// durable queue webhooks use, so it's retried if it fails. The item is
	// linked either way; if the request can't be recorded, the next webhook
	// or a manual sync picks it up.
	if _, err := s.Syncs.Request(ctx, itemID); err != nil {
		log.Printf("link: item %s linked but its first sync wasn't queued: %v", itemID, err)
		return itemID, false, nil
	}
	return itemID, true, nil
}

// HandleSyncTransactions syncs one item now and answers when it's done: what
// this sync changed, and how many transactions the item has stored. The two
// differ when the queue's own sync got there first, so a script waiting for
// Plaid to prepare an item's data should look at "stored".
func (s *Server) HandleSyncTransactions(w http.ResponseWriter, r *http.Request) {
	itemID := r.URL.Query().Get("item_id")
	if itemID == "" {
		http.Error(w, "item_id query param required", http.StatusBadRequest)
		return
	}

	result, err := SyncItemTransactions(r.Context(), s.Plaid, s.DB, itemID)
	if errors.Is(err, pgx.ErrNoRows) {
		// GetAccessToken found no items row: the caller asked for an item
		// that was never linked. That's the caller's mistake, not ours.
		http.Error(w, "unknown item_id", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	stored, err := storage.CountTransactions(r.Context(), s.DB, itemID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(struct {
		SyncResult
		Stored int `json:"stored"`
	}{result, stored})
}

// HandleWebhook receives Plaid's webhooks. It checks the signature, records in
// Postgres that the item needs a sync, and answers; the queue's workers do the
// sync. Plaid stops waiting after 10 seconds and sends it again.
func (s *Server) HandleWebhook(w http.ResponseWriter, r *http.Request) {
	// The raw bytes, because the signature covers their hash. MaxBytesReader
	// stops reading at maxWebhookBody, so an oversized body costs 64 KiB, not
	// whatever the sender chose.
	rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxWebhookBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			http.Error(w, "webhook body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.webhookBudget)
	defer cancel()

	if err := webhookverify.Verify(ctx, s.fetchWebhookVerificationKey, r.Header.Get("Plaid-Verification"), rawBody); err != nil {
		// The reason is logged and audited, not sent back: telling a forger
		// which check failed would help them. In a flood, only the first few per
		// minute are written in full (see rejectionAudit).
		auditCtx, cancelAudit := context.WithTimeout(r.Context(), s.auditTimeout)
		written := s.rejections.log(auditCtx, map[string]any{
			"reason":      err.Error(),
			"remote_addr": r.RemoteAddr,
			// Behind the proxy, remote_addr is the proxy. Only the proxy's word
			// for it: without one, the sender can put anything here.
			"forwarded_for": r.Header.Get("X-Forwarded-For"),
		})
		cancelAudit()
		if written {
			log.Printf("rejected webhook: %v", err)
		}
		if errors.Is(err, webhookverify.ErrKeyUnavailable) {
			// We couldn't check, which isn't the same as forged. Plaid
			// retries a 503 (from 30 seconds later); it never retries a 401.
			http.Error(w, "webhook verification unavailable, retry later", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "webhook verification failed", http.StatusUnauthorized)
		return
	}

	var payload struct {
		WebhookType string `json:"webhook_type"`
		WebhookCode string `json:"webhook_code"`
		ItemID      string `json:"item_id"`
	}
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		http.Error(w, "invalid webhook payload", http.StatusBadRequest)
		return
	}

	// Other webhooks (item errors, for example) are acknowledged and ignored
	// for now; see Known limitations in the README.
	sync := "not_needed"
	if payload.WebhookType == "TRANSACTIONS" && payload.WebhookCode == "SYNC_UPDATES_AVAILABLE" {
		// Written to Postgres before we answer, so once Plaid has its 200
		// the sync will happen even if this process dies next. A request for
		// an item that's already waiting is folded into it.
		added, err := s.Syncs.Request(ctx, payload.ItemID)
		switch {
		case errors.Is(err, syncqueue.ErrUnknownItem):
			sync = "unknown_item" // genuine, but not an item we hold: nothing to sync
		case err != nil:
			// Couldn't record it, so we mustn't say we have: Plaid retries a 503.
			log.Printf("webhook for %s: recording the sync request: %v", payload.ItemID, err)
			http.Error(w, "couldn't record the sync, retry later", http.StatusServiceUnavailable)
			return
		case added:
			sync = "queued"
		default:
			sync = "already_queued"
		}
	}

	auditCtx, cancelAudit := context.WithTimeout(r.Context(), s.auditTimeout)
	s.Audit.Log(auditCtx, "webhook_accepted", payload.ItemID, map[string]any{
		"webhook_type": payload.WebhookType,
		"webhook_code": payload.WebhookCode,
		"sync":         sync,
	})
	cancelAudit()

	// 200 tells Plaid "delivery received," not "processing finished."
	w.WriteHeader(http.StatusOK)
}

// HandleSetWebhook is dev-only: it tells Plaid where to send an item's
// webhooks, such as an ngrok tunnel to this machine.
func (s *Server) HandleSetWebhook(w http.ResponseWriter, r *http.Request) {
	itemID := r.URL.Query().Get("item_id")
	if itemID == "" {
		http.Error(w, "item_id query param required", http.StatusBadRequest)
		return
	}

	var body struct {
		WebhookURL string `json:"webhook_url"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.WebhookURL == "" {
		http.Error(w, "webhook_url required in request body", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	accessToken, err := storage.GetAccessToken(ctx, s.DB, itemID)
	if err != nil {
		http.Error(w, "failed to get access token: "+err.Error(), http.StatusInternalServerError)
		return
	}

	if err := plaidclient.UpdateWebhook(ctx, s.Plaid, accessToken, body.WebhookURL); err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	w.WriteHeader(http.StatusOK)
}

// HandleFireWebhook is dev-only: it makes Plaid send a real webhook for an item
// to the URL set with HandleSetWebhook, to test delivery end to end.
func (s *Server) HandleFireWebhook(w http.ResponseWriter, r *http.Request) {
	itemID := r.URL.Query().Get("item_id")
	if itemID == "" {
		http.Error(w, "item_id query param required", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	accessToken, err := storage.GetAccessToken(ctx, s.DB, itemID)
	if err != nil {
		http.Error(w, "failed to get access token: "+err.Error(), http.StatusInternalServerError)
		return
	}

	if err := plaidclient.FireSandboxWebhook(ctx, s.Plaid, accessToken, "SYNC_UPDATES_AVAILABLE"); err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	w.WriteHeader(http.StatusOK)
}
