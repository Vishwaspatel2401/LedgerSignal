// Package api contains the HTTP layer — every route handler LedgerSignal's ingestion
// service exposes. This layer stays "thin" on purpose: it reads requests, calls into
// plaidclient/storage/crypto to do the real work, and writes responses. No SQL, no
// direct Plaid SDK calls live here.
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

// Server holds every dependency our handlers need to do their job.
// Instead of global variables that any function could reach into from anywhere,
// each handler gets these through this one struct — this is "dependency injection."
type Server struct {
	Plaid *plaid.APIClient // the configured Plaid client
	DB    *pgxpool.Pool    // the Postgres connection pool
	Syncs SyncRequester    // where HandleWebhook records that an item needs a sync
	Audit *audit.Logger    // persistent log of security-relevant events
	// No Kafka producer: handlers never publish. A sync writes its events to
	// the outbox table, and the outbox relay publishes them (decision 45).

	keyLookups *ratelimit.Bucket // limits calls to Plaid for key IDs not yet cached
	rejections *rejectionAudit   // audit rows for rejected webhooks, summarized in a flood

	webhookBudget time.Duration // the constants below; fields so tests can shrink them
	auditTimeout  time.Duration

	// The one browser origin allowed to call the Link routes (cors.go).
	DashboardOrigin string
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

// NewServer is a "constructor" — a function whose only job is building a Server
// with its dependencies already filled in, so callers never build one by hand.
func NewServer(plaidClient *plaid.APIClient, db *pgxpool.Pool, syncs SyncRequester, auditLogger *audit.Logger) *Server {
	// &Server{...} creates a Server struct and immediately takes its address (&),
	// returning a pointer. We return a pointer so every handler method below shares
	// the exact same Server instance (and therefore the same DB pool/Plaid client),
	// rather than each accidentally getting its own separate copy.
	s := &Server{Plaid: plaidClient, DB: db, Syncs: syncs, Audit: auditLogger, DashboardOrigin: DefaultDashboardOrigin}
	s.keyLookups = ratelimit.NewBucket(keyLookupBurst, keyLookupPerSecond)
	s.rejections = newRejectionAudit(auditLogger.Log)
	s.webhookBudget, s.auditTimeout = webhookBudget, auditTimeout
	return s
}

// fetchWebhookVerificationKey adapts plaidclient.GetWebhookVerificationKey
// (which needs s.Plaid) to webhookverify.KeyFetcher's plain function shape —
// this method value (s.fetchWebhookVerificationKey, no parentheses) is what
// gets passed into webhookverify.Verify below.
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

	// The event's timestamp is the transaction's own date, not "when this
	// event was published" — Python needs to know when the financial event
	// actually happened, not when Go happened to process it.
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

// (s *Server) before the function name makes this a "method" — a function attached
// to Server, callable as `srv.HandleCreateLinkToken(...)`. `s` is how the method refers
// to the specific Server instance it was called on (here, giving it access to s.Plaid).
func (s *Server) HandleCreateLinkToken(w http.ResponseWriter, r *http.Request) {
	// r.Context() gives us the request's context.Context — used for cancellation/timeouts,
	// passed down into every downstream call so they all share the same request lifecycle.
	linkToken, err := plaidclient.CreateLinkToken(r.Context(), s.Plaid)
	if err != nil {
		// http.Error writes an error message plus an HTTP status code to the response,
		// then we `return` immediately so no further code in this function runs.
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	// Tell the client the response body will be JSON.
	w.Header().Set("Content-Type", "application/json")
	// json.NewEncoder(w) writes JSON directly to the response writer `w`.
	// map[string]string{...} builds a small JSON object with one key, "link_token".
	json.NewEncoder(w).Encode(map[string]string{
		"link_token": linkToken,
	})
}

func (s *Server) HandleExchangePublicToken(w http.ResponseWriter, r *http.Request) {
	// An anonymous (inline) struct type, used just to describe the shape of the
	// JSON body we expect: {"public_token": "..."}. The backtick text after the
	// field is a "struct tag" telling the JSON decoder which JSON key maps to this field.
	var body struct {
		PublicToken string `json:"public_token"`
	}
	// json.NewDecoder(r.Body) reads the raw request body; .Decode(&body) parses it
	// as JSON and fills our `body` struct. `&body` passes body's memory address so
	// Decode can write into it directly.
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	// Grabbing the context once and reusing it below, instead of calling r.Context() repeatedly.
	ctx := r.Context()
	accessToken, itemID, err := plaidclient.ExchangePublicToken(ctx, s.Plaid, body.PublicToken)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	// []byte(accessToken) converts the string into a byte slice, since Encrypt works on bytes.
	encryptedToken, err := crypto.Encrypt([]byte(accessToken))
	if err != nil {
		http.Error(w, "encryption failed", http.StatusInternalServerError)
		return
	}

	// storage.SaveItem does the actual database write. Note: we never keep accessToken
	// around after this point, and we never send it back in any response — only
	// encryptedToken ever touches the database, and only item_id ever leaves this function.
	if err := storage.SaveItem(ctx, s.DB, itemID, encryptedToken); err != nil {
		http.Error(w, "failed to store item", http.StatusInternalServerError)
		return
	}
	s.Audit.Log(ctx, "item_linked", itemID, map[string]any{"via": "exchange_public_token"})

	// Sync it now rather than waiting for Plaid's first webhook, which can't
	// reach a service running on a laptop. The request goes in the same
	// durable queue webhooks use, so it's retried if it fails. The item is
	// linked either way; if the request can't be recorded, the next webhook
	// or a manual sync picks it up.
	syncQueued := true
	if _, err := s.Syncs.Request(ctx, itemID); err != nil {
		log.Printf("link: item %s linked but its first sync wasn't queued: %v", itemID, err)
		syncQueued = false
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"item_id":     itemID,
		"status":      "linked",
		"sync_queued": syncQueued,
	})
}

// HandleSandboxLink is a dev-only shortcut: it simulates an entire Link flow
// server-side, then runs the exact same store-the-token logic as above.
func (s *Server) HandleSandboxLink(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Ask Plaid's Sandbox-only endpoint for a fake public_token, as if a user had
	// just finished clicking through Plaid Link in a browser.
	publicToken, err := plaidclient.CreateSandboxPublicToken(ctx, s.Plaid)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	// From here down, this is identical to HandleExchangePublicToken — same exchange,
	// same encryption, same storage call — just starting from a Sandbox-generated
	// public_token instead of one supplied by a real frontend.
	accessToken, itemID, err := plaidclient.ExchangePublicToken(ctx, s.Plaid, publicToken)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	encryptedToken, err := crypto.Encrypt([]byte(accessToken))
	if err != nil {
		http.Error(w, "encryption failed", http.StatusInternalServerError)
		return
	}

	if err := storage.SaveItem(ctx, s.DB, itemID, encryptedToken); err != nil {
		http.Error(w, "failed to store item", http.StatusInternalServerError)
		return
	}
	s.Audit.Log(ctx, "item_linked", itemID, map[string]any{"via": "sandbox_shortcut"})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"item_id": itemID,
		"status":  "linked",
	})
}

// HandleCustomSandboxLink is HandleSandboxLink's sibling for when the fixed
// `user_good` Sandbox dataset isn't enough — e.g. testing salary/gig-income
// detection, which the default Sandbox user has no examples of at all. The
// caller supplies the exact transactions to seed (real merchant names,
// amounts, dates); those flow through the real Plaid API and the same
// exchange/encrypt/store path as every other linked item, unlike hand-written
// synthetic eval data which never touches Plaid or this pipeline.
func (s *Server) HandleCustomSandboxLink(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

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

	publicToken, err := plaidclient.CreateCustomSandboxPublicToken(ctx, s.Plaid, body.StartingBalance, body.Transactions)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	// From here down, identical to HandleSandboxLink — same exchange, same
	// encryption, same storage call.
	accessToken, itemID, err := plaidclient.ExchangePublicToken(ctx, s.Plaid, publicToken)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	encryptedToken, err := crypto.Encrypt([]byte(accessToken))
	if err != nil {
		http.Error(w, "encryption failed", http.StatusInternalServerError)
		return
	}

	if err := storage.SaveItem(ctx, s.DB, itemID, encryptedToken); err != nil {
		http.Error(w, "failed to store item", http.StatusInternalServerError)
		return
	}
	s.Audit.Log(ctx, "item_linked", itemID, map[string]any{"via": "custom_sandbox_shortcut"})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"item_id": itemID,
		"status":  "linked",
	})
}

// HandleSyncTransactions pulls transactions for a given item_id from Plaid,
// normalizes each one, and stores it.
func (s *Server) HandleSyncTransactions(w http.ResponseWriter, r *http.Request) {
	// r.URL.Query() parses the URL's "?key=value" part; .Get("item_id") reads
	// that specific parameter (empty string if it wasn't provided at all).
	itemID := r.URL.Query().Get("item_id")
	if itemID == "" {
		http.Error(w, "item_id query param required", http.StatusBadRequest)
		return
	}

	// All the real work now lives in SyncItemTransactions, shared with the
	// worker pool — this handler is just the HTTP wrapper around it.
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

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

// HandleWebhook is the real endpoint Plaid calls automatically — no curl, no
// manual trigger. It's intentionally tiny: verify it's genuinely from Plaid,
// parse just enough of the payload to know what happened, hand off any real
// work to the worker pool, and respond fast. Plaid expects webhook receivers
// to acknowledge quickly; slow or blocking work here would risk Plaid
// treating the delivery as failed and retrying it unnecessarily.
func (s *Server) HandleWebhook(w http.ResponseWriter, r *http.Request) {
	// Read the raw bytes ourselves, rather than json.NewDecoder(r.Body)
	// straight away — webhookverify.Verify needs the exact raw body to hash
	// and compare against the verification JWT's own claim. MaxBytesReader
	// stops reading at maxWebhookBody, so an oversized body costs 64 KiB,
	// not whatever the sender chose.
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
		// The reason is logged and audited, not returned to the caller —
		// telling a forger exactly which check failed would just help them
		// craft a better forgery. In a flood, only the first few per minute
		// are written in full (see rejectionAudit).
		auditCtx, cancelAudit := context.WithTimeout(r.Context(), s.auditTimeout)
		written := s.rejections.log(auditCtx, map[string]any{"reason": err.Error(), "remote_addr": r.RemoteAddr})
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

	// We only care about three fields out of everything Plaid might send, so
	// we decode into a small anonymous struct with just those — any other
	// fields in the JSON body (there are more, depending on webhook_type) are
	// simply ignored by the decoder rather than causing an error.
	var payload struct {
		WebhookType string `json:"webhook_type"`
		WebhookCode string `json:"webhook_code"`
		ItemID      string `json:"item_id"`
	}
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		http.Error(w, "invalid webhook payload", http.StatusBadRequest)
		return
	}

	// Plaid sends many different webhook_type/webhook_code combinations (item
	// errors, auth events, etc.) — for now we only act on the one that means
	// "new transaction data is ready to sync." Everything else is acknowledged
	// with a 200 and otherwise ignored; we're not handling those cases yet.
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

// HandleSetWebhook is a dev-only endpoint that tells Plaid where to send
// webhooks for a given item — needed once, so Plaid's real servers know our
// (temporary, ngrok-tunneled) public URL.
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
	// The access_token never leaves this function — it's fetched, used, and
	// discarded, same discipline as every other handler that touches it.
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

// HandleFireWebhook is a dev-only endpoint that asks Plaid to actually send a
// real webhook for a given item — from Plaid's own servers, to whatever URL
// was set via HandleSetWebhook. This is the real end-to-end test: unlike our
// earlier synthetic curl payloads, this webhook genuinely comes from Plaid.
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
