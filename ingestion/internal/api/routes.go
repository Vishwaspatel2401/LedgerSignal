package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
)

// Routes matches each request's method and path to its handler. It lives here
// rather than in main so tests exercise the same routing the service runs.
//
// The webhook route has no rate limiter in front of it any more (decision
// 63): a shared limit let forgeries use up the tokens genuine Plaid webhooks
// needed. Forgeries are now refused by the signature check itself, which is
// cheap once the body is capped and lookups of unknown key IDs are limited.
func (s *Server) Routes() http.Handler {
	r := chi.NewRouter()
	r.Post("/link/token", s.HandleCreateLinkToken)
	r.Post("/link/exchange", s.HandleExchangePublicToken)
	r.Post("/dev/sandbox-link", s.HandleSandboxLink)
	r.Post("/dev/sandbox-link/custom", s.HandleCustomSandboxLink)
	r.Post("/dev/sync-transactions", s.HandleSyncTransactions)
	r.Post("/webhooks/plaid", s.HandleWebhook)
	r.Post("/dev/set-webhook", s.HandleSetWebhook)
	r.Post("/dev/fire-webhook", s.HandleFireWebhook)
	return r
}
