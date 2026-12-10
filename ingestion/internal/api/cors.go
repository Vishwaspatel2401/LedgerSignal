package api

import "net/http"

// DefaultDashboardOrigin is where the dashboard's dev server runs (Vite).
const DefaultDashboardOrigin = "http://localhost:5173"

// dashboardCORS lets the dashboard, and only the dashboard, call the routes
// it wraps from the browser: Plaid Link runs in the dashboard's page, so the
// page asks this service for a link token and hands back the public token.
//
// Only the Link routes get it. The webhook route is called by Plaid's
// servers, not a browser, and the /dev routes are for curl; neither needs a
// browser on another origin to reach them.
//
// This decides which page may read the reply. It isn't authentication: like
// every route here, the Link routes are open to anyone who can reach the
// port (see Known limitations in the README).
func (s *Server) dashboardCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if origin := r.Header.Get("Origin"); origin != "" && origin == s.DashboardOrigin {
			h := w.Header()
			h.Set("Access-Control-Allow-Origin", origin)
			h.Set("Access-Control-Allow-Methods", "POST")
			h.Set("Access-Control-Allow-Headers", "Content-Type")
			h.Add("Vary", "Origin")
		}
		// The browser's preflight: answer it here, without running the handler.
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func noContent(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
