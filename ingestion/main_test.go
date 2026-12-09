package main

import (
	"net/http"
	"testing"
	"time"
)

// Go's http.ListenAndServe has no timeouts, so a client that never finishes
// sending holds its connection for ever (decision 63). The server main
// starts must set every one.
func TestNewHTTPServerSetsTimeouts(t *testing.T) {
	s := newHTTPServer(":0", http.NotFoundHandler())
	for name, d := range map[string]time.Duration{
		"ReadHeaderTimeout": s.ReadHeaderTimeout,
		"ReadTimeout":       s.ReadTimeout,
		"WriteTimeout":      s.WriteTimeout,
		"IdleTimeout":       s.IdleTimeout,
	} {
		if d <= 0 {
			t.Errorf("%s is not set", name)
		}
	}
}
