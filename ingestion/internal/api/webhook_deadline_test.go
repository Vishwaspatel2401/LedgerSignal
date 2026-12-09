package api

// Tests for the webhook's time budget (decision 65). Plaid stops waiting
// after 10 seconds; whatever is slow behind us, it should get an answer
// before then. httptest's recorder never cancels the request, so without a
// budget these tests would hang: each one runs the request with a deadline of
// its own and fails if there's no reply by then.

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"ledgersignal/ingestion/internal/audit"
)

// shortBudget shrinks the server's limits so the tests run in milliseconds.
func shortBudget(s *Server) {
	s.webhookBudget = 200 * time.Millisecond
	s.auditTimeout = 100 * time.Millisecond
}

// within sends one request and fails the test if there's no reply after
// limit. At the limit it hangs up first, as Plaid does, so nothing the
// request started is left stuck after the test.
func within(g *webhookRig, limit time.Duration, send func() *httptest.ResponseRecorder) (*httptest.ResponseRecorder, time.Duration) {
	g.t.Helper()
	ctx, hangUp := context.WithCancel(context.Background())
	g.reqCtx = ctx
	done := make(chan *httptest.ResponseRecorder, 1)
	start := time.Now()
	go func() { done <- send() }()
	select {
	case rec := <-done:
		hangUp()
		return rec, time.Since(start)
	case <-time.After(limit):
		hangUp()
		<-done
		g.t.Fatalf("no reply after %s: Plaid would have given up", limit)
		return nil, 0
	}
}

// stalledRequester is a sync queue whose database has stopped answering.
type stalledRequester struct{}

func (stalledRequester) Request(ctx context.Context, _ string) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}

// silentPostgres accepts connections and never says anything: a database
// behind a network partition, or stuck.
func silentPostgres(t *testing.T) *pgxpool.Pool {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var held []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			held = append(held, c)
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		for _, c := range held {
			c.Close()
		}
	})
	pool, err := pgxpool.New(context.Background(),
		fmt.Sprintf("postgres://u:p@%s/db?sslmode=disable", ln.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Recording the sync request is stuck: answer 503 inside the budget, so
// Plaid retries, rather than leaving it waiting until it gives up.
func TestWebhook_StalledDatabaseGets503WithinTheBudget(t *testing.T) {
	g := newWebhookRig(t, true)
	shortBudget(g.srv)
	g.srv.Syncs = stalledRequester{}
	g.addItem("item-1")
	rec, took := within(g, 3*time.Second, func() *httptest.ResponseRecorder { return g.genuineUnstored("item-1") })
	expectStatus(t, "database stalled", rec, http.StatusServiceUnavailable)
	if took > time.Second {
		t.Fatalf("took %s, budget is 200ms", took)
	}
}

// Plaid's key endpoint is stuck on a cold cache: we couldn't check, which
// is a 503 (retry), not a 401 (forged).
func TestWebhook_StalledKeyLookupGets503WithinTheBudget(t *testing.T) {
	g := newWebhookRig(t, true)
	shortBudget(g.srv)
	g.keySlow.Store(true)
	g.addItem("item-1")
	rec, _ := within(g, 3*time.Second, func() *httptest.ResponseRecorder { return g.genuineUnstored("item-1") })
	expectStatus(t, "key lookup stalled", rec, http.StatusServiceUnavailable)
}

// The sync request is saved but the audit row can't be written. The audit
// row isn't worth a timeout: Plaid would send the webhook again and we'd
// sync twice. Answer 200.
func TestWebhook_StalledAuditWriteStillAnswers200(t *testing.T) {
	g := newWebhookRig(t, true)
	g.srv = NewServer(g.srv.Plaid, g.db, g.srv.Syncs, audit.NewLogger(silentPostgres(t)))
	shortBudget(g.srv)
	g.addItem("item-1")
	rec, _ := within(g, 3*time.Second, func() *httptest.ResponseRecorder { return g.genuineUnstored("item-1") })
	expectStatus(t, "audit stalled", rec, http.StatusOK)
	g.expectStarted("item-1")
}

// A forgery is refused even when its audit row can't be written: a flood of
// them mustn't pile up waiting on a stuck database.
func TestWebhook_StalledAuditWriteStillRejectsForgeries(t *testing.T) {
	g := newWebhookRig(t, true)
	g.srv = NewServer(g.srv.Plaid, g.db, g.srv.Syncs, audit.NewLogger(silentPostgres(t)))
	shortBudget(g.srv)
	rec, _ := within(g, 3*time.Second, func() *httptest.ResponseRecorder { return g.forged("item-1") })
	expectStatus(t, "forged, audit stalled", rec, http.StatusUnauthorized)
}
