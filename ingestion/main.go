// The ingestion service: links bank accounts through Plaid, receives Plaid's
// webhooks, stores transactions and publishes them to Kafka. This file only
// wires the pieces in internal/ together.
package main

import (
	"cmp"
	"context"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"

	"ledgersignal/ingestion/internal/api"
	"ledgersignal/ingestion/internal/audit"
	kafkaproducer "ledgersignal/ingestion/internal/kafka"
	"ledgersignal/ingestion/internal/outbox"
	"ledgersignal/ingestion/internal/plaidclient"
	"ledgersignal/ingestion/internal/syncqueue"
	"ledgersignal/ingestion/migrations"
)

// newHTTPServer sets the timeouts Go's http.ListenAndServe leaves at zero
// (none). Without them a client that never finishes sending its headers or
// body holds a connection open for ever; the webhook drill held 200 open for
// 30 seconds without one being closed (decision 63).
func newHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		// Long enough for the dev endpoints, which wait on Plaid (30 s timeout).
		WriteTimeout: 45 * time.Second,
		IdleTimeout:  60 * time.Second,
	}
}

func main() {
	// Not fatal: in a deployment the variables are set another way.
	if err := godotenv.Load(); err != nil {
		log.Println("no .env file found, relying on real env vars")
	}

	// Before anything else touches Postgres, so a new database, or one that's
	// behind, is brought up to date without anyone running a command.
	if err := migrations.Up(os.Getenv("DATABASE_URL")); err != nil {
		log.Fatal("failed to apply migrations: ", err)
	}

	plaidClient := plaidclient.NewClient(os.Getenv("PLAID_CLIENT_ID"), os.Getenv("PLAID_SECRET"))
	// PLAID_API_URL is for drills only: it points the service at a fake Plaid
	// (cmd/webhook-drill), so webhooks can be signed with a key the drill holds.
	if u := os.Getenv("PLAID_API_URL"); u != "" {
		log.Println("PLAID_API_URL set: talking to " + u + " instead of Plaid")
		plaidclient.UseServer(plaidClient, u)
	}

	db, err := pgxpool.New(context.Background(), os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal("failed to connect to postgres: ", err)
	}
	defer db.Close()

	// Create the event topic if this is a new environment, so publishing never
	// falls back to the broker's auto-create (which uses 1 partition).
	if err := kafkaproducer.EnsureTopic(os.Getenv("KAFKA_BROKERS"), os.Getenv("KAFKA_TOPIC"), kafkaproducer.TopicPartitions); err != nil {
		log.Fatalf("failed to ensure Kafka topic: %v", err)
	}
	producer := kafkaproducer.NewProducer(os.Getenv("KAFKA_BROKERS"), os.Getenv("KAFKA_TOPIC"))
	defer producer.Close()

	// The outbox relay is the only code that publishes to Kafka. Syncs write
	// their events to the outbox table in the same database transaction as
	// the changes; the relay publishes them in order and marks them done. If
	// Kafka is down, syncs keep working and the events wait in the outbox.
	relay := &outbox.Relay{DB: db, Publisher: producer}
	go relay.Run(context.Background())

	auditLogger := audit.NewLogger(db)

	// Sync requests are kept in Postgres (sync_requests) and run by the
	// queue's workers, so a webhook Plaid got a 200 for is synced even if
	// this process dies first (decision 64). The closure captures plaidClient
	// and db, so the queue itself knows nothing about Plaid.
	syncs := syncqueue.New(db, func(ctx context.Context, itemID string) error {
		_, err := api.SyncItemTransactions(ctx, plaidClient, db, itemID)
		return err
	})
	syncs.Run(context.Background())

	srv := api.NewServer(plaidClient, db, syncs, auditLogger)
	// Where the dashboard runs, so its page can use Plaid Link (cors.go).
	srv.DashboardOrigin = cmp.Or(os.Getenv("DASHBOARD_ORIGIN"), api.DefaultDashboardOrigin)

	// Plaid sends an item's webhooks to the URL it was linked with. Unset on a
	// laptop; the deployment sets it to its own address (deploy/).
	srv.WebhookURL = os.Getenv("PLAID_WEBHOOK_URL")

	// PORT is optional (default 8080), so a second copy can run next to the
	// usual one, e.g. for a failure drill.
	addr := ":" + cmp.Or(os.Getenv("PORT"), "8080")
	log.Println("listening on " + addr)
	log.Fatal(newHTTPServer(addr, srv.Routes()).ListenAndServe())
}
