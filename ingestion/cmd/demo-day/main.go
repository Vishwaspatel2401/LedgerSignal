// Command demo-day adds today's purchases to the live demo (internal/demo). The
// deployment runs it once a night (deploy/nightly.sh), while the ingestion
// service is running: this command talks to Plaid, the service does the sync.
//
// To run it on a laptop, from ingestion/, with the service running:
//
//	go run ./cmd/demo-day
//
// It adds a linked Sandbox item to the database it's pointed at.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"

	"ledgersignal/ingestion/internal/api"
	"ledgersignal/ingestion/internal/audit"
	"ledgersignal/ingestion/internal/demo"
	"ledgersignal/ingestion/internal/plaidclient"
	"ledgersignal/ingestion/internal/syncqueue"
)

func main() {
	godotenv.Load() // optional: in the deployment the variables are already set

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatalf("demo: connecting to postgres: %v", err)
	}
	defer db.Close()

	plaidClient := plaidclient.NewClient(os.Getenv("PLAID_CLIENT_ID"), os.Getenv("PLAID_SECRET"))
	srv := api.NewServer(plaidClient, db, syncqueue.New(db, nil), audit.NewLogger(db))
	srv.WebhookURL = os.Getenv("PLAID_WEBHOOK_URL")

	job := demo.Job{Server: srv, Today: time.Now(), Wait: 4 * time.Minute, Poll: 5 * time.Second}
	if err := job.Run(ctx); err != nil {
		log.Fatalf("demo: %v", err)
	}
}
