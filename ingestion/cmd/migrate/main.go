// Command migrate applies the schema to a database without starting the
// service. The service itself still migrates on startup; this exists for
// databases the service never runs against, such as the real-data
// evaluation database (see intelligence/eval/replay.py).
//
// Run from ingestion/:
//
//	DATABASE_URL=postgres://... go run ./cmd/migrate
package main

import (
	"log"
	"os"

	"ledgersignal/ingestion/migrations"
)

func main() {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		log.Fatal("DATABASE_URL is not set")
	}
	if err := migrations.Up(url); err != nil {
		log.Fatalf("migrate: %v", err)
	}
	log.Print("schema is up to date")
}
