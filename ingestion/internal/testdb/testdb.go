// Package testdb gives integration tests their own throwaway Postgres schema,
// built by the real migrations. Only test files import it.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"ledgersignal/ingestion/migrations"
)

// DefaultURL is the docker-compose Postgres, used when DATABASE_URL is unset.
const DefaultURL = "postgres://ledgersignal:devpassword@localhost:5433/ledgersignal?sslmode=disable"

// NewSchema creates an empty schema, applies the real migrations to it, and
// returns a pool whose connections all use it. The schema is dropped when the
// test ends, so the dev database's own data is never touched.
//
// If Postgres isn't reachable the test is skipped on a laptop, but fails in
// CI, where a skipped test would look green.
func NewSchema(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	baseURL := os.Getenv("DATABASE_URL")
	if baseURL == "" {
		baseURL = DefaultURL
	}

	admin, err := pgxpool.New(ctx, baseURL)
	if err == nil {
		err = admin.Ping(ctx)
	}
	if err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("Postgres not reachable in CI: %v", err)
		}
		t.Skipf("skipping: Postgres not reachable (%v); start it with `docker compose up -d postgres`", err)
	}

	if err := installExtensions(ctx, admin); err != nil {
		t.Fatalf("install extensions: %v", err)
	}

	b := make([]byte, 6)
	rand.Read(b)
	schema := "test_" + hex.EncodeToString(b)
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})

	u, err := url.Parse(baseURL)
	if err != nil {
		t.Fatalf("parse database URL: %v", err)
	}
	q := u.Query()
	q.Set("search_path", schema) // both pgx and migrate's driver pass this to Postgres
	u.RawQuery = q.Encode()
	schemaURL := u.String()

	if err := migrations.Up(schemaURL); err != nil {
		t.Fatalf("apply migrations to %s: %v", schema, err)
	}

	pool, err := pgxpool.New(ctx, schemaURL)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// extensionsLockID serializes installExtensions across test packages.
const extensionsLockID int64 = 0x4c535445 // "LSTE"

// installExtensions installs the extensions the migrations need in public,
// once, before any test schema exists.
//
// Extensions belong to the whole database, not to a schema. Migration 1 runs
// CREATE EXTENSION IF NOT EXISTS pgcrypto. On a fresh database (CI) that
// installs pgcrypto into whichever test schema migrates first, and dropping
// that schema removes it again. go test runs packages in parallel, so two
// packages migrating at the same moment both tried to create it, and one
// failed with a duplicate key in pg_extension. With pgcrypto already in
// public, the migration's CREATE is always a no-op. The advisory lock makes
// the first install safe when several packages start at once.
func installExtensions(ctx context.Context, admin *pgxpool.Pool) error {
	tx, err := admin.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", extensionsLockID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS pgcrypto SCHEMA public"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// RandomLockID returns an advisory lock key for one test. Advisory locks are
// per database, not per schema, so test packages running at the same time
// would block each other's relays if they shared the production key.
func RandomLockID() int64 {
	b := make([]byte, 8)
	rand.Read(b)
	var id int64
	for _, x := range b {
		id = id<<8 | int64(x)
	}
	if id == 0 {
		id = 1
	}
	return id
}
