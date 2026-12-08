// Package migrations holds the database schema and applies it.
//
// The .sql files are embedded into the binary, so a deployed build carries
// its own schema and doesn't depend on the working directory to find them.
// It's its own package (not part of main) so tests can build a real schema
// from the exact same files the service runs on startup.
package migrations

import (
	"embed"
	"errors"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres" // registers the "postgres"/"postgresql" URL scheme
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

//go:embed *.sql
var files embed.FS

// Up applies every migration that hasn't been applied yet to databaseURL, in
// order. migrate.ErrNoChange just means the schema was already up to date;
// that's success, not a failure to report.
func Up(databaseURL string) error {
	source, err := iofs.New(files, ".")
	if err != nil {
		return err
	}

	m, err := migrate.NewWithSourceInstance("iofs", source, databaseURL)
	if err != nil {
		return err
	}
	defer m.Close()

	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return err
	}
	return nil
}
