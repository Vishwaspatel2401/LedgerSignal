// Package outbox publishes the events the sync queues in the outbox table.
//
// The sync never talks to Kafka. It writes each event to the outbox in the
// same database transaction as the change it describes and the new cursor.
// The Relay here reads unpublished rows in id order, publishes them, and
// marks them published. So:
//
//   - A change is saved if and only if its event is queued: one commit.
//   - Kafka being down delays events but never fails or loses a sync.
//   - Delivery is at-least-once: if the relay crashes after publishing but
//     before marking, the rows are published again. Consumers are idempotent.
package outbox

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	kafkaproducer "ledgersignal/ingestion/internal/kafka"
)

// Publisher is the part of the Kafka producer the relay uses. An interface
// so tests can make publishing fail on purpose.
type Publisher interface {
	PublishRecords(ctx context.Context, records []kafkaproducer.Record) error
}

// ErrBusy means another relay holds the lock and is publishing right now.
// Not a failure: this relay just tries again later.
var ErrBusy = errors.New("outbox: another relay is publishing")

const (
	// DefaultLockID is the Postgres advisory lock every relay takes before
	// publishing. Any fixed number works, as long as nothing else in the
	// database uses it. This one is "LSOB" (LedgerSignal OutBox) in ASCII.
	DefaultLockID int64 = 0x4c534f42

	defaultBatchSize    = 100 // kafka-go's default batch size, so a batch is one produce request per partition
	defaultPollInterval = 500 * time.Millisecond
	defaultRetention    = 7 * 24 * time.Hour
	maxErrorBackoff     = 30 * time.Second
	pruneEvery          = time.Hour
)

// Relay moves rows from the outbox table to Kafka. Only DB and Publisher are
// required; zero values for the rest mean the defaults above.
type Relay struct {
	DB        *pgxpool.Pool
	Publisher Publisher

	BatchSize    int           // rows per publish
	PollInterval time.Duration // wait between polls when the outbox is empty
	Retention    time.Duration // how long published rows are kept before pruning
	LockID       int64         // advisory lock key; tests use their own
}

// PublishBatch publishes up to BatchSize unpublished rows, oldest first, and
// marks them published. It returns how many it published.
//
// It holds a transaction-scoped advisory lock for the whole batch, so only
// one relay publishes at a time, even with several service instances. That
// keeps events in id order. (SELECT ... FOR UPDATE SKIP LOCKED would let
// relays share the work, but two relays could then publish one account's
// events out of order.) If the lock is taken it returns ErrBusy right away.
//
// If publishing fails, nothing is marked and the same rows are retried next
// time. If publishing succeeds but the commit fails, they are published
// again: at-least-once, never lost.
func (r *Relay) PublishBatch(ctx context.Context) (int, error) {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return 0, err
	}
	// Rollback does nothing once Commit has succeeded, so it's safe to defer.
	// Rolling back also releases the advisory lock.
	defer tx.Rollback(ctx)

	var locked bool
	if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", r.lockID()).Scan(&locked); err != nil {
		return 0, err
	}
	if !locked {
		return 0, ErrBusy
	}

	rows, err := tx.Query(ctx, `
		SELECT id, event_key, payload
		FROM outbox
		WHERE published_at IS NULL
		ORDER BY id
		LIMIT $1`, r.batchSize())
	if err != nil {
		return 0, err
	}
	var ids []int64
	var records []kafkaproducer.Record
	for rows.Next() {
		var id int64
		var key string
		var payload []byte
		if err := rows.Scan(&id, &key, &payload); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
		records = append(records, kafkaproducer.Record{Key: []byte(key), Value: payload})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}

	if err := r.Publisher.PublishRecords(ctx, records); err != nil {
		return 0, err
	}

	if _, err := tx.Exec(ctx,
		"UPDATE outbox SET published_at = now() WHERE id = ANY($1)", ids,
	); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(ids), nil
}

// Drain publishes batches until the outbox is empty. Tests use it to publish
// a sync's events before checking Kafka.
func (r *Relay) Drain(ctx context.Context) (int, error) {
	total := 0
	for {
		n, err := r.PublishBatch(ctx)
		total += n
		if err != nil || n == 0 {
			return total, err
		}
	}
}

// Prune deletes rows published more than olderThan ago. Published rows are
// kept for a while only to help debugging ("was this event sent, and when?").
func (r *Relay) Prune(ctx context.Context, olderThan time.Duration) (int64, error) {
	tag, err := r.DB.Exec(ctx,
		"DELETE FROM outbox WHERE published_at < now() - make_interval(secs => $1)",
		olderThan.Seconds(),
	)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// Run publishes until ctx is cancelled. A full batch means there may be more
// waiting, so it goes again at once; otherwise it waits PollInterval. Errors
// (Kafka or Postgres down) back off exponentially up to 30s, and the rows
// stay in the outbox until a publish succeeds. About once an hour it prunes
// old published rows.
func (r *Relay) Run(ctx context.Context) {
	backoff := r.pollInterval()
	lastPrune := time.Time{}
	for {
		n, err := r.PublishBatch(ctx)
		wait := r.pollInterval()
		switch {
		case errors.Is(err, ErrBusy):
			// another instance is publishing; check again later
		case err != nil:
			if ctx.Err() != nil {
				return
			}
			log.Printf("outbox relay: publish failed, retrying in %s: %v", backoff, err)
			wait = backoff
			backoff = min(backoff*2, maxErrorBackoff)
		default:
			backoff = r.pollInterval()
			if n == r.batchSize() {
				wait = 0
			}
		}

		if time.Since(lastPrune) > pruneEvery {
			if pruned, err := r.Prune(ctx, r.retention()); err != nil {
				log.Printf("outbox relay: prune failed: %v", err)
			} else {
				lastPrune = time.Now()
				if pruned > 0 {
					log.Printf("outbox relay: pruned %d published rows", pruned)
				}
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func (r *Relay) batchSize() int {
	if r.BatchSize > 0 {
		return r.BatchSize
	}
	return defaultBatchSize
}

func (r *Relay) pollInterval() time.Duration {
	if r.PollInterval > 0 {
		return r.PollInterval
	}
	return defaultPollInterval
}

func (r *Relay) retention() time.Duration {
	if r.Retention > 0 {
		return r.Retention
	}
	return defaultRetention
}

func (r *Relay) lockID() int64 {
	if r.LockID != 0 {
		return r.LockID
	}
	return DefaultLockID
}
