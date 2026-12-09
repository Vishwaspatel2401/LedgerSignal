// Package syncqueue keeps "this item needs a sync" in Postgres, and runs the
// syncs (decision 64). It replaces an in-memory worker pool: once the
// webhook handler answers 200, Plaid never sends that webhook again, so a
// request that only lived in memory was lost in a crash.
//
// One row per item in sync_requests:
//
//   - Request upserts the row. A second webhook for an item that's already
//     waiting just bumps its version, so duplicates cost nothing.
//   - A worker claims a row by pushing its not_before one lease ahead, with
//     FOR UPDATE SKIP LOCKED so workers (in this process or another) never
//     claim the same row. It renews the lease while the sync runs, so an
//     item is never synced twice at once, even across instances.
//   - When the sync succeeds, the row is deleted, but only if its version is
//     unchanged. If a webhook arrived while it ran, the row is released to
//     run once more: the sync may have fetched before that data existed.
//   - When the sync fails, the row is retried with backoff, then parked
//     (not_before = 'infinity') until the next webhook for the item.
//   - If the process dies mid-sync, nothing is renewed, the lease runs out,
//     and any worker takes the row over.
package syncqueue

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SyncFunc syncs one item. It must be safe to run again for the same item:
// a request can be retried, or taken over after a crash.
type SyncFunc func(ctx context.Context, itemID string) error

// ErrUnknownItem means there's no stored item with that ID, so there's
// nothing to sync.
var ErrUnknownItem = errors.New("no such item")

// Queue runs syncs requested through Request.
type Queue struct {
	db   *pgxpool.Pool
	sync SyncFunc

	workers     int
	lease       time.Duration // how long a claim lasts without renewal
	poll        time.Duration // how often idle workers look for rows Request didn't wake them for
	baseDelay   time.Duration // first retry delay; x4 each attempt
	maxDelay    time.Duration
	maxAttempts int // then the row is parked until the next webhook

	wake chan struct{}
}

// New builds a queue. Call Run to start its workers.
func New(db *pgxpool.Pool, sync SyncFunc) *Queue {
	q := &Queue{
		db: db, sync: sync,
		workers: 3,
		// Short enough that a crash delays a sync by seconds, not minutes;
		// renewed every lease/3 while the sync runs, so long syncs keep it.
		lease:       30 * time.Second,
		poll:        time.Second,
		baseDelay:   2 * time.Second,
		maxDelay:    time.Hour,
		maxAttempts: 8, // 2 s, 8 s, 32 s, 2 m, 8.5 m, 34 m, 1 h: parked after about 2 hours
	}
	q.wake = make(chan struct{}, q.workers)
	return q
}

// Request records that itemID needs a sync, and wakes a worker. It reports
// whether this added a request (false: one was already waiting or running,
// and this one is folded into it). Once it returns nil, the sync will
// happen, even if this process dies next.
func (q *Queue) Request(ctx context.Context, itemID string) (added bool, err error) {
	err = q.db.QueryRow(ctx, `
		INSERT INTO sync_requests (item_id) VALUES ($1)
		ON CONFLICT (item_id) DO UPDATE SET
			version = sync_requests.version + 1,
			requested_at = now(),
			-- A parked request (it kept failing) gets a fresh start.
			attempts = CASE WHEN sync_requests.not_before = 'infinity' THEN 0 ELSE sync_requests.attempts END,
			not_before = CASE WHEN sync_requests.not_before = 'infinity' THEN now() ELSE sync_requests.not_before END
		RETURNING xmax = 0`, // xmax is 0 on a row this statement inserted, not updated
		itemID,
	).Scan(&added)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" { // foreign_key_violation
		return false, ErrUnknownItem
	}
	if err != nil {
		return false, err
	}
	q.Wake()
	return added, nil
}

// Run starts the workers and returns at once. They stop when ctx is done.
func (q *Queue) Run(ctx context.Context) {
	for i := 0; i < q.workers; i++ {
		go q.work(ctx)
	}
}

func (q *Queue) work(ctx context.Context) {
	for ctx.Err() == nil {
		did, err := q.runOne(ctx)
		if err != nil {
			log.Printf("syncqueue: %v", err)
		}
		if did {
			continue // there may be more waiting
		}
		select {
		case <-ctx.Done():
		case <-q.wake:
		case <-time.After(q.poll):
		}
	}
}

// claimed is one row a worker holds.
type claimed struct {
	itemID   string
	version  int64
	attempts int
}

// runOne claims one row that's due, syncs it and records the outcome. It
// reports whether there was a row to claim.
func (q *Queue) runOne(ctx context.Context) (bool, error) {
	c, err := q.claim(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim: %w", err)
	}

	syncErr := q.syncWithLease(ctx, c)
	if syncErr == nil {
		return true, q.finish(ctx, c)
	}
	return true, q.fail(ctx, c, syncErr)
}

func (q *Queue) claim(ctx context.Context) (claimed, error) {
	var c claimed
	err := q.db.QueryRow(ctx, `
		UPDATE sync_requests
		SET not_before = now() + make_interval(secs => $1), attempts = attempts + 1
		WHERE item_id = (
			SELECT item_id FROM sync_requests
			WHERE not_before <= now()
			ORDER BY not_before
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING item_id, version, attempts`,
		q.lease.Seconds(),
	).Scan(&c.itemID, &c.version, &c.attempts)
	return c, err
}

// syncWithLease runs the sync, renewing the claim every lease/3 so that no
// other worker takes the item over while it's still running.
func (q *Queue) syncWithLease(ctx context.Context, c claimed) error {
	done := make(chan struct{})
	defer close(done)
	go func() {
		t := time.NewTicker(q.lease / 3)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				_, err := q.db.Exec(ctx,
					`UPDATE sync_requests SET not_before = now() + make_interval(secs => $2) WHERE item_id = $1`,
					c.itemID, q.lease.Seconds())
				if err != nil {
					log.Printf("syncqueue: renew lease for %s: %v", c.itemID, err)
				}
			}
		}
	}()
	return q.sync(ctx, c.itemID)
}

// finish deletes the row if no webhook arrived during the sync. If one did,
// the row is released straight away, so the item syncs once more.
func (q *Queue) finish(ctx context.Context, c claimed) error {
	tag, err := q.db.Exec(ctx, `DELETE FROM sync_requests WHERE item_id = $1 AND version = $2`, c.itemID, c.version)
	if err != nil {
		return fmt.Errorf("finish %s: %w", c.itemID, err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	_, err = q.db.Exec(ctx,
		`UPDATE sync_requests SET not_before = now(), attempts = 0, last_error = NULL WHERE item_id = $1`, c.itemID)
	if err != nil {
		return fmt.Errorf("release %s to sync again: %w", c.itemID, err)
	}
	q.Wake()
	return nil
}

// fail schedules a retry with backoff, or parks the row after maxAttempts.
func (q *Queue) fail(ctx context.Context, c claimed, syncErr error) error {
	if c.attempts >= q.maxAttempts {
		log.Printf("syncqueue: %s failed %d times, parked until its next webhook: %v", c.itemID, c.attempts, syncErr)
		_, err := q.db.Exec(ctx,
			`UPDATE sync_requests SET not_before = 'infinity', last_error = $2 WHERE item_id = $1`,
			c.itemID, syncErr.Error())
		return err
	}
	delay := q.backoff(c.attempts)
	log.Printf("syncqueue: %s failed (attempt %d), retrying in %s: %v", c.itemID, c.attempts, delay, syncErr)
	_, err := q.db.Exec(ctx,
		`UPDATE sync_requests SET not_before = now() + make_interval(secs => $2), last_error = $3 WHERE item_id = $1`,
		c.itemID, delay.Seconds(), syncErr.Error())
	return err
}

func (q *Queue) backoff(attempts int) time.Duration {
	d := q.baseDelay
	for i := 1; i < attempts && d < q.maxDelay; i++ {
		d *= 4
	}
	return min(d, q.maxDelay)
}

// Wake nudges an idle worker to look for due rows now rather than at its
// next poll.
func (q *Queue) Wake() {
	select {
	case q.wake <- struct{}{}:
	default: // every worker already has a wake-up waiting
	}
}
