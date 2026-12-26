// Package demo keeps the live demo's data current. Every night it adds the
// day's purchases for one made-up customer to a real Plaid Sandbox item, and
// has Plaid send the webhook. They then arrive the way any customer's would:
// webhook, sync, outbox, Kafka, score, summary. A demo that looks right in the
// morning means that whole path worked overnight.
package demo

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"

	"ledgersignal/ingestion/internal/api"
	"ledgersignal/ingestion/internal/plaidclient"
	"ledgersignal/ingestion/internal/storage"
)

const (
	// historyDays is how much history the demo item starts with, so the risk
	// rules have something to compare with from the first night.
	historyDays = 60
	// maxCatchUp limits how many missed days one run fills in.
	maxCatchUp      = 30
	startingBalance = 3800
)

// ErrWebhookMissing means the new purchases never arrived through the webhook.
var ErrWebhookMissing = errors.New("the webhook brought nothing; synced directly instead")

// Job adds the demo customer's purchases up to Today.
type Job struct {
	Server *api.Server // its queue's workers don't run here: the service syncs
	Today  time.Time

	Wait time.Duration // how long to wait for the service to sync
	Poll time.Duration
}

// Run links the demo item if there isn't one, then adds every day since its
// last stored transaction. Running it twice in a day adds nothing.
func (j *Job) Run(ctx context.Context) error {
	today := j.Today.UTC().Truncate(24 * time.Hour)

	itemID, err := j.item(ctx, today)
	if err != nil {
		return err
	}
	last, err := j.lastDay(ctx, itemID)
	if err != nil {
		return err
	}
	if last.IsZero() { // just linked, or its first sync hasn't finished
		if last, err = j.syncUntil(ctx, itemID, today.AddDate(0, 0, -historyDays)); err != nil {
			return fmt.Errorf("waiting for the first sync: %w", err)
		}
	}
	if !last.Before(today) {
		log.Printf("demo: up to date, the last transaction is from %s", last.Format(time.DateOnly))
		return nil
	}

	token, err := storage.GetAccessToken(ctx, j.Server.DB, itemID)
	if err != nil {
		return err
	}
	first := last.AddDate(0, 0, 1)
	if oldest := today.AddDate(0, 0, 1-maxCatchUp); first.Before(oldest) {
		first = oldest
	}
	for day := first; !day.After(today); day = day.AddDate(0, 0, 1) {
		purchases := Day(day)
		if err := plaidclient.AddSandboxTransactions(ctx, j.Server.Plaid, token, purchases); err != nil {
			return fmt.Errorf("adding %s: %w", day.Format(time.DateOnly), err)
		}
		log.Printf("demo: added %d transactions for %s", len(purchases), day.Format(time.DateOnly))
	}
	return j.deliver(ctx, itemID, token, today)
}

// deliver gets the new purchases synced: through a real Plaid webhook if this
// deployment has an address Plaid can reach, else by queueing the sync. If
// the webhook doesn't work the demo is still brought up to date, but the run
// fails, so a broken webhook shows up in the nightly log.
func (j *Job) deliver(ctx context.Context, itemID, token string, today time.Time) error {
	var webhookErr error
	if j.Server.WebhookURL != "" {
		webhookErr = plaidclient.FireSandboxWebhook(ctx, j.Server.Plaid, token, "SYNC_UPDATES_AVAILABLE")
		if webhookErr == nil {
			if _, webhookErr = j.waitFor(ctx, itemID, today, func() error { return nil }); webhookErr == nil {
				log.Print("demo: the webhook arrived and the new transactions are stored")
				return nil
			}
		}
		webhookErr = fmt.Errorf("%w: %w", ErrWebhookMissing, webhookErr)
	}
	if _, err := j.syncUntil(ctx, itemID, today); err != nil {
		return errors.Join(webhookErr, err)
	}
	if webhookErr == nil {
		log.Print("demo: no webhook address set; synced through the queue")
	}
	return webhookErr
}

// item returns the demo item's ID, linking one with its history if needed.
func (j *Job) item(ctx context.Context, today time.Time) (string, error) {
	var itemID string
	err := j.Server.DB.QueryRow(ctx, "SELECT item_id FROM items WHERE demo ORDER BY created_at DESC LIMIT 1").Scan(&itemID)
	if err == nil || !errors.Is(err, pgx.ErrNoRows) {
		return itemID, err
	}

	var history []plaidclient.CustomSandboxTransaction
	for ago := historyDays; ago > 0; ago-- {
		history = append(history, Day(today.AddDate(0, 0, -ago))...)
	}
	publicToken, err := plaidclient.CreateCustomSandboxPublicToken(ctx, j.Server.Plaid, startingBalance, history, j.Server.WebhookURL)
	if err != nil {
		return "", fmt.Errorf("creating the demo item: %w", err)
	}
	itemID, queued, err := j.Server.Link(ctx, publicToken, "demo")
	if err != nil {
		return "", fmt.Errorf("linking the demo item: %w", err)
	}
	if _, err := j.Server.DB.Exec(ctx, "UPDATE items SET demo = true WHERE item_id = $1", itemID); err != nil {
		return "", err
	}
	if !queued {
		return "", errors.New("the demo item's first sync wasn't queued; run this again")
	}
	log.Printf("demo: linked a new item with %d transactions of history", len(history))
	return itemID, nil
}

// syncUntil has the service sync the item until a transaction from day or
// later is stored. Once isn't enough: Plaid answers a new item's first sync
// with an empty page while it's still preparing the data.
func (j *Job) syncUntil(ctx context.Context, itemID string, day time.Time) (time.Time, error) {
	return j.waitFor(ctx, itemID, day, func() error {
		_, err := j.Server.Syncs.Request(ctx, itemID)
		return err
	})
}

// waitFor waits until the item has a stored transaction from day or later, and
// returns the date of its latest. It calls nudge before each look.
func (j *Job) waitFor(ctx context.Context, itemID string, day time.Time, nudge func() error) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, j.Wait)
	defer cancel()
	for {
		if err := nudge(); err != nil {
			return time.Time{}, err
		}
		last, err := j.lastDay(ctx, itemID)
		if err != nil {
			return time.Time{}, err
		}
		if !last.IsZero() && !last.Before(day) {
			return last, nil
		}
		select {
		case <-ctx.Done():
			return time.Time{}, fmt.Errorf("nothing from %s or later was stored within %s", day.Format(time.DateOnly), j.Wait)
		case <-time.After(j.Poll):
		}
	}
}

// lastDay is the date of the item's latest transaction, or the zero time.
func (j *Job) lastDay(ctx context.Context, itemID string) (time.Time, error) {
	var last *time.Time
	err := j.Server.DB.QueryRow(ctx,
		"SELECT max(transaction_date) FROM transactions WHERE item_id = $1 AND removed_at IS NULL", itemID,
	).Scan(&last)
	if err != nil || last == nil {
		return time.Time{}, err
	}
	return *last, nil
}
