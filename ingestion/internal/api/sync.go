package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/plaid/plaid-go/v46/plaid"

	"ledgersignal/ingestion/internal/events"
	"ledgersignal/ingestion/internal/plaidclient"
	"ledgersignal/ingestion/internal/storage"
)

// maxSyncRestarts caps how many times one sync starts over because Plaid's
// data changed mid-pagination. If it keeps happening, give up and let the
// worker pool retry later with backoff instead of looping forever.
const maxSyncRestarts = 3

// maxCursorRaces caps how many times one sync starts over because another
// sync of the same item committed first. Each start-over only fetches what
// the winner didn't already store, so losing more than once is rare.
const maxCursorRaces = 3

// errCursorMoved means another sync of the same item committed while this
// one was fetching, so this sync's changes may be older than what's stored.
var errCursorMoved = errors.New("another sync of this item committed first")

// SyncResult counts what one sync changed.
type SyncResult struct {
	Added    int `json:"added"`
	Modified int `json:"modified"`
	Removed  int `json:"removed"`
}

// syncChanges is everything that changed since the stored cursor, gathered
// across every page, plus the cursor to save once it has all been applied.
type syncChanges struct {
	Added      []plaid.Transaction
	Modified   []plaid.Transaction
	Removed    []plaid.RemovedTransaction
	NextCursor string
}

// pageFetcher fetches one page of changes after a cursor. Production code
// passes a closure around plaidclient.SyncTransactionsPage; tests pass a
// scripted fake, so the paging and restart rules can be tested without Plaid.
type pageFetcher func(ctx context.Context, cursor string) (plaidclient.SyncPage, error)

// SyncItemTransactions brings one item's stored transactions in line with
// Plaid:
//
//  1. Fetch every page of changes since the saved cursor.
//  2. In one database transaction: save the new cursor (only if no other
//     sync of this item moved it meanwhile, otherwise start again from step
//     1), apply the changes and queue one outbox event per change.
//
// It never talks to Kafka. The outbox relay publishes the queued events
// separately (internal/outbox), so a Kafka outage can't fail a sync, and the
// cursor, the rows and the events always commit together or not at all.
//
// If anything fails before the commit, nothing was written and the cursor
// hasn't moved, so the worker pool's retry fetches the same changes again.
func SyncItemTransactions(ctx context.Context, plaidClient *plaid.APIClient, db *pgxpool.Pool, itemID string) (SyncResult, error) {
	accessToken, err := storage.GetAccessToken(ctx, db, itemID)
	if err != nil {
		return SyncResult{}, err
	}
	fetch := func(ctx context.Context, cursor string) (plaidclient.SyncPage, error) {
		return plaidclient.SyncTransactionsPage(ctx, plaidClient, accessToken, cursor)
	}

	// Two webhooks for one item can run two syncs at once. If another sync
	// commits while this one is fetching, this one's changes may be older
	// than what's now stored, so it throws them away and starts again from
	// the cursor the other sync saved (decision 62).
	for race := 1; ; race++ {
		cursor, err := storage.GetSyncCursor(ctx, db, itemID)
		if err != nil {
			return SyncResult{}, err
		}
		changes, err := fetchAllChanges(ctx, fetch, cursor)
		if err != nil {
			return SyncResult{}, err
		}
		err = applyChanges(ctx, db, itemID, cursor, changes)
		if errors.Is(err, errCursorMoved) && race < maxCursorRaces {
			continue
		}
		if err != nil {
			return SyncResult{}, err
		}
		return SyncResult{
			Added:    len(changes.Added),
			Modified: len(changes.Modified),
			Removed:  len(changes.Removed),
		}, nil
	}
}

// fetchAllChanges pages through every change after startCursor. If Plaid
// reports that the data changed mid-pagination, everything fetched so far is
// thrown away and the whole loop starts again from startCursor, as Plaid's
// docs require. Restarting from the latest page's cursor instead could skip
// or duplicate changes.
func fetchAllChanges(ctx context.Context, fetch pageFetcher, startCursor string) (syncChanges, error) {
	for attempt := 1; attempt <= maxSyncRestarts; attempt++ {
		changes, err := fetchPages(ctx, fetch, startCursor)
		if errors.Is(err, plaidclient.ErrSyncMutation) {
			continue
		}
		return changes, err
	}
	return syncChanges{}, fmt.Errorf("sync restarted %d times: %w", maxSyncRestarts, plaidclient.ErrSyncMutation)
}

// fetchPages makes one pass from cursor until Plaid says there are no more pages.
func fetchPages(ctx context.Context, fetch pageFetcher, cursor string) (syncChanges, error) {
	var changes syncChanges
	for {
		page, err := fetch(ctx, cursor)
		if err != nil {
			return syncChanges{}, err
		}
		changes.Added = append(changes.Added, page.Added...)
		changes.Modified = append(changes.Modified, page.Modified...)
		changes.Removed = append(changes.Removed, page.Removed...)
		cursor = page.NextCursor
		if !page.HasMore {
			changes.NextCursor = cursor
			return changes, nil
		}
	}
}

// applyChanges writes every change, its outbox event, and the new cursor in
// one database transaction, so readers never see half a sync. That matters
// for pending -> posted: the posted transaction is added and the pending one
// removed in the same commit, so there's no moment where both count towards
// a total. And because the outbox rows and the cursor are in the same commit,
// the cursor can only move forward once every event is safely queued.
func applyChanges(ctx context.Context, db *pgxpool.Pool, itemID, fromCursor string, changes syncChanges) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	// Rollback does nothing once Commit has succeeded, so it's safe to defer.
	defer tx.Rollback(ctx)

	// Move the cursor first: it fails if another sync got there first, before
	// anything is written, and it locks the item's row until commit, so two
	// syncs of one item never apply changes at the same time.
	moved, err := storage.AdvanceSyncCursor(ctx, tx, itemID, fromCursor, changes.NextCursor)
	if err != nil {
		return err
	}
	if !moved {
		return errCursorMoved
	}

	// Added, then modified, then removed: a transaction that was added and
	// then removed within the same sync must end up removed. The outbox rows
	// are queued in the same order, so the relay publishes them in it too.
	for _, txn := range changes.Added {
		if err := storage.SaveTransaction(ctx, tx, itemID, txn); err != nil {
			return err
		}
		if err := queueEvent(ctx, tx, txn, events.EventTypeAdded); err != nil {
			return err
		}
	}
	for _, txn := range changes.Modified {
		if err := storage.SaveTransaction(ctx, tx, itemID, txn); err != nil {
			return err
		}
		if err := queueEvent(ctx, tx, txn, events.EventTypeModified); err != nil {
			return err
		}
	}
	for _, r := range changes.Removed {
		rawPayload, found, err := storage.MarkTransactionRemoved(ctx, tx, r.GetTransactionId())
		if err != nil {
			return err
		}
		if !found {
			continue // never stored, so there's nothing to remove or announce
		}
		// The removal event describes the transaction as we stored it:
		// Plaid's `removed` entry carries only the ID.
		var txn plaid.Transaction
		if err := json.Unmarshal(rawPayload, &txn); err != nil {
			return fmt.Errorf("decode stored transaction %s: %w", r.GetTransactionId(), err)
		}
		if err := queueEvent(ctx, tx, txn, events.EventTypeRemoved); err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

// queueEvent builds the event for one change and adds it to the outbox,
// keyed by account so the relay keeps each account's events in order.
func queueEvent(ctx context.Context, db storage.DBPool, txn plaid.Transaction, eventType string) error {
	event, err := buildTransactionEvent(txn, eventType)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return storage.InsertOutboxEvent(ctx, db, event.AccountID, payload)
}
