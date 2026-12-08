package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/plaid/plaid-go/v46/plaid"

	"ledgersignal/ingestion/internal/events"
	kafkaproducer "ledgersignal/ingestion/internal/kafka"
	"ledgersignal/ingestion/internal/plaidclient"
	"ledgersignal/ingestion/internal/storage"
)

// maxSyncRestarts caps how many times one sync starts over because Plaid's
// data changed mid-pagination. If it keeps happening, give up and let the
// worker pool retry later with backoff instead of looping forever.
const maxSyncRestarts = 3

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
// Plaid. The order of the steps is what makes it safe to fail at any point:
//
//  1. Fetch every page of changes since the saved cursor.
//  2. Apply them all in one database transaction.
//  3. Publish one Kafka event per change.
//  4. Save the new cursor, last.
//
// If anything fails before step 4, the cursor hasn't moved, so the worker
// pool's retry fetches the same changes again. Re-applying them is harmless
// (upserts, and removal keeps its first timestamp) and consumers are
// idempotent, so the worst case is a duplicate event, never a lost change.
func SyncItemTransactions(ctx context.Context, plaidClient *plaid.APIClient, db *pgxpool.Pool, producer *kafkaproducer.Producer, itemID string) (SyncResult, error) {
	accessToken, err := storage.GetAccessToken(ctx, db, itemID)
	if err != nil {
		return SyncResult{}, err
	}
	cursor, err := storage.GetSyncCursor(ctx, db, itemID)
	if err != nil {
		return SyncResult{}, err
	}

	fetch := func(ctx context.Context, cursor string) (plaidclient.SyncPage, error) {
		return plaidclient.SyncTransactionsPage(ctx, plaidClient, accessToken, cursor)
	}
	changes, err := fetchAllChanges(ctx, fetch, cursor)
	if err != nil {
		return SyncResult{}, err
	}

	removed, err := applyChanges(ctx, db, itemID, changes)
	if err != nil {
		return SyncResult{}, err
	}

	for _, txn := range changes.Added {
		if err := publishTransactionEvent(ctx, producer, txn, events.EventTypeAdded); err != nil {
			return SyncResult{}, err
		}
	}
	for _, txn := range changes.Modified {
		if err := publishTransactionEvent(ctx, producer, txn, events.EventTypeModified); err != nil {
			return SyncResult{}, err
		}
	}
	for _, txn := range removed {
		if err := publishTransactionEvent(ctx, producer, txn, events.EventTypeRemoved); err != nil {
			return SyncResult{}, err
		}
	}

	if err := storage.SaveSyncCursor(ctx, db, itemID, changes.NextCursor); err != nil {
		return SyncResult{}, err
	}

	return SyncResult{
		Added:    len(changes.Added),
		Modified: len(changes.Modified),
		Removed:  len(changes.Removed),
	}, nil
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

// applyChanges writes every change in one database transaction, so readers
// never see half a sync. That matters for pending -> posted: the posted
// transaction is added and the pending one removed in the same commit, so
// there's no moment where both count towards a total.
//
// It returns the stored versions of the removed transactions we knew about,
// so the caller can publish a removal event for each one.
func applyChanges(ctx context.Context, db *pgxpool.Pool, itemID string, changes syncChanges) ([]plaid.Transaction, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	// Rollback does nothing once Commit has succeeded, so it's safe to defer.
	defer tx.Rollback(ctx)

	// Added, then modified, then removed: a transaction that was added and
	// then removed within the same sync must end up removed.
	for _, txn := range changes.Added {
		if err := storage.SaveTransaction(ctx, tx, itemID, txn); err != nil {
			return nil, err
		}
	}
	for _, txn := range changes.Modified {
		if err := storage.SaveTransaction(ctx, tx, itemID, txn); err != nil {
			return nil, err
		}
	}

	var removed []plaid.Transaction
	for _, r := range changes.Removed {
		rawPayload, found, err := storage.MarkTransactionRemoved(ctx, tx, r.GetTransactionId())
		if err != nil {
			return nil, err
		}
		if !found {
			continue // never stored, so there's nothing to remove or announce
		}
		var txn plaid.Transaction
		if err := json.Unmarshal(rawPayload, &txn); err != nil {
			return nil, fmt.Errorf("decode stored transaction %s: %w", r.GetTransactionId(), err)
		}
		removed = append(removed, txn)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return removed, nil
}
