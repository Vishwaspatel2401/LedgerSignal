// Package storage holds the SQL for items, transactions and the outbox.
package storage

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/plaid/plaid-go/v46/plaid"

	"ledgersignal/ingestion/internal/crypto"
)

// DBPool is what these functions need from a connection: a pool, a
// transaction, and the fakes in the tests all have it.
type DBPool interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// NewPool opens a connection pool for a postgres:// URL.
func NewPool(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	return pgxpool.New(ctx, databaseURL)
}

// SaveItem stores an item's encrypted access token, or replaces it if the item
// is already linked.
func SaveItem(ctx context.Context, pool DBPool, itemID string, encryptedToken []byte) error {
	_, err := pool.Exec(ctx,
		`INSERT INTO items (item_id, access_token_encrypted) VALUES ($1, $2)
		ON CONFLICT (item_id) DO UPDATE SET access_token_encrypted = EXCLUDED.access_token_encrypted`,
		itemID, encryptedToken,
	)
	return err
}

// GetAccessToken returns an item's decrypted access token, or pgx.ErrNoRows if
// there's no such item.
func GetAccessToken(ctx context.Context, pool DBPool, itemID string) (string, error) {
	var encrypted []byte
	err := pool.QueryRow(ctx,
		"SELECT access_token_encrypted FROM items WHERE item_id = $1", itemID,
	).Scan(&encrypted)
	if err != nil {
		return "", err
	}
	decrypted, err := crypto.Decrypt(encrypted)
	if err != nil {
		return "", err
	}
	return string(decrypted), nil
}

// SaveTransaction upserts one Plaid transaction: the whole payload as Plaid
// sent it, plus the normalized columns the risk engine and dashboard read.
func SaveTransaction(ctx context.Context, pool DBPool, itemID string, txn plaid.Transaction) error {
	rawPayload, err := json.Marshal(txn)
	if err != nil {
		return err
	}

	// Plaid's cleaned-up merchant name when it has one, else the raw name.
	merchantName := txn.GetMerchantName()
	if merchantName == "" {
		merchantName = txn.GetName()
	}

	// The newer category taxonomy; Plaid has deprecated the old array one.
	pfc := txn.GetPersonalFinanceCategory()
	category := pfc.GetPrimary()

	transactionDate, err := time.Parse("2006-01-02", txn.GetDate())
	if err != nil {
		return err
	}

	// A posted transaction points at the pending one it replaced. nil is
	// stored as NULL, which is different from an empty string.
	var pendingTransactionID *string
	if id := txn.GetPendingTransactionId(); id != "" {
		pendingTransactionID = &id
	}

	_, err = pool.Exec(ctx,
		`INSERT INTO transactions (
			item_id, account_id, plaid_transaction_id, raw_payload,
			amount, iso_currency_code, merchant_name, category,
			transaction_date, pending, pending_transaction_id, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now())
		ON CONFLICT (plaid_transaction_id) DO UPDATE SET
			raw_payload = EXCLUDED.raw_payload,
			amount = EXCLUDED.amount,
			iso_currency_code = EXCLUDED.iso_currency_code,
			merchant_name = EXCLUDED.merchant_name,
			category = EXCLUDED.category,
			transaction_date = EXCLUDED.transaction_date,
			pending = EXCLUDED.pending,
			pending_transaction_id = EXCLUDED.pending_transaction_id,
			-- Plaid listing it in added or modified means it's live.
			removed_at = NULL,
			updated_at = now()`,
		itemID,
		txn.GetAccountId(),
		txn.GetTransactionId(),
		rawPayload,
		txn.GetAmount(),
		txn.GetIsoCurrencyCode(),
		merchantName,
		category,
		transactionDate,
		txn.GetPending(),
		pendingTransactionID,
	)
	return err
}

// GetSyncCursor returns where this item's last /transactions/sync finished.
// An empty string means the item has never been synced.
func GetSyncCursor(ctx context.Context, pool DBPool, itemID string) (string, error) {
	var cursor string
	err := pool.QueryRow(ctx,
		"SELECT COALESCE(sync_cursor, '') FROM items WHERE item_id = $1", itemID,
	).Scan(&cursor)
	return cursor, err
}

// AdvanceSyncCursor moves an item's cursor from `from` to `to`, but only if
// it is still `from`: it reports false if another sync of the same item
// committed first. Without that check a slow sync could commit after a newer
// one and undo it, bringing back a removed pending transaction and moving
// the cursor backwards (decision 62).
//
// Call it first in the database transaction that stores the sync's changes
// and outbox rows. The UPDATE locks the item's row until that transaction
// ends, so a second sync of the same item waits here, then finds the cursor
// moved, before it has written anything.
func AdvanceSyncCursor(ctx context.Context, pool DBPool, itemID, from, to string) (bool, error) {
	tag, err := pool.Exec(ctx,
		"UPDATE items SET sync_cursor = $3 WHERE item_id = $1 AND COALESCE(sync_cursor, '') = $2",
		itemID, from, to,
	)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// MarkTransactionRemoved soft-deletes a transaction Plaid listed in `removed`
// and returns its stored raw_payload, so the caller can publish a removal event.
// found is false if we never stored that transaction, which is normal: a
// pending transaction can appear and disappear between two syncs.
// COALESCE keeps the first removal time if the same removal is applied twice.
func MarkTransactionRemoved(ctx context.Context, pool DBPool, plaidTransactionID string) (rawPayload []byte, found bool, err error) {
	err = pool.QueryRow(ctx,
		`UPDATE transactions
		SET removed_at = COALESCE(removed_at, now()), updated_at = now()
		WHERE plaid_transaction_id = $1
		RETURNING raw_payload`,
		plaidTransactionID,
	).Scan(&rawPayload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return rawPayload, true, nil
}

// CountTransactions returns how many live transactions an item has stored.
func CountTransactions(ctx context.Context, pool DBPool, itemID string) (int, error) {
	var n int
	err := pool.QueryRow(ctx,
		"SELECT count(*) FROM transactions WHERE item_id = $1 AND removed_at IS NULL", itemID,
	).Scan(&n)
	return n, err
}

// InsertOutboxEvent queues one event for the outbox relay to publish. Call it
// inside the same database transaction as the change it describes: if that
// transaction rolls back, the event disappears with it.
func InsertOutboxEvent(ctx context.Context, pool DBPool, key string, payload []byte) error {
	_, err := pool.Exec(ctx,
		"INSERT INTO outbox (event_key, payload) VALUES ($1, $2)",
		key, payload,
	)
	return err
}
