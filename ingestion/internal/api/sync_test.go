package api

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/plaid/plaid-go/v46/plaid"

	"ledgersignal/ingestion/internal/plaidclient"
)

// scriptedPlaid is a fake /transactions/sync. Each call returns the next
// scripted response in order and records which cursor it was asked for.
type scriptedPlaid struct {
	responses []scriptedResponse
	cursors   []string
}

type scriptedResponse struct {
	page plaidclient.SyncPage
	err  error
}

func (s *scriptedPlaid) fetch(ctx context.Context, cursor string) (plaidclient.SyncPage, error) {
	s.cursors = append(s.cursors, cursor)
	if len(s.cursors) > len(s.responses) {
		return plaidclient.SyncPage{}, errors.New("test asked for more pages than were scripted")
	}
	r := s.responses[len(s.cursors)-1]
	return r.page, r.err
}

func txn(id string) plaid.Transaction {
	var t plaid.Transaction
	t.SetTransactionId(id)
	return t
}

func removedTxn(id string) plaid.RemovedTransaction {
	var r plaid.RemovedTransaction
	r.SetTransactionId(id)
	return r
}

func ids(txns []plaid.Transaction) []string {
	out := []string{}
	for _, t := range txns {
		out = append(out, t.GetTransactionId())
	}
	return out
}

func TestFetchAllChanges_CollectsEveryPage(t *testing.T) {
	plaidAPI := &scriptedPlaid{responses: []scriptedResponse{
		{page: plaidclient.SyncPage{Added: []plaid.Transaction{txn("a1")}, NextCursor: "c1", HasMore: true}},
		{page: plaidclient.SyncPage{Modified: []plaid.Transaction{txn("m1")}, NextCursor: "c2", HasMore: true}},
		{page: plaidclient.SyncPage{Removed: []plaid.RemovedTransaction{removedTxn("r1")}, NextCursor: "c3", HasMore: false}},
	}}

	changes, err := fetchAllChanges(context.Background(), plaidAPI.fetch, "start")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Each page must be requested with the previous page's cursor.
	if want := []string{"start", "c1", "c2"}; !reflect.DeepEqual(plaidAPI.cursors, want) {
		t.Errorf("requested cursors %v, want %v", plaidAPI.cursors, want)
	}
	if got := ids(changes.Added); !reflect.DeepEqual(got, []string{"a1"}) {
		t.Errorf("added %v, want [a1]", got)
	}
	if got := ids(changes.Modified); !reflect.DeepEqual(got, []string{"m1"}) {
		t.Errorf("modified %v, want [m1]", got)
	}
	if len(changes.Removed) != 1 || changes.Removed[0].GetTransactionId() != "r1" {
		t.Errorf("removed %+v, want [r1]", changes.Removed)
	}
	// The cursor to save is the LAST page's cursor.
	if changes.NextCursor != "c3" {
		t.Errorf("next cursor %q, want %q", changes.NextCursor, "c3")
	}
}

func TestFetchAllChanges_RestartsFromOriginalCursorAfterMutation(t *testing.T) {
	plaidAPI := &scriptedPlaid{responses: []scriptedResponse{
		// First attempt: page 1 succeeds, page 2 reports a mutation.
		{page: plaidclient.SyncPage{Added: []plaid.Transaction{txn("stale")}, NextCursor: "c1", HasMore: true}},
		{err: plaidclient.ErrSyncMutation},
		// Second attempt, from the original cursor: both pages succeed.
		{page: plaidclient.SyncPage{Added: []plaid.Transaction{txn("a1")}, NextCursor: "c1b", HasMore: true}},
		{page: plaidclient.SyncPage{Added: []plaid.Transaction{txn("a2")}, NextCursor: "c2b", HasMore: false}},
	}}

	changes, err := fetchAllChanges(context.Background(), plaidAPI.fetch, "start")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// After the mutation, the loop must go back to "start", not continue from "c1".
	if want := []string{"start", "c1", "start", "c1b"}; !reflect.DeepEqual(plaidAPI.cursors, want) {
		t.Errorf("requested cursors %v, want %v", plaidAPI.cursors, want)
	}
	// Nothing from the abandoned attempt may survive.
	if got := ids(changes.Added); !reflect.DeepEqual(got, []string{"a1", "a2"}) {
		t.Errorf("added %v, want [a1 a2]", got)
	}
	if changes.NextCursor != "c2b" {
		t.Errorf("next cursor %q, want %q", changes.NextCursor, "c2b")
	}
}

func TestFetchAllChanges_GivesUpAfterRepeatedMutations(t *testing.T) {
	var responses []scriptedResponse
	for i := 0; i < maxSyncRestarts; i++ {
		responses = append(responses, scriptedResponse{err: plaidclient.ErrSyncMutation})
	}
	plaidAPI := &scriptedPlaid{responses: responses}

	_, err := fetchAllChanges(context.Background(), plaidAPI.fetch, "start")
	if !errors.Is(err, plaidclient.ErrSyncMutation) {
		t.Fatalf("expected ErrSyncMutation after %d attempts, got %v", maxSyncRestarts, err)
	}
	if len(plaidAPI.cursors) != maxSyncRestarts {
		t.Errorf("expected %d attempts, got %d", maxSyncRestarts, len(plaidAPI.cursors))
	}
}

func TestFetchAllChanges_OtherErrorsAreNotRetried(t *testing.T) {
	boom := errors.New("ITEM_LOGIN_REQUIRED")
	plaidAPI := &scriptedPlaid{responses: []scriptedResponse{{err: boom}}}

	_, err := fetchAllChanges(context.Background(), plaidAPI.fetch, "start")
	if !errors.Is(err, boom) {
		t.Fatalf("expected the original error, got %v", err)
	}
	if len(plaidAPI.cursors) != 1 {
		t.Errorf("expected exactly 1 call, got %d", len(plaidAPI.cursors))
	}
}

func TestFetchAllChanges_EmptySyncStillAdvancesCursor(t *testing.T) {
	plaidAPI := &scriptedPlaid{responses: []scriptedResponse{
		{page: plaidclient.SyncPage{NextCursor: "c1", HasMore: false}},
	}}

	changes, err := fetchAllChanges(context.Background(), plaidAPI.fetch, "start")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if changes.NextCursor != "c1" {
		t.Errorf("next cursor %q, want %q", changes.NextCursor, "c1")
	}
	if len(changes.Added)+len(changes.Modified)+len(changes.Removed) != 0 {
		t.Errorf("expected no changes, got %+v", changes)
	}
}
