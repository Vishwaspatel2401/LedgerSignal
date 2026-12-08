package api

// Replays REAL Plaid Sandbox responses through the real sync.
//
// testdata/sandbox_dynamic_sync.json.gz was recorded from Plaid Sandbox by
// cmd/record-sandbox-sync, using the "user_transactions_dynamic" test user:
//
//	initial        331 transactions across 7 accounts, 15 of them pending
//	after_refresh  /transactions/refresh posted all 15: each pending ID is in
//	               `removed`, and its posted version is in `added` with
//	               pending_transaction_id pointing back to it; plus 18 new
//	               pending transactions
//	steady         nothing new
//
// The scripted tests in sync_integration_test.go check our logic against
// what Plaid's docs say. This one checks it against what Plaid actually
// sent, so a difference between the docs and reality (a field shape, how
// pending -> posted is reported) would show up here.
//
// The expected state is worked out independently from the recording (see
// expectedFromRecording), then compared with what the real sync stored and
// published.

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"testing"
)

const recordingPath = "testdata/sandbox_dynamic_sync.json.gz"

type recording struct {
	RecordedAt string `json:"recorded_at"`
	Rounds     []struct {
		Label string `json:"label"`
		Pages []struct {
			Cursor string          `json:"cursor"`
			Status int             `json:"status"`
			Body   json.RawMessage `json:"body"`
		} `json:"pages"`
	} `json:"rounds"`
}

// recordedTxn is the part of a real Plaid transaction the oracle needs.
type recordedTxn struct {
	ID        string  `json:"transaction_id"`
	Amount    float64 `json:"amount"`
	Pending   bool    `json:"pending"`
	PendingID *string `json:"pending_transaction_id"`
}

type recordedPage struct {
	Added      []recordedTxn `json:"added"`
	Modified   []recordedTxn `json:"modified"`
	Removed    []recordedTxn `json:"removed"`
	NextCursor string        `json:"next_cursor"`
}

func loadRecording(t *testing.T) recording {
	t.Helper()
	f, err := os.Open(recordingPath)
	if err != nil {
		t.Fatalf("open recording: %v", err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gunzip recording: %v", err)
	}
	var r recording
	if err := json.NewDecoder(zr).Decode(&r); err != nil {
		t.Fatalf("decode recording: %v", err)
	}
	return r
}

func money(f float64) string { return fmt.Sprintf("%.2f", f) }

// roundExpectation is what one round of the recording should do.
type roundExpectation struct {
	result SyncResult
	events []string
}

// expectedFromRecording works out, from the recording alone, what the stored
// rows, events and final cursor should be. It follows Plaid's documented
// rules, independently of the code under test: within a sync, apply added,
// then modified, then removed; a removal only applies to (and only announces)
// a transaction we've stored; a transaction listed again is live again.
func expectedFromRecording(t *testing.T, r recording) (rows map[string]storedTxn, rounds []roundExpectation, finalCursor string) {
	t.Helper()
	rows = map[string]storedTxn{}
	for _, round := range r.Rounds {
		var added, modified []recordedTxn
		var removed []recordedTxn
		for _, p := range round.Pages {
			var page recordedPage
			if err := json.Unmarshal(p.Body, &page); err != nil {
				t.Fatalf("decode recorded page: %v", err)
			}
			added = append(added, page.Added...)
			modified = append(modified, page.Modified...)
			removed = append(removed, page.Removed...)
			finalCursor = page.NextCursor
		}

		var exp roundExpectation
		exp.result = SyncResult{Added: len(added), Modified: len(modified), Removed: len(removed)}
		store := func(txn recordedTxn) {
			s := storedTxn{Amount: money(txn.Amount), Pending: txn.Pending}
			if txn.PendingID != nil {
				s.PendingID = *txn.PendingID
			}
			rows[txn.ID] = s
		}
		for _, txn := range added {
			store(txn)
			exp.events = append(exp.events, fmt.Sprintf("added:%s:%s", txn.ID, money(txn.Amount)))
		}
		for _, txn := range modified {
			store(txn)
			exp.events = append(exp.events, fmt.Sprintf("modified:%s:%s", txn.ID, money(txn.Amount)))
		}
		for _, rm := range removed {
			s, ok := rows[rm.ID]
			if !ok {
				continue
			}
			s.Removed = true
			rows[rm.ID] = s
			exp.events = append(exp.events, fmt.Sprintf("removed:%s:%s", rm.ID, s.Amount))
		}
		rounds = append(rounds, exp)
	}
	return rows, rounds, finalCursor
}

func TestSyncRecorded_RealSandboxDynamicUser(t *testing.T) {
	rec := loadRecording(t)
	if len(rec.Rounds) != 3 {
		t.Fatalf("expected 3 recorded rounds (initial, after_refresh, steady), got %d", len(rec.Rounds))
	}
	wantRows, wantRounds, wantCursor := expectedFromRecording(t, rec)

	// The recording must actually contain pending -> posted, or this test
	// would prove nothing about it.
	links := 0
	for _, s := range wantRows {
		if s.PendingID != "" && wantRows[s.PendingID].Removed {
			links++
		}
	}
	if links == 0 {
		t.Fatal("recording has no pending -> posted pairs; re-record it with cmd/record-sandbox-sync")
	}
	t.Logf("recording from %s: %d transactions, %d pending -> posted pairs", rec.RecordedAt, len(wantRows), links)

	h := newHarness(t)
	for _, round := range rec.Rounds {
		for _, p := range round.Pages {
			h.plaid.on(p.Cursor, reply{status: p.Status, body: string(p.Body)})
		}
	}

	start := 0
	for i, round := range rec.Rounds {
		result, err := h.sync()
		if err != nil {
			t.Fatalf("round %s: sync failed: %v", round.Label, err)
		}
		expectEqual(t, "round "+round.Label+" result", result, wantRounds[i].result)

		events := h.published()
		expectEqual(t, "round "+round.Label+" events", nilIfEmpty(events[start:]), nilIfEmpty(wantRounds[i].events))
		start = len(events)
	}

	got := h.stored()
	expectEqual(t, "row count", len(got), len(wantRows))
	for id, want := range wantRows {
		if got[id] != want {
			t.Errorf("row %s:\n  got:  %+v\n  want: %+v", id, got[id], want)
		}
	}
	expectEqual(t, "cursor", h.cursor(), wantCursor)

	// The property that matters most, checked directly: no posted
	// transaction is counted alongside the pending one it replaced.
	var doubleCounted []string
	for id, s := range got {
		if !s.Removed && s.PendingID != "" {
			if pending, ok := got[s.PendingID]; ok && !pending.Removed {
				doubleCounted = append(doubleCounted, id)
			}
		}
	}
	sort.Strings(doubleCounted)
	expectEqual(t, "posted transactions whose pending one is still live", doubleCounted, []string(nil))
}

func nilIfEmpty(s []string) []string {
	if len(s) == 0 {
		return nil
	}
	return s
}
