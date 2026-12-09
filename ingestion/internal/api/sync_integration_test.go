package api

// Sync integration tests: the edge cases Plaid's /transactions/sync docs warn
// about, run end to end through SyncItemTransactions with the real Plaid
// client (against a scripted fake server), real Postgres and real Redpanda.
// See sync_harness_test.go for the setup.
//
// Each test checks the three things a correct sync must get right:
//   - the stored rows (and the "live total" a spend query would see),
//   - the saved cursor,
//   - the events published to Kafka (by the outbox relay, after the sync).

import (
	"reflect"
	"sync"
	"testing"
)

func expectEqual(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n  got:  %v\n  want: %v", what, got, want)
	}
}

func live(amount string) storedTxn { return storedTxn{Amount: amount} }

// 1. Initial sync across 3 pages: every page applied, cursor saved once, at the end.
func TestSyncIT_InitialSyncAcrossThreePages(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "t1", Amount: 1}, {ID: "t2", Amount: 2}}, Next: "c1", HasMore: true}.reply())
	h.plaid.on("c1", page{Added: []tx{{ID: "t3", Amount: 3}, {ID: "t4", Amount: 4}}, Next: "c2", HasMore: true}.reply())
	h.plaid.on("c2", page{Added: []tx{{ID: "t5", Amount: 5}}, Next: "c3"}.reply())

	result := h.mustSync()

	expectEqual(t, "result", result, SyncResult{Added: 5})
	expectEqual(t, "rows", h.stored(), map[string]storedTxn{
		"t1": live("1.00"), "t2": live("2.00"), "t3": live("3.00"), "t4": live("4.00"), "t5": live("5.00"),
	})
	expectEqual(t, "cursor", h.cursor(), "c3")
	expectEqual(t, "pages requested", h.plaid.requested(), []string{"", "c1", "c2"})
	expectEqual(t, "events", h.published(), []string{
		"added:t1:1.00", "added:t2:2.00", "added:t3:3.00", "added:t4:4.00", "added:t5:5.00",
	})
}

// 2. Modified amount: the existing row is updated in place, never duplicated.
func TestSyncIT_ModifiedAmountUpdatesInPlace(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "t1", Amount: 10}}, Next: "c1"}.reply())
	h.plaid.on("c1", page{Modified: []tx{{ID: "t1", Amount: 25.5}}, Next: "c2"}.reply())

	h.mustSync()
	result := h.mustSync()

	expectEqual(t, "result", result, SyncResult{Modified: 1})
	expectEqual(t, "rows", h.stored(), map[string]storedTxn{"t1": live("25.50")})
	expectEqual(t, "cursor", h.cursor(), "c2")
	expectEqual(t, "events", h.published(), []string{"added:t1:10.00", "modified:t1:25.50"})
}

// 3. Removed: soft-deleted (row kept, out of totals), and the removal event
// carries the stored transaction. A removal for something never stored is
// ignored without an error or an event.
func TestSyncIT_RemovedIsSoftDeleted(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "t1", Amount: 10}, {ID: "t2", Amount: 7}}, Next: "c1"}.reply())
	h.plaid.on("c1", page{Removed: []string{"t1", "never-stored"}, Next: "c2"}.reply())

	h.mustSync()
	h.mustSync()

	expectEqual(t, "rows", h.stored(), map[string]storedTxn{
		"t1": {Amount: "10.00", Removed: true},
		"t2": live("7.00"),
	})
	expectEqual(t, "live total", h.liveTotal(), "7.00")
	expectEqual(t, "events", h.published(), []string{"added:t1:10.00", "added:t2:7.00", "removed:t1:10.00"})
}

// 4. Pending -> posted with a new ID: Plaid adds the posted transaction and
// removes the pending one in the same sync. Only one may count.
func TestSyncIT_PendingToPostedCountsOnce(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "pend-1", Amount: 42.1, Pending: true}}, Next: "c1"}.reply())
	h.plaid.on("c1", page{
		Added:   []tx{{ID: "post-1", Amount: 42.1, PendingID: "pend-1"}},
		Removed: []string{"pend-1"},
		Next:    "c2",
	}.reply())

	h.mustSync()
	expectEqual(t, "live total while pending", h.liveTotal(), "42.10")
	h.mustSync()

	expectEqual(t, "rows", h.stored(), map[string]storedTxn{
		"pend-1": {Amount: "42.10", Pending: true, Removed: true},
		"post-1": {Amount: "42.10", PendingID: "pend-1"},
	})
	expectEqual(t, "live total after posting", h.liveTotal(), "42.10") // not 84.20
	expectEqual(t, "events", h.published(), []string{
		"added:pend-1:42.10", "added:post-1:42.10", "removed:pend-1:42.10",
	})
}

// 5. Posted amount differs from pending (a hotel hold): the final amount wins.
func TestSyncIT_PostedAmountReplacesHoldAmount(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "hold", Amount: 300, Pending: true}}, Next: "c1"}.reply())
	h.plaid.on("c1", page{
		Added:   []tx{{ID: "stay", Amount: 241.37, PendingID: "hold"}},
		Removed: []string{"hold"},
		Next:    "c2",
	}.reply())

	h.mustSync()
	h.mustSync()

	expectEqual(t, "live total", h.liveTotal(), "241.37")
}

// 6. Mutation during pagination: everything fetched so far is thrown away and
// the sync restarts from the ORIGINAL cursor, so it ends on fresh data.
func TestSyncIT_MutationDuringPaginationRestartsFromOriginalCursor(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("",
		page{Added: []tx{{ID: "t1", Amount: 10}}, Next: "c1", HasMore: true}.reply(), // stale
		page{Added: []tx{{ID: "t1", Amount: 12}}, Next: "c1", HasMore: true}.reply(), // after the change
	)
	h.plaid.on("c1",
		mutationDuringPagination,
		page{Added: []tx{{ID: "t2", Amount: 5}}, Next: "c2"}.reply(),
	)

	h.mustSync()

	expectEqual(t, "pages requested", h.plaid.requested(), []string{"", "c1", "", "c1"})
	expectEqual(t, "rows", h.stored(), map[string]storedTxn{"t1": live("12.00"), "t2": live("5.00")})
	expectEqual(t, "cursor", h.cursor(), "c2")
	expectEqual(t, "events", h.published(), []string{"added:t1:12.00", "added:t2:5.00"})
}

// 7a. Plaid fails on page 3 of 3: nothing is stored and the cursor doesn't
// move. The retry fetches everything again and ends complete, no duplicates.
func TestSyncIT_FailureMidPaginationResumesWithoutGapsOrDuplicates(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "t1", Amount: 1}}, Next: "c1", HasMore: true}.reply())
	h.plaid.on("c1", page{Added: []tx{{ID: "t2", Amount: 2}}, Next: "c2", HasMore: true}.reply())
	h.plaid.on("c2", plaidDown, page{Added: []tx{{ID: "t3", Amount: 3}}, Next: "c3"}.reply())

	if _, err := h.sync(); err == nil {
		t.Fatal("expected the first sync to fail when Plaid errors on page 3")
	}
	expectEqual(t, "rows after failure", h.stored(), map[string]storedTxn{})
	expectEqual(t, "cursor after failure", h.cursor(), "")
	expectEqual(t, "events after failure", h.published(), []string(nil))

	h.mustSync()

	expectEqual(t, "rows", h.stored(), map[string]storedTxn{"t1": live("1.00"), "t2": live("2.00"), "t3": live("3.00")})
	expectEqual(t, "cursor", h.cursor(), "c3")
	expectEqual(t, "events", h.published(), []string{"added:t1:1.00", "added:t2:2.00", "added:t3:3.00"})
}

// 7b. Kafka is down. Before the outbox this was the dual-write gap: rows
// committed, publish failed, and the sync had to be retried. Now the sync
// doesn't touch Kafka, so it succeeds and saves its cursor; the events wait
// in the outbox while the relay's publishes fail, and once Kafka is back the
// relay publishes all of them, in order. No retry of the sync is needed.
func TestSyncIT_KafkaDownEventsWaitInOutbox(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "t1", Amount: 1}, {ID: "t2", Amount: 2}}, Removed: []string{"t1"}, Next: "c1"}.reply())

	if _, err := h.syncOnly(); err != nil {
		t.Fatalf("sync should not depend on Kafka: %v", err)
	}
	expectEqual(t, "rows", h.stored(), map[string]storedTxn{
		"t1": {Amount: "1.00", Removed: true}, "t2": live("2.00"),
	})
	expectEqual(t, "cursor", h.cursor(), "c1")
	expectEqual(t, "queued events", h.unpublished(), 3)

	down := h.newRelay(newClosedProducer(h))
	if _, err := down.PublishBatch(h.ctx); err == nil {
		t.Fatal("expected publishing to fail while Kafka is down")
	}
	expectEqual(t, "queued events after failed publish", h.unpublished(), 3)
	expectEqual(t, "events while Kafka is down", h.published(), []string(nil))

	h.drain() // Kafka is back
	expectEqual(t, "queued events after recovery", h.unpublished(), 0)
	expectEqual(t, "events", h.published(), []string{"added:t1:1.00", "added:t2:2.00", "removed:t1:1.00"})
	expectEqual(t, "Plaid calls", h.plaid.requested(), []string{""}) // the sync ran once
}

// 7c. A failure halfway through applying the changes (here, a transaction
// with an unparseable date) commits nothing: no rows, no cursor, and no
// events, not even for the changes before the bad one. That's the outbox
// guarantee: an event exists only if its change was committed.
func TestSyncIT_FailureMidApplyQueuesNoEvents(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "t1", Amount: 1}, {ID: "t2", Amount: 2, Date: "2026-13-45"}}, Next: "c1"}.reply())

	if _, err := h.sync(); err == nil {
		t.Fatal("expected the sync to fail on the bad date")
	}
	expectEqual(t, "rows", h.stored(), map[string]storedTxn{})
	expectEqual(t, "cursor", h.cursor(), "")
	expectEqual(t, "queued events", h.unpublished(), 0)
	expectEqual(t, "events", h.published(), []string(nil))
}

// 8. Duplicate webhook delivery, processed concurrently: both jobs sync from
// the same cursor at the same time. The stored state must still be exactly
// right, and the events go out once: whichever job commits second finds the
// cursor moved, throws its copy away and syncs again from the new cursor,
// where there's nothing new (decision 62). The fake Plaid holds both
// requests until both have arrived, so the two syncs really do overlap:
// without that, the first usually commits its cursor before the second
// starts, and the second just finds nothing new.
func TestSyncIT_ConcurrentDuplicateSyncsConverge(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{
		Added:   []tx{{ID: "t1", Amount: 1}, {ID: "t2", Amount: 2}, {ID: "pend", Amount: 9, Pending: true}},
		Removed: []string{"pend"},
		Next:    "c1",
	}.reply())
	h.plaid.on("c1", page{Next: "c1"}.reply()) // the loser's second try: nothing new
	h.plaid.overlap(2)

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = h.sync()
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("sync %d failed: %v", i, err)
		}
	}
	expectEqual(t, "rows", h.stored(), map[string]storedTxn{
		"t1": live("1.00"), "t2": live("2.00"), "pend": {Amount: "9.00", Pending: true, Removed: true},
	})
	expectEqual(t, "cursor", h.cursor(), "c1")
	expectEqual(t, "requests", h.plaid.requested(), []string{"", "", "c1"})
	expectEqual(t, "event count", len(h.published()), 4) // 3 added + 1 removed, once
}

// 9. Empty sync: nothing changes, no events, but the cursor still advances.
func TestSyncIT_EmptySyncStillAdvancesCursor(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "t1", Amount: 1}}, Next: "c1"}.reply())
	h.plaid.on("c1", page{Next: "c2"}.reply())

	h.mustSync()
	result := h.mustSync()

	expectEqual(t, "result", result, SyncResult{})
	expectEqual(t, "rows", h.stored(), map[string]storedTxn{"t1": live("1.00")})
	expectEqual(t, "cursor", h.cursor(), "c2")
	expectEqual(t, "events", h.published(), []string{"added:t1:1.00"})
}

// 10. The same transaction in `modified` twice within one sync (two pages):
// the later version wins, still one row.
func TestSyncIT_SameTransactionModifiedTwiceLastWins(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "t1", Amount: 10}}, Next: "c1"}.reply())
	h.plaid.on("c1", page{Modified: []tx{{ID: "t1", Amount: 20}}, Next: "c2", HasMore: true}.reply())
	h.plaid.on("c2", page{Modified: []tx{{ID: "t1", Amount: 30}}, Next: "c3"}.reply())

	h.mustSync()
	h.mustSync()

	expectEqual(t, "rows", h.stored(), map[string]storedTxn{"t1": live("30.00")})
	expectEqual(t, "events", h.published(), []string{"added:t1:10.00", "modified:t1:20.00", "modified:t1:30.00"})
}

// 11. A removed transaction that Plaid later lists again comes back to life
// (removed_at is cleared), rather than staying hidden forever.
func TestSyncIT_TransactionAddedAgainAfterRemovalIsLive(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "t1", Amount: 10}}, Next: "c1"}.reply())
	h.plaid.on("c1", page{Removed: []string{"t1"}, Next: "c2"}.reply())
	h.plaid.on("c2", page{Added: []tx{{ID: "t1", Amount: 10}}, Next: "c3"}.reply())

	h.mustSync()
	h.mustSync()
	h.mustSync()

	expectEqual(t, "rows", h.stored(), map[string]storedTxn{"t1": live("10.00")})
	expectEqual(t, "live total", h.liveTotal(), "10.00")
}

// 12. Added then removed within the same sync: it must end up removed,
// because changes are applied added -> modified -> removed.
func TestSyncIT_AddedAndRemovedInOneSyncEndsRemoved(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "blip", Amount: 3, Pending: true}}, Next: "c1", HasMore: true}.reply())
	h.plaid.on("c1", page{Removed: []string{"blip"}, Next: "c2"}.reply())

	h.mustSync()

	expectEqual(t, "rows", h.stored(), map[string]storedTxn{"blip": {Amount: "3.00", Pending: true, Removed: true}})
	expectEqual(t, "live total", h.liveTotal(), "0.00")
}

// 13. Two syncs of the same item that saw different data. Sync A asks Plaid
// first, while the transaction is still pending with a new amount, and its
// answer is slow. Meanwhile the transaction posts, and sync B (a second
// webhook) asks from the same cursor, gets the newer answer and commits.
// Then A's older answer arrives. A must not undo B: the pending transaction
// must stay removed, and the cursor must not go back.
func TestSyncIT_StaleConcurrentSyncCannotUndoANewerOne(t *testing.T) {
	h := newHarness(t)
	h.plaid.on("", page{Added: []tx{{ID: "pend", Amount: 9, Pending: true}}, Next: "c1"}.reply())
	h.mustSync()

	slow := make(chan struct{})
	h.plaid.on("c1",
		page{Modified: []tx{{ID: "pend", Amount: 10, Pending: true}}, Next: "c2"}.reply().after(slow),
		page{Added: []tx{{ID: "posted", Amount: 10, PendingID: "pend"}}, Removed: []string{"pend"}, Next: "c3"}.reply(),
	)
	h.plaid.on("c3", page{Next: "c3"}.reply()) // nothing newer

	errA := make(chan error, 1)
	go func() {
		_, err := h.sync()
		errA <- err
	}()
	h.plaid.waitForRequests(2) // "" from the first sync, then A's "c1"
	if _, err := h.sync(); err != nil {
		t.Fatalf("sync B failed: %v", err)
	}
	close(slow)
	if err := <-errA; err != nil {
		t.Fatalf("sync A failed: %v", err)
	}

	expectEqual(t, "rows", h.stored(), map[string]storedTxn{
		"pend":   {Amount: "9.00", Pending: true, Removed: true},
		"posted": {Amount: "10.00", PendingID: "pend"},
	})
	expectEqual(t, "live total", h.liveTotal(), "10.00")
	expectEqual(t, "cursor", h.cursor(), "c3")
	expectEqual(t, "events", h.published(), []string{"added:pend:9.00", "added:posted:10.00", "removed:pend:9.00"})
}
