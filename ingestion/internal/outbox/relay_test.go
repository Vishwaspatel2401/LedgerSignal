package outbox

// Relay tests against real Postgres (a throwaway schema per test) with a fake
// publisher, so Kafka failures can be scripted exactly. The sync integration
// tests in internal/api cover the relay publishing to real Redpanda.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	kafkaproducer "ledgersignal/ingestion/internal/kafka"
	"ledgersignal/ingestion/internal/storage"
	"ledgersignal/ingestion/internal/testdb"
)

// fakePublisher records what it was asked to publish. failNext makes the
// next calls fail; publishThenFail makes the next call record the records
// and then fail anyway, like a publish whose acknowledgement was lost.
type fakePublisher struct {
	mu              sync.Mutex
	got             []string
	failNext        int
	publishThenFail int
	during          func() // if set, runs (once) while a publish is in progress
}

func (f *fakePublisher) PublishRecords(ctx context.Context, records []kafkaproducer.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.during != nil {
		f.during()
		f.during = nil
	}
	if f.failNext > 0 {
		f.failNext--
		return errors.New("kafka unavailable")
	}
	for _, r := range records {
		f.got = append(f.got, fmt.Sprintf("%s=%s", r.Key, r.Value))
	}
	if f.publishThenFail > 0 {
		f.publishThenFail--
		return errors.New("ack lost")
	}
	return nil
}

func (f *fakePublisher) published() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.got...)
}

func setup(t *testing.T) (context.Context, *pgxpool.Pool, *fakePublisher, *Relay) {
	t.Helper()
	ctx := context.Background()
	db := testdb.NewSchema(t, ctx)
	pub := &fakePublisher{}
	return ctx, db, pub, &Relay{DB: db, Publisher: pub, LockID: testdb.RandomLockID()}
}

// queue inserts n events, keyed acct-0, acct-1, acct-2 in turn, and returns
// them as the fake publisher will record them.
func queue(t *testing.T, ctx context.Context, db *pgxpool.Pool, from, n int) []string {
	t.Helper()
	var want []string
	for i := from; i < from+n; i++ {
		key := fmt.Sprintf("acct-%d", i%3)
		payload := fmt.Sprintf(`{"n": %d}`, i)
		if err := storage.InsertOutboxEvent(ctx, db, key, []byte(payload)); err != nil {
			t.Fatalf("insert outbox row: %v", err)
		}
		want = append(want, key+"="+payload)
	}
	return want
}

func unpublished(t *testing.T, ctx context.Context, db *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE published_at IS NULL").Scan(&n); err != nil {
		t.Fatalf("count unpublished: %v", err)
	}
	return n
}

func expect(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got: %v\nwant: %v", what, got, want)
	}
}

// Every row is published exactly once, in id order, across several batches.
func TestRelay_PublishesEverythingInOrder(t *testing.T) {
	ctx, db, pub, relay := setup(t)
	relay.BatchSize = 4
	want := queue(t, ctx, db, 0, 10)

	n, err := relay.Drain(ctx)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	expect(t, "published count", n, 10)
	expect(t, "published", pub.published(), want)
	expect(t, "unpublished rows", unpublished(t, ctx, db), 0)

	// Nothing is published twice.
	if n, err := relay.Drain(ctx); err != nil || n != 0 {
		t.Fatalf("second drain: n=%d err=%v, want 0 and nil", n, err)
	}
	expect(t, "published after second drain", pub.published(), want)
}

// Kafka down: the publish fails, no row is marked, and the same rows go out
// once it's back.
func TestRelay_FailedPublishMarksNothingAndRetries(t *testing.T) {
	ctx, db, pub, relay := setup(t)
	want := queue(t, ctx, db, 0, 5)
	pub.failNext = 2

	for i := 0; i < 2; i++ {
		if _, err := relay.PublishBatch(ctx); err == nil {
			t.Fatalf("attempt %d: expected an error while Kafka is down", i)
		}
		expect(t, "unpublished rows while down", unpublished(t, ctx, db), 5)
	}

	if _, err := relay.Drain(ctx); err != nil {
		t.Fatalf("drain after recovery: %v", err)
	}
	expect(t, "published", pub.published(), want)
	expect(t, "unpublished rows", unpublished(t, ctx, db), 0)
}

// The messages reached Kafka but the relay didn't hear back (or crashed
// before marking them). They are published again: duplicates, never loss.
// This is the at-least-once case consumers must handle idempotently.
func TestRelay_UnconfirmedPublishIsSentAgain(t *testing.T) {
	ctx, db, pub, relay := setup(t)
	want := queue(t, ctx, db, 0, 3)
	pub.publishThenFail = 1

	if _, err := relay.PublishBatch(ctx); err == nil {
		t.Fatal("expected the unconfirmed publish to return an error")
	}
	if _, err := relay.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	expect(t, "published (twice, in order)", pub.published(), append(append([]string{}, want...), want...))
	expect(t, "unpublished rows", unpublished(t, ctx, db), 0)
}

// A sync can commit new rows while the relay is publishing a batch. Those
// rows weren't in the batch, so they must stay unpublished and go out next
// time, not be marked published without ever being sent.
func TestRelay_RowsQueuedDuringPublishAreNotMarked(t *testing.T) {
	ctx, db, pub, relay := setup(t)
	want := queue(t, ctx, db, 0, 2)
	pub.during = func() { want = append(want, queue(t, ctx, db, 2, 1)...) }

	if n, err := relay.PublishBatch(ctx); err != nil || n != 2 {
		t.Fatalf("first batch: n=%d err=%v, want 2 and nil", n, err)
	}
	expect(t, "unpublished rows after first batch", unpublished(t, ctx, db), 1)

	if _, err := relay.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	expect(t, "published", pub.published(), want)
}

// Rows queued in a transaction that rolls back never exist, so they are never
// published. This is the half of the outbox guarantee the sync relies on.
func TestRelay_RolledBackEventsAreNeverPublished(t *testing.T) {
	ctx, db, pub, relay := setup(t)
	want := queue(t, ctx, db, 0, 1)

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.InsertOutboxEvent(ctx, tx, "acct-x", []byte(`{"rolled": "back"}`)); err != nil {
		t.Fatal(err)
	}
	tx.Rollback(ctx)

	if _, err := relay.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	expect(t, "published", pub.published(), want)
}

// Only one relay publishes at a time. A second one (another instance of the
// service) gets ErrBusy and publishes nothing until the lock is free.
func TestRelay_SecondRelayWaitsForTheLock(t *testing.T) {
	ctx, db, pub, relay := setup(t)
	want := queue(t, ctx, db, 0, 3)

	// Hold the relay's lock the way a publishing relay would.
	holder, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Also release it if the test fails early: an open transaction keeps
	// its connection, and closing the pool at cleanup would wait forever.
	defer holder.Rollback(ctx)
	if _, err := holder.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", relay.LockID); err != nil {
		t.Fatal(err)
	}

	if _, err := relay.PublishBatch(ctx); !errors.Is(err, ErrBusy) {
		t.Fatalf("got %v, want ErrBusy while another relay holds the lock", err)
	}
	expect(t, "published while locked", pub.published(), []string(nil))

	holder.Rollback(ctx) // the other relay finishes
	if _, err := relay.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	expect(t, "published", pub.published(), want)
}

// Prune deletes old published rows only: recent published rows and every
// unpublished row stay, however old.
func TestRelay_PruneKeepsUnpublishedRows(t *testing.T) {
	ctx, db, _, relay := setup(t)
	queue(t, ctx, db, 0, 3) // ids 1, 2, 3

	// 1: published 8 days ago. 2: published just now. 3: never published,
	// created 30 days ago (Kafka down for a month still loses nothing).
	if _, err := db.Exec(ctx, `
		UPDATE outbox SET published_at = now() - interval '8 days' WHERE id = 1;`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "UPDATE outbox SET published_at = now() WHERE id = 2"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "UPDATE outbox SET created_at = now() - interval '30 days' WHERE id = 3"); err != nil {
		t.Fatal(err)
	}

	pruned, err := relay.Prune(ctx, 7*24*time.Hour)
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	expect(t, "pruned", pruned, int64(1))

	var left []int64
	rows, err := db.Query(ctx, "SELECT id FROM outbox ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int64
		rows.Scan(&id)
		left = append(left, id)
	}
	rows.Close()
	expect(t, "rows left", left, []int64{2, 3})
}

// Run keeps publishing new rows as they arrive, rides out a Kafka outage
// with backoff, and stops when its context is cancelled.
func TestRelay_RunPublishesThroughAnOutage(t *testing.T) {
	ctx, db, pub, relay := setup(t)
	relay.PollInterval = 10 * time.Millisecond
	pub.failNext = 3

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		relay.Run(runCtx)
		close(done)
	}()

	want := queue(t, ctx, db, 0, 5)
	waitFor(t, func() bool { return len(pub.published()) == 5 })
	want = append(want, queue(t, ctx, db, 5, 5)...)
	waitFor(t, func() bool { return len(pub.published()) == 10 })
	// Published isn't the end of a batch: the relay then marks the rows in
	// a transaction on runCtx. Cancelling between the two left rows
	// unpublished (to be sent again: at-least-once), and this test failed
	// about 1 run in 15. Wait for the marks too.
	waitFor(t, func() bool { return unpublished(t, ctx, db) == 0 })

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after its context was cancelled")
	}
	expect(t, "published", pub.published(), want)
	expect(t, "unpublished rows", unpublished(t, ctx, db), 0)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for the relay")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
