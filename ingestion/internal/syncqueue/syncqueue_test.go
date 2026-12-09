package syncqueue

// Tests against real Postgres (a fresh schema from the real migrations): the
// queue's guarantees live in its SQL, so a fake database would test nothing.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"ledgersignal/ingestion/internal/testdb"
)

// recorder is a SyncFunc that records each sync and can hold syncs open
// until released, or fail them.
type recorder struct {
	started chan string
	release chan struct{} // nil: syncs finish at once
	fail    atomic.Bool
	running atomic.Int32
	overlap atomic.Bool // two syncs of anything ran at once
}

func newRecorder(hold bool) *recorder {
	r := &recorder{started: make(chan string, 100)}
	if hold {
		r.release = make(chan struct{})
	}
	return r
}

func (r *recorder) sync(ctx context.Context, itemID string) error {
	if r.running.Add(1) > 1 {
		r.overlap.Store(true)
	}
	defer r.running.Add(-1)
	r.started <- itemID
	if r.release != nil {
		<-r.release
	}
	if r.fail.Load() {
		return errors.New("plaid is down")
	}
	return nil
}

func (r *recorder) expectStart(t *testing.T, item string) {
	t.Helper()
	select {
	case got := <-r.started:
		if got != item {
			t.Fatalf("synced %q, want %q", got, item)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("%q never synced", item)
	}
}

func (r *recorder) expectNoStart(t *testing.T, wait time.Duration) {
	t.Helper()
	select {
	case got := <-r.started:
		t.Fatalf("unexpected sync of %q", got)
	case <-time.After(wait):
	}
}

func newDB(t *testing.T, items ...string) *pgxpool.Pool {
	db := testdb.NewSchema(t, context.Background())
	for _, id := range items {
		if _, err := db.Exec(context.Background(),
			`INSERT INTO items (item_id, access_token_encrypted) VALUES ($1, '\x00')`, id); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// newQueue makes a queue with test-sized timings and starts it.
func newQueue(t *testing.T, db *pgxpool.Pool, r *recorder, workers int) *Queue {
	q := New(db, r.sync)
	q.workers = workers
	q.wake = make(chan struct{}, workers)
	q.lease = 600 * time.Millisecond
	q.poll = 50 * time.Millisecond
	q.baseDelay = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	q.Run(ctx)
	return q
}

func rowCount(t *testing.T, db *pgxpool.Pool) int {
	var n int
	if err := db.QueryRow(context.Background(), "SELECT count(*) FROM sync_requests").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// The point of the queue: a request accepted by one process is synced by
// the next, even if the first died without running it.
func TestARequestSurvivesTheProcessThatAcceptedIt(t *testing.T) {
	db := newDB(t, "item-1")
	accepted := New(db, func(context.Context, string) error {
		t.Fatal("the first process never runs workers")
		return nil
	})
	if _, err := accepted.Request(context.Background(), "item-1"); err != nil {
		t.Fatal(err)
	}

	r := newRecorder(false)
	newQueue(t, db, r, 3) // the restarted process
	r.expectStart(t, "item-1")
	time.Sleep(100 * time.Millisecond)
	if n := rowCount(t, db); n != 0 {
		t.Fatalf("%d rows left after the sync", n)
	}
}

func TestDuplicateRequestsWhileWaitingMakeOneSync(t *testing.T) {
	db := newDB(t, "item-1")
	q := New(db, nil)
	var added []bool
	for i := 0; i < 5; i++ {
		a, err := q.Request(context.Background(), "item-1")
		if err != nil {
			t.Fatal(err)
		}
		added = append(added, a)
	}
	if fmt.Sprint(added) != "[true false false false false]" {
		t.Fatalf("want only the first added, got %v", added)
	}

	r := newRecorder(false)
	newQueue(t, db, r, 3)
	r.expectStart(t, "item-1")
	r.expectNoStart(t, 300*time.Millisecond)
}

// A webhook that arrives while its item is syncing may describe data the
// sync fetched too early to see: the item syncs exactly once more, after.
func TestRequestsDuringASyncRunItOnceMoreAfterwards(t *testing.T) {
	db := newDB(t, "item-1")
	r := newRecorder(true)
	q := newQueue(t, db, r, 3)
	q.Request(context.Background(), "item-1")
	r.expectStart(t, "item-1")

	for i := 0; i < 3; i++ {
		q.Request(context.Background(), "item-1")
	}
	r.expectNoStart(t, 300*time.Millisecond) // idle workers don't start a second one
	close(r.release)
	r.expectStart(t, "item-1")
	r.expectNoStart(t, 300*time.Millisecond)
	if r.overlap.Load() {
		t.Fatal("two syncs of the item ran at once")
	}
}

// Two service instances share the table; the claim keeps them off the same
// item, and the renewed lease keeps a sync longer than the lease claimed.
func TestTwoInstancesNeverSyncOneItemAtOnce(t *testing.T) {
	db := newDB(t, "item-1")
	r := newRecorder(true)
	a := newQueue(t, db, r, 3)
	newQueue(t, db, r, 3)
	a.Request(context.Background(), "item-1")
	r.expectStart(t, "item-1")

	// Three leases' worth: without renewal the other instance would take over.
	r.expectNoStart(t, 3*a.lease)
	close(r.release)
	r.expectNoStart(t, 200*time.Millisecond)
	if r.overlap.Load() {
		t.Fatal("two syncs of the item ran at once")
	}
}

// A process that dies mid-sync stops renewing its claim. When the lease
// runs out, another worker takes the item over.
func TestAClaimAbandonedByACrashIsTakenOver(t *testing.T) {
	db := newDB(t, "item-1")
	crashed := New(db, nil)
	crashed.lease = 400 * time.Millisecond
	crashed.Request(context.Background(), "item-1")
	if _, err := crashed.claim(context.Background()); err != nil { // claimed, then the process died
		t.Fatal(err)
	}

	r := newRecorder(false)
	start := time.Now()
	newQueue(t, db, r, 1)
	r.expectStart(t, "item-1")
	if took := time.Since(start); took < 300*time.Millisecond {
		t.Fatalf("taken over after %s, before the lease ran out", took)
	}
}

// A failing sync backs off, then is parked; the next webhook revives it.
func TestFailuresBackOffThenParkUntilTheNextRequest(t *testing.T) {
	db := newDB(t, "item-1")
	r := newRecorder(false)
	r.fail.Store(true)
	q := newQueue(t, db, r, 1)
	q.maxAttempts = 3
	q.Request(context.Background(), "item-1")
	for i := 0; i < 3; i++ {
		r.expectStart(t, "item-1")
	}
	r.expectNoStart(t, 500*time.Millisecond)

	var parked bool
	var lastErr string
	db.QueryRow(context.Background(),
		`SELECT not_before = 'infinity', last_error FROM sync_requests WHERE item_id = 'item-1'`).Scan(&parked, &lastErr)
	if !parked || lastErr != "plaid is down" {
		t.Fatalf("want parked with the error kept, got parked=%v last_error=%q", parked, lastErr)
	}

	r.fail.Store(false)
	q.Request(context.Background(), "item-1")
	r.expectStart(t, "item-1")
}

func TestRequestForAnUnknownItem(t *testing.T) {
	db := newDB(t)
	if _, err := New(db, nil).Request(context.Background(), "nope"); !errors.Is(err, ErrUnknownItem) {
		t.Fatalf("want ErrUnknownItem, got %v", err)
	}
}

// Many items, few workers: every item syncs once, and work spreads over the
// workers.
func TestManyItemsAllSyncOnce(t *testing.T) {
	var items []string
	for i := 0; i < 40; i++ {
		items = append(items, fmt.Sprintf("item-%02d", i))
	}
	db := newDB(t, items...)
	var mu sync.Mutex
	seen := map[string]int{}
	q := New(db, func(ctx context.Context, id string) error {
		mu.Lock()
		seen[id]++
		mu.Unlock()
		time.Sleep(10 * time.Millisecond)
		return nil
	})
	q.poll = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q.Run(ctx)
	for _, id := range items {
		q.Request(ctx, id)
	}
	deadline := time.Now().Add(5 * time.Second)
	for rowCount(t, db) > 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, id := range items {
		if seen[id] != 1 {
			t.Errorf("%s synced %d times", id, seen[id])
		}
	}
}
