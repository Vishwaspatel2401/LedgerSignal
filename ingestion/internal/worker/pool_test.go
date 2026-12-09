package worker

import (
	"context"
	"errors"
	"sync/atomic" // lets multiple goroutines safely increment one counter at once
	"testing"
	"time"
)

// waitForCalls reads from `calls` exactly `want` times, failing the test if
// that many calls don't arrive within `timeout`. This is how we "wait" for
// background goroutines to finish their work in a test, without an arbitrary
// sleep that could be too short (flaky) or too long (slow test suite).
func waitForCalls(t *testing.T, calls <-chan struct{}, want int, timeout time.Duration) {
	t.Helper()
	for i := 0; i < want; i++ {
		select {
		case <-calls:
			// Got one — loop again until we've seen `want` total.
		case <-time.After(timeout):
			t.Fatalf("timed out waiting for call %d/%d", i+1, want)
		}
	}
}

// assertNoMoreCalls checks that the handler does NOT get called again within
// a short window — this is what catches bugs like "retried one time too
// many" or "kept retrying after success," which waitForCalls alone wouldn't.
func assertNoMoreCalls(t *testing.T, calls <-chan struct{}, wait time.Duration) {
	t.Helper()
	select {
	case <-calls:
		t.Fatal("handler was called more times than expected")
	case <-time.After(wait):
		// Nothing arrived in time — that's the successful case here.
	}
}

// TestPoolProcessesJobSuccessfully is the simplest case: a handler that
// always succeeds should be called exactly once per job, never retried.
func TestPoolProcessesJobSuccessfully(t *testing.T) {
	calls := make(chan struct{}, 10)

	handler := func(ctx context.Context, job Job) error {
		calls <- struct{}{}
		return nil // success — no retry should follow
	}

	// 1 worker, buffer of 1, up to 3 attempts, 1ms base delay — tiny delay
	// keeps this test fast; the actual retry math is identical to production,
	// just compressed in time.
	pool := NewPool(1, 1, 3, time.Millisecond, handler)
	pool.Enqueue(Job{ItemID: "item-1"})

	waitForCalls(t, calls, 1, time.Second)
	assertNoMoreCalls(t, calls, 100*time.Millisecond)
}

// TestPoolRetriesOnFailureThenSucceeds simulates a job that fails twice, then
// succeeds on the third attempt — confirming retries actually happen, and
// stop as soon as the handler finally succeeds.
func TestPoolRetriesOnFailureThenSucceeds(t *testing.T) {
	var attempt int32 // shared across goroutines, so it must be modified atomically
	calls := make(chan struct{}, 10)

	handler := func(ctx context.Context, job Job) error {
		n := atomic.AddInt32(&attempt, 1) // safely increment and read the new value
		calls <- struct{}{}
		if n < 3 {
			return errors.New("simulated failure")
		}
		return nil // succeeds on the 3rd attempt
	}

	pool := NewPool(1, 1, 3, time.Millisecond, handler)
	pool.Enqueue(Job{ItemID: "item-2"})

	waitForCalls(t, calls, 3, time.Second)
	assertNoMoreCalls(t, calls, 100*time.Millisecond)
}

// TestPoolGivesUpAfterMaxAttempts simulates a job that never succeeds —
// confirming the pool stops after exactly maxAttempts tries instead of
// retrying forever.
func TestPoolGivesUpAfterMaxAttempts(t *testing.T) {
	calls := make(chan struct{}, 10)

	handler := func(ctx context.Context, job Job) error {
		calls <- struct{}{}
		return errors.New("always fails")
	}

	pool := NewPool(1, 1, 3, time.Millisecond, handler)
	pool.Enqueue(Job{ItemID: "item-3"})

	waitForCalls(t, calls, 3, time.Second)
	assertNoMoreCalls(t, calls, 100*time.Millisecond)
}

// blockingHandler records which items started and holds every job until
// release is closed, so a test can fill the pool and look at its queue.
func blockingHandler() (HandlerFunc, <-chan string, chan struct{}) {
	started := make(chan string, 100)
	release := make(chan struct{})
	return func(ctx context.Context, job Job) error {
		started <- job.ItemID
		<-release
		return nil
	}, started, release
}

func expectStart(t *testing.T, started <-chan string, want string) {
	t.Helper()
	select {
	case got := <-started:
		if got != want {
			t.Fatalf("started %q, want %q", got, want)
		}
	case <-time.After(time.Second):
		t.Fatalf("%q never started", want)
	}
}

// Duplicate webhooks for an item that's already waiting add nothing: the
// waiting sync will fetch everything when it starts.
func TestEnqueueDropsADuplicateOfAWaitingJob(t *testing.T) {
	handler, started, release := blockingHandler()
	pool := NewPool(1, 10, 1, time.Millisecond, handler)
	pool.Enqueue(Job{ItemID: "busy"})
	expectStart(t, started, "busy") // the only worker is now taken

	results := []bool{}
	for i := 0; i < 5; i++ {
		queued, err := pool.Enqueue(Job{ItemID: "item-1"})
		if err != nil {
			t.Fatalf("enqueue: %v", err)
		}
		results = append(results, queued)
	}
	if results[0] != true || results[1] || results[2] || results[3] || results[4] {
		t.Fatalf("want only the first queued, got %v", results)
	}
	close(release)
	expectStart(t, started, "item-1")
	select {
	case id := <-started:
		t.Fatalf("a duplicate ran: %q", id)
	case <-time.After(100 * time.Millisecond):
	}
}

// A webhook for an item whose sync is already running gets one more job:
// the running sync may have fetched before the new data arrived.
func TestEnqueueQueuesOnceMoreWhileTheItemIsRunning(t *testing.T) {
	handler, started, release := blockingHandler()
	pool := NewPool(1, 10, 1, time.Millisecond, handler)
	pool.Enqueue(Job{ItemID: "item-1"})
	expectStart(t, started, "item-1")

	first, _ := pool.Enqueue(Job{ItemID: "item-1"})
	second, _ := pool.Enqueue(Job{ItemID: "item-1"})
	if !first || second {
		t.Fatalf("want one more job queued, got %v then %v", first, second)
	}
	close(release)
	expectStart(t, started, "item-1")
}

// A full queue refuses straight away instead of blocking the webhook handler.
func TestEnqueueNeverBlocksWhenTheQueueIsFull(t *testing.T) {
	handler, started, release := blockingHandler()
	defer close(release)
	pool := NewPool(1, 1, 1, time.Millisecond, handler)
	pool.Enqueue(Job{ItemID: "a"})
	expectStart(t, started, "a")
	if queued, err := pool.Enqueue(Job{ItemID: "b"}); !queued || err != nil {
		t.Fatalf("b should fill the one free slot, got %v, %v", queued, err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := pool.Enqueue(Job{ItemID: "c"})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrQueueFull) {
			t.Fatalf("want ErrQueueFull, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Enqueue blocked on a full queue")
	}
}

// Idle workers must not pick up a second sync of an item that's already
// syncing: the two would race on the cursor and one would fetch again. The
// drill's 20 duplicate webhooks for one item made 9 calls to Plaid this way.
func TestNoTwoJobsForOneItemRunAtOnce(t *testing.T) {
	handler, started, release := blockingHandler()
	pool := NewPool(3, 10, 1, time.Millisecond, handler)
	pool.Enqueue(Job{ItemID: "item-1"})
	expectStart(t, started, "item-1")

	for i := 0; i < 5; i++ {
		pool.Enqueue(Job{ItemID: "item-1"})
	}
	select {
	case id := <-started:
		t.Fatalf("a second job for %q started while the first was running", id)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	expectStart(t, started, "item-1") // exactly one follow-up
	select {
	case id := <-started:
		t.Fatalf("more than one follow-up ran: %q", id)
	case <-time.After(100 * time.Millisecond):
	}
}
