package api

import (
	"context"
	"sync"
	"time"
)

// rejectionAudit records rejected webhooks in the audit log without letting
// a flood of forgeries become a flood of database writes: the first
// `maxFull` rejections in each window are written in full, and the rest are
// counted and written as one summary row when the window ends (decision 63).
// Before this, every forged request cost one INSERT.
type rejectionAudit struct {
	write   func(ctx context.Context, eventType, itemID string, detail map[string]any)
	window  time.Duration
	maxFull int

	mu          sync.Mutex
	windowStart time.Time
	written     int // full rows written in the current window
	suppressed  int // rejections counted but not yet written
}

func newRejectionAudit(write func(context.Context, string, string, map[string]any)) *rejectionAudit {
	return &rejectionAudit{write: write, window: time.Minute, maxFull: 10}
}

// log records one rejection and reports whether it was written in full.
func (a *rejectionAudit) log(ctx context.Context, detail map[string]any) bool {
	a.mu.Lock()
	now := time.Now()
	if now.Sub(a.windowStart) >= a.window {
		a.windowStart, a.written = now, 0
	}
	if a.written < a.maxFull {
		a.written++
		a.mu.Unlock()
		a.write(ctx, "webhook_rejected", "", detail)
		return true
	}
	a.suppressed++
	if a.suppressed == 1 {
		// The first one held back: write the count when this window ends.
		time.AfterFunc(time.Until(a.windowStart.Add(a.window)), a.flush)
	}
	a.mu.Unlock()
	return false
}

// flush writes the summary row for rejections held back since the last one.
func (a *rejectionAudit) flush() {
	a.mu.Lock()
	n := a.suppressed
	a.suppressed = 0
	a.mu.Unlock()
	if n > 0 {
		a.write(context.Background(), "webhook_rejections_summarized", "", map[string]any{
			"count":          n,
			"window_seconds": a.window.Seconds(),
		})
	}
}
