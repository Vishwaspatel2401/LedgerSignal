// Package ratelimit implements a simple in-memory token bucket. It limits how
// often the webhook handler asks Plaid for a key ID it hasn't seen (decision
// 63). It used to sit in front of the whole webhook route as HTTP middleware
// (decision 9), until the webhook drill showed forgeries using up the tokens
// genuine webhooks needed.
//
// In-memory, not Redis-backed: correct for a single process. If this service
// ever runs as multiple instances behind a load balancer, each instance
// would have its own separate bucket, which defeats the point — that's the
// point where this would need to move to the Redis instance already in the
// stack (currently used only for caching), so every instance shares one
// count instead of each enforcing its own limit independently.
package ratelimit

import (
	"sync"
	"time"
)

// Bucket is a token bucket: it starts full, each allowed request consumes
// one token, and tokens refill continuously over time up to maxTokens.
// Letting tokens refill continuously (rather than resetting to full at
// fixed clock boundaries) is what avoids the fixed-window problem of two
// bursts landing back-to-back right at a window edge.
type Bucket struct {
	mu sync.Mutex // guards every field below — net/http runs each request
	// on its own goroutine, so concurrent webhook deliveries could call
	// Allow() at the same instant without this.

	tokens     float64
	maxTokens  float64
	refillRate float64 // tokens added per second
	lastRefill time.Time
}

// NewBucket creates a bucket starting completely full (maxTokens available
// immediately), so the very first burst of legitimate traffic isn't
// penalized just because the server only just started.
func NewBucket(maxTokens, refillRatePerSecond float64) *Bucket {
	return &Bucket{
		tokens:     maxTokens,
		maxTokens:  maxTokens,
		refillRate: refillRatePerSecond,
		lastRefill: time.Now(),
	}
}

// Allow reports whether one more request should be let through right now.
// If so, it also consumes one token as a side effect — this is why callers
// must not call it "just to check" without acting on the result.
func (b *Bucket) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(b.lastRefill).Seconds()
	b.lastRefill = now

	// Refill based on however much real time passed since the last call,
	// not a fixed tick — this is what makes the bucket accurate even if
	// Allow() is called irregularly (bursts, then silence, then bursts again).
	b.tokens += elapsed * b.refillRate
	if b.tokens > b.maxTokens {
		b.tokens = b.maxTokens
	}

	if b.tokens < 1 {
		return false
	}

	b.tokens--
	return true
}
