// Package pipeline holds the alert pipeline core.
//
// This file implements a thread-safe per-tenant token-bucket rate limiter to
// protect ingestion endpoints from noisy-neighbor floods.

package pipeline

import (
	"sync"
	"time"
)

type bucket struct {
	tokens float64
	last   time.Time
}

// TenantRateLimiter enforces per-tenant requests-per-second and burst quotas.
type TenantRateLimiter struct {
	Rate  float64 // tokens refilled per second (0 = unlimited)
	Burst float64 // max burst tokens
	Now   func() time.Time

	mu      sync.Mutex
	buckets map[string]*bucket
}

func NewTenantRateLimiter(rps float64, burst int) *TenantRateLimiter {
	if burst <= 0 && rps > 0 {
		burst = int(rps)
		if burst < 1 {
			burst = 1
		}
	}
	return &TenantRateLimiter{
		Rate:    rps,
		Burst:   float64(burst),
		Now:     time.Now,
		buckets: map[string]*bucket{},
	}
}

// Allow consumes 1 token for tenantID and returns whether the request is allowed.
func (l *TenantRateLimiter) Allow(tenantID string) bool {
	if l == nil || l.Rate <= 0 {
		return true
	}
	now := l.Now()
	l.mu.Lock()
	defer l.mu.Unlock()

	b, ok := l.buckets[tenantID]
	if !ok {
		b = &bucket{tokens: l.Burst, last: now}
		l.buckets[tenantID] = b
	} else {
		elapsed := now.Sub(b.last).Seconds()
		if elapsed > 0 {
			b.tokens += elapsed * l.Rate
			if b.tokens > l.Burst {
				b.tokens = l.Burst
			}
		}
		b.last = now
	}
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}
