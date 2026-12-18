// Package adapters provides circuit breaker resilience wrappers around external
// CMDB, topology, maintenance, and change lookup HTTP ports.

package adapters

import (
	"context"
	"errors"
	"sync"
	"time"

	"itom/go/pipeline"
)

var ErrCircuitOpen = errors.New("circuit breaker open")

// CircuitBreaker protects external HTTP adapters from cascading latency/failures.
type CircuitBreaker struct {
	mu           sync.Mutex
	failures     int
	threshold    int
	resetTimeout time.Duration
	openedAt     time.Time
	state        string // "closed", "open", "half-open"
}

func NewCircuitBreaker(threshold int, resetTimeout time.Duration) *CircuitBreaker {
	if threshold <= 0 {
		threshold = 5
	}
	if resetTimeout <= 0 {
		resetTimeout = 30 * time.Second
	}
	return &CircuitBreaker{
		threshold:    threshold,
		resetTimeout: resetTimeout,
		state:        "closed",
	}
}

func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == "open" {
		if time.Since(cb.openedAt) >= cb.resetTimeout {
			cb.state = "half-open"
			return true
		}
		return false
	}
	return true
}

func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.failures = 0
	cb.state = "closed"
}

func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.failures++
	if cb.failures >= cb.threshold || cb.state == "half-open" {
		cb.state = "open"
		cb.openedAt = time.Now()
	}
}

func (cb *CircuitBreaker) State() string {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

// ResilientTopology wraps a Topology port with a circuit breaker and fallback
// empty dependency map when the topology service is degraded.
type ResilientTopology struct {
	Inner   pipeline.Topology
	Breaker *CircuitBreaker
}

func (r *ResilientTopology) Dependencies(ctx context.Context, tenantID, ciID string, maxHops int) (map[string]int, error) {
	if r.Breaker != nil && !r.Breaker.Allow() {
		return map[string]int{}, nil
	}
	deps, err := r.Inner.Dependencies(ctx, tenantID, ciID, maxHops)
	if err != nil {
		if r.Breaker != nil {
			r.Breaker.RecordFailure()
		}
		return nil, err
	}
	if r.Breaker != nil {
		r.Breaker.RecordSuccess()
	}
	return deps, nil
}

// ResilientCIResolver wraps a CIResolver with a circuit breaker and TTL cache.
type ResilientCIResolver struct {
	Inner   pipeline.CIResolver
	Breaker *CircuitBreaker
	mu      sync.RWMutex
	cache   map[string]string
}

func NewResilientCIResolver(inner pipeline.CIResolver, cb *CircuitBreaker) *ResilientCIResolver {
	return &ResilientCIResolver{
		Inner:   inner,
		Breaker: cb,
		cache:   map[string]string{},
	}
}

func (r *ResilientCIResolver) Resolve(ctx context.Context, tenantID, node string, labels map[string]string) (string, bool) {
	cacheKey := tenantID + "|" + node
	if r.Breaker != nil && !r.Breaker.Allow() {
		r.mu.RLock()
		ci, ok := r.cache[cacheKey]
		r.mu.RUnlock()
		return ci, ok
	}
	ci, ok := r.Inner.Resolve(ctx, tenantID, node, labels)
	if ok {
		if r.Breaker != nil {
			r.Breaker.RecordSuccess()
		}
		r.mu.Lock()
		r.cache[cacheKey] = ci
		r.mu.Unlock()
		return ci, true
	}
	r.mu.RLock()
	cached, hasCached := r.cache[cacheKey]
	r.mu.RUnlock()
	if hasCached {
		return cached, true
	}
	return "", false
}

var _ pipeline.Topology = (*ResilientTopology)(nil)
var _ pipeline.CIResolver = (*ResilientCIResolver)(nil)
