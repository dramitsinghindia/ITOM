package adapters

import (
	"context"
	"errors"
	"testing"
	"time"
)

type failingTopo struct{ err error }

func (f failingTopo) Dependencies(_ context.Context, _, _ string, _ int) (map[string]int, error) {
	return nil, f.err
}

func TestCircuitBreakerOpensAndRecovers(t *testing.T) {
	cb := NewCircuitBreaker(2, 20*time.Millisecond)
	rt := &ResilientTopology{Inner: failingTopo{err: errors.New("timeout")}, Breaker: cb}

	if _, err := rt.Dependencies(context.Background(), "t1", "ci1", 2); err == nil {
		t.Fatal("expected first call to propagate error")
	}
	if _, err := rt.Dependencies(context.Background(), "t1", "ci1", 2); err == nil {
		t.Fatal("expected second call to propagate error")
	}
	if cb.State() != "open" {
		t.Fatalf("expected circuit open, got %s", cb.State())
	}
	// While open, fast-fails to empty map without calling inner error
	deps, err := rt.Dependencies(context.Background(), "t1", "ci1", 2)
	if err != nil || len(deps) != 0 {
		t.Fatalf("expected graceful empty fallback while open, got (%v, %v)", deps, err)
	}
	time.Sleep(25 * time.Millisecond)
	if !cb.Allow() {
		t.Fatal("expected half-open allow after reset timeout")
	}
}
