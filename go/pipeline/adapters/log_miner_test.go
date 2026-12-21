package adapters

import "testing"

func TestMaskAndClusterLogEntries(t *testing.T) {
	entries := []CorrelatedLogEntry{
		{Service: "db-orders", Line: "2026-12-21T10:00:01Z ERROR conn refused from 10.0.0.12 req=550e8400-e29b-41d4-a716-446655440000 latency=420"},
		{Service: "db-orders", Line: "2026-12-21T10:00:05Z ERROR conn refused from 10.0.0.99 req=123e4567-e89b-12d3-a456-426614174000 latency=510"},
		{Service: "app-pay", Line: "2026-12-21T10:00:06Z ERROR conn refused from 10.0.1.7 req=aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee latency=600"},
		{Service: "app-cart", Line: "FATAL panic code=0x1f retries=3"},
	}

	clusters := ClusterLogEntries(entries, 10)
	if len(clusters) != 2 {
		t.Fatalf("expected 2 clusters, got %d: %+v", len(clusters), clusters)
	}
	if clusters[0].Count != 3 {
		t.Fatalf("expected top cluster count 3, got %+v", clusters[0])
	}
	if clusters[0].Template != "<TS> ERROR conn refused from <IP> req=<UUID> latency=<NUM>" {
		t.Fatalf("unexpected template: %q", clusters[0].Template)
	}
	if len(clusters[0].Services) != 2 || clusters[0].Services[0] != "app-pay" || clusters[0].Services[1] != "db-orders" {
		t.Fatalf("unexpected services: %+v", clusters[0].Services)
	}
	if clusters[1].Template != "FATAL panic code=<HEX> retries=<NUM>" {
		t.Fatalf("unexpected second template: %q", clusters[1].Template)
	}
}
