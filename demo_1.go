// Package pipeline holds the alert pipeline core: ingestion, fingerprinting,
// deduplication and topology-aware correlation.

package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"
)

// All types used here (Deduper, Correlator, MemStore, CIByNode, MemTopo,
// RecentChanges, MaintenanceWindows, Event, Alert, etc.) are defined in this
// same package, so no external imports are needed.

// RunDemo wires the full pipeline together end-to-end using the in-memory
// ports defined in mem_ports_1.go. It simulates a storm where a database
// failure cascades to web and API tiers, then shows root-cause scoring and
// group resolution.
//
// Call this from a test or a small main in a separate directory.
func RunDemo() {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC)

	// ---- Ports ----
	producer := NewMemProducer()
	store := NewMemStore()
	cis := CIByNode{
		"web01": "ci-web", "web02": "ci-web",
		"db01": "ci-db", "db02": "ci-db",
		"api01": "ci-api",
	}
	topo := MemTopo{
		"ci-web":  {"ci-api"},
		"ci-api":  {"ci-db"},
		"ci-db":   {"ci-host"},
		"ci-host": {},
	}
	changes := RecentChanges{
		"ci-db": t0.Add(-10 * time.Minute), // a change on the DB shortly before the storm
	}
	maint := MaintenanceWindows{}

	deduper := &Deduper{
		Store:       store,
		Maintenance: maint,
		Producer:    producer,
		StaleAfter:  time.Hour,
	}
	correlator := NewCorrelator(DefaultCorrelatorConfig(), topo, changes, producer)

	// ---- Simulate ingested events (as if they came through Gateway.ServeHTTP) ----
	now := t0
	events := []*Event{
		{TenantID: "t1", SourceSys: "prometheus", Node: "web01", CheckName: "HighLatency", MetricName: "http_latency",
			Severity: SevMajor, EventClass: "latency", Summary: "web latency spiking", ObservedAt: now.Add(5 * time.Second)},
		{TenantID: "t1", SourceSys: "prometheus", Node: "web02", CheckName: "HighLatency", MetricName: "http_latency",
			Severity: SevMajor, EventClass: "latency", Summary: "web latency spiking", ObservedAt: now.Add(6 * time.Second)},
		{TenantID: "t1", SourceSys: "zabbix", Node: "db01", CheckName: "Down", Severity: SevCritical, EventClass: "availability",
			Summary: "database unreachable", ObservedAt: now.Add(0)}, // cause arrives first
		{TenantID: "t1", SourceSys: "prometheus", Node: "api01", CheckName: "Errors", MetricName: "http_errors",
			Severity: SevMajor, EventClass: "errors", Summary: "api error rate up", ObservedAt: now.Add(8 * time.Second)},
		{TenantID: "t1", SourceSys: "ping", Node: "db01", CheckName: "Down", Severity: SevCritical, EventClass: "availability",
			Summary: "database unreachable", ObservedAt: now.Add(1 * time.Second)}, // duplicate of the DB alert
	}

	fmt.Println("=== Ingesting events ===")
	for i, e := range events {
		// Apply fingerprinting (as the Gateway does)
		if e.CIID == "" {
			if ci, ok := cis.Resolve(ctx, "t1", e.Node, e.Labels); ok {
				e.CIID = ci
			}
		}
		e.TenantID = "t1"
		e.Fingerprint = Fingerprint(e)

		emitted, err := deduper.Handle(ctx, e)
		if err != nil {
			log.Fatalf("dedup error: %v", err)
		}
		if !emitted {
			fmt.Printf("  event %d (%s): deduped (repeat, no emit)\n", i, e.CheckName)
			continue
		}

		// Find the stored deduped alert to feed the correlator
		alert := findAlert(store, e.TenantID, e.Fingerprint)
		if alert == nil {
			log.Fatalf("stored alert not found for fingerprint %s", e.Fingerprint)
		}

		group, err := correlator.Handle(ctx, alert)
		if err != nil {
			log.Fatalf("correlate error: %v", err)
		}
		if group != nil {
			fmt.Printf("  event %d (%s): emitted -> group %s, root cause=%s",
				i, e.CheckName, group.GroupID, group.RootCause.CIID)
			for _, c := range group.Candidates {
				fmt.Printf(" [candidate %s score=%.3f]", c.CIID, c.Score)
			}
			fmt.Println()
		} else {
			fmt.Printf("  event %d (%s): emitted but no group yet\n", i, e.CheckName)
		}
	}

	// ---- Resolve everything ----
	fmt.Println("\n=== Resolving alerts ===")
	for _, ci := range []string{"ci-web", "ci-api", "ci-db"} {
		alert := findOpenAlert(store, ci)
		if alert == nil {
			continue
		}
		alert.State = StateResolved
		alert.LastSeen = now.Add(2 * time.Minute)
		if err := store.Put(ctx, alert, time.Hour); err != nil {
			log.Fatalf("store put error: %v", err)
		}
		group, err := correlator.Handle(ctx, alert)
		if err != nil {
			log.Fatalf("resolve error: %v", err)
		}
		if group != nil {
			allResolved := true
			for _, m := range group.Alerts {
				if m.State != StateResolved {
					allResolved = false
					break
				}
			}
			fmt.Printf("  resolved %s -> group %s (allResolved=%v)\n", ci, group.GroupID, allResolved)
		}
	}

	// ---- Final state ----
	fmt.Println("\n=== Stored alerts ===")
	for _, a := range store.Alerts() {
		b, _ := json.MarshalIndent(a, "", "  ")
		fmt.Println(string(b))
	}

	// ---- Kafka topics ----
	fmt.Println("\n=== Published messages ===")
	for _, topic := range []string{TopicNormalized, TopicDeduped, TopicCorrelated} {
		msgs := producer.Messages(topic)
		fmt.Printf("  %s: %d messages\n", topic, len(msgs))
	}

	fmt.Println("\nDemo complete.")
}

func findAlert(s *MemStore, tenantID, fingerprint string) *Alert {
	for _, a := range s.Alerts() {
		if a.TenantID == tenantID && a.Fingerprint == fingerprint {
			return a
		}
	}
	return nil
}

func findOpenAlert(s *MemStore, ciID string) *Alert {
	for _, a := range s.Alerts() {
		if a.CIID == ciID && a.State == StateOpen {
			return a
		}
	}
	return nil
}
