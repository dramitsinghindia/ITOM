// Package main is the entry point for the ITOM alert pipeline service.
//
// Run with: go run ./go/pipeline
// Build with: go build -o bin/itom-pipeline ./go/pipeline
package main

import (
	"log"
	"net/http"
	"time"

	"itom/go/pipeline"
)

func main() {
	s := pipeline.NewServer()

	// Wire in-memory ports with demo data
	cis := pipeline.CIByNode{
		"web01": "ci-web", "web02": "ci-web",
		"db01": "ci-db", "db02": "ci-db",
		"api01": "ci-api",
	}
	topo := pipeline.MemTopo{
		"ci-web":  {"ci-api"},
		"ci-api":  {"ci-db"},
		"ci-db":   {"ci-host"},
		"ci-host": {},
	}
	changes := pipeline.RecentChanges{
		"ci-db": time.Now().Add(-10 * time.Minute),
	}
	s.Deduper.Store = pipeline.NewMemStore()
	s.Correlator.Topo = topo
	s.Correlator.Changes = changes
	s.Gateway.CIs = cis

	addr := ":8080"
	log.Printf("ITOM alert pipeline starting on %s", addr)
	if err := http.ListenAndServe(addr, s.Routes()); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}
