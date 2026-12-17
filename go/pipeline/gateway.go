// Package pipeline holds the alert pipeline core: ingestion, fingerprinting,
// deduplication and topology-aware correlation.
//
// This file adds convenience helpers on top of the core pipeline:
// IngestHandler adapts the Gateway into an http.HandlerFunc, and ReadBody
// reads an HTTP request body safely.

package pipeline

import (
	"io"
	"net/http"
)

// IngestHandler is a convenience wrapper that adapts a Gateway into an
// http.HandlerFunc for use with standard muxes.
func IngestHandler(g *Gateway) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		g.ServeHTTP(w, r)
	}
}

// ReadBody reads and closes the request body, returning its bytes.
func ReadBody(r *http.Request) ([]byte, error) {
	defer r.Body.Close()
	return io.ReadAll(r.Body)
}
