// Package pipeline holds the alert pipeline core: ingestion, fingerprinting,
// deduplication and topology-aware correlation.
//
// This file wires the HTTP server that exposes the pipeline: event ingestion,
// group queries, and health checks.

package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"
)

// Server bundles the pipeline runtime components exposed over HTTP.
type Server struct {
	Gateway    *Gateway
	Deduper    *Deduper
	Correlator *Correlator
	Persistence *MemPersistence
	Producer   *MemProducer
	Now        func() time.Time
}

// NewServer creates a Server with default configuration and in-memory ports.
func NewServer() *Server {
	producer := NewMemProducer()
	store := NewMemStore()
	persistence := NewMemPersistence()

	deduper := &Deduper{
		Store:       store,
		Maintenance: MaintenanceWindows{},
		Producer:    producer,
		StaleAfter:  time.Hour,
	}
	correlator := NewCorrelator(DefaultCorrelatorConfig(), MemTopo{}, nil, producer)
	gateway := &Gateway{
		Tenants:  FixedTenant("default"),
		CIs:      CIByNode{},
		Producer: producer,
		Now:      time.Now,
	}

	return &Server{
		Gateway:     gateway,
		Deduper:     deduper,
		Correlator:  correlator,
		Persistence: persistence,
		Producer:    producer,
		Now:         time.Now,
	}
}

// Routes returns an http.Handler with all pipeline routes.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/events", IngestHandler(s.Gateway))
	mux.HandleFunc("/v1/groups", s.handleGroups)
	mux.HandleFunc("/v1/groups/", s.handleGroup)
	mux.HandleFunc("/v1/health", s.handleHealth)
	mux.HandleFunc("/v1/metrics", s.handleMetrics)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"status":"ok","time":%d}`, s.Now().UnixMilli())
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"groups":%d,"messages":%d}`,
		s.Persistence.GroupsCount(context.Background()),
		len(s.Producer.Messages(TopicDeduped)))
}

func (s *Server) handleGroups(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID := r.URL.Query().Get("tenant_id")
	groups, err := s.Persistence.ListGroups(context.Background(), tenantID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, groups)
}

func (s *Server) handleGroup(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	groupID := r.URL.Path[len("/v1/groups/"):]
	if groupID == "" {
		http.Error(w, "group id required", http.StatusBadRequest)
		return
	}
	g, ok, err := s.Persistence.GetGroup(context.Background(), groupID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !ok {
		http.Error(w, "group not found", http.StatusNotFound)
		return
	}
	writeJSON(w, g)
}

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("failed to write JSON: %v", err)
	}
}

// ListenAndServe starts the HTTP server on the given address.
func (s *Server) ListenAndServe(addr string) error {
	log.Printf("pipeline server listening on %s", addr)
	return http.ListenAndServe(addr, s.Routes())
}
