// Package pipeline holds the alert pipeline core: ingestion, fingerprinting,
// deduplication and topology-aware correlation.
//
// This file wires the HTTP server that exposes the pipeline: event ingestion,
// group queries, metrics, and health/readiness checks.

package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// Server bundles the pipeline runtime components exposed over HTTP.
type Server struct {
	Gateway        *Gateway
	Deduper        *Deduper
	Correlator     *Correlator
	Persistence    *MemPersistence
	Producer       *MemProducer
	ExtraProducer  Producer // optional external producer (e.g. Kafka)
	ReadyCheck     func(ctx context.Context) error
	OnCorrelated   func(ctx context.Context, g *Group)
	CORSOrigin     string
	Now            func() time.Time
	eventsIngested atomic.Int64
	unboundAlerts  atomic.Int64
}

// pipelineDispatcher implements Producer to record messages in MemProducer,
// optionally forward to ExtraProducer, and drive downstream pipeline stages.
type pipelineDispatcher struct {
	server *Server
}

func (d *pipelineDispatcher) Produce(ctx context.Context, topic, key string, value []byte) error {
	if err := d.server.Producer.Produce(ctx, topic, key, value); err != nil {
		return err
	}
	if d.server.ExtraProducer != nil {
		if err := d.server.ExtraProducer.Produce(ctx, topic, key, value); err != nil {
			return err
		}
	}
	switch topic {
	case TopicNormalized:
		var ev Event
		if err := json.Unmarshal(value, &ev); err != nil {
			return fmt.Errorf("decode normalized event: %w", err)
		}
		d.server.eventsIngested.Add(1)
		if _, err := d.server.Deduper.Handle(ctx, &ev); err != nil {
			return fmt.Errorf("dedup event: %w", err)
		}
	case TopicDeduped:
		var alert Alert
		if err := json.Unmarshal(value, &alert); err != nil {
			return fmt.Errorf("decode deduped alert: %w", err)
		}
		if alert.State == StateSuppressed {
			return nil
		}
		if alert.CIID == "" {
			d.server.unboundAlerts.Add(1)
			log.Printf("unbound alert queued: tenant=%s fingerprint=%s check=%s", alert.TenantID, alert.Fingerprint, alert.CheckName)
			return nil
		}
		if _, err := d.server.Correlator.Handle(ctx, &alert); err != nil {
			return fmt.Errorf("correlate alert: %w", err)
		}
	case TopicCorrelated:
		var grp Group
		if err := json.Unmarshal(value, &grp); err != nil {
			return fmt.Errorf("decode correlated group: %w", err)
		}
		if err := d.server.Persistence.StoreGroup(ctx, &grp); err != nil {
			return fmt.Errorf("persist group: %w", err)
		}
		if d.server.OnCorrelated != nil && grp.RootCause != nil && grp.Status != "resolved" {
			d.server.OnCorrelated(ctx, &grp)
		}
	}
	return nil
}

// NewServer creates a Server with default configuration, wired pipeline stages,
// and in-memory ports.
func NewServer() *Server {
	producer := NewMemProducer()
	store := NewMemStore()
	persistence := NewMemPersistence()

	s := &Server{
		Persistence: persistence,
		Producer:    producer,
		CORSOrigin:  "*",
		Now:         time.Now,
	}
	dispatcher := &pipelineDispatcher{server: s}

	s.Deduper = &Deduper{
		Store:       store,
		Maintenance: MaintenanceWindows{},
		Producer:    dispatcher,
		StaleAfter:  time.Hour,
	}
	s.Correlator = NewCorrelator(DefaultCorrelatorConfig(), MemTopo{}, nil, dispatcher)
	s.Gateway = &Gateway{
		Tenants:  DevTenantResolver{DefaultTenant: "default"},
		CIs:      CIByNode{},
		Producer: dispatcher,
		Now:      time.Now,
	}
	return s
}

// SetWebhook configures an asynchronous webhook invoked whenever an open group
// is correlated with a root cause.
func (s *Server) SetWebhook(url, apiKey string, timeout time.Duration) {
	if url == "" {
		return
	}
	client := &http.Client{Timeout: timeout}
	s.OnCorrelated = func(_ context.Context, g *Group) {
		body, err := json.Marshal(g)
		if err != nil {
			return
		}
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
			if err != nil {
				log.Printf("webhook request build error: %v", err)
				return
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Tenant-ID", g.TenantID)
			if apiKey != "" {
				req.Header.Set("X-API-Key", apiKey)
			}
			resp, err := client.Do(req)
			if err != nil {
				log.Printf("webhook delivery error: %v", err)
				return
			}
			resp.Body.Close()
		}()
	}
}

// Routes returns an http.Handler with all pipeline routes and security/CORS middleware.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/events", IngestHandler(s.Gateway))
	mux.HandleFunc("/v1/groups", s.handleGroups)
	mux.HandleFunc("/v1/groups/", s.handleGroup)
	mux.HandleFunc("/v1/health", s.handleHealth)
	mux.HandleFunc("/v1/ready", s.handleReady)
	mux.HandleFunc("/v1/metrics", s.handleMetrics)
	return s.withMiddleware(mux)
}

func (s *Server) withMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Cache-Control", "no-store")
		if s.CORSOrigin != "" {
			w.Header().Set("Access-Control-Allow-Origin", s.CORSOrigin)
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key, X-Tenant-ID")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"status":"ok","time":%d}`, s.Now().UnixMilli())
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.ReadyCheck != nil {
		if err := s.ReadyCheck(r.Context()); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "not_ready", "error": err.Error()})
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"status":"ready","time":%d}`, s.Now().UnixMilli())
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if _, err := s.Gateway.Tenants.Resolve(r); err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"groups":%d,"messages":%d,"events_ingested":%d,"unbound_alerts":%d}`,
		s.Persistence.GroupsCount(r.Context()),
		len(s.Producer.Messages(TopicDeduped)),
		s.eventsIngested.Load(),
		s.unboundAlerts.Load())
}

func (s *Server) handleGroups(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, err := s.Gateway.Tenants.Resolve(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	requestedTenant := strings.TrimSpace(r.URL.Query().Get("tenant_id"))
	if requestedTenant != "" && requestedTenant != tenantID {
		http.Error(w, "forbidden: tenant mismatch", http.StatusForbidden)
		return
	}
	groups, err := s.Persistence.ListGroups(r.Context(), tenantID)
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
	tenantID, err := s.Gateway.Tenants.Resolve(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	groupID := strings.TrimPrefix(r.URL.Path, "/v1/groups/")
	if groupID == "" || strings.Contains(groupID, "/") {
		http.Error(w, "group id required", http.StatusBadRequest)
		return
	}
	g, ok, err := s.Persistence.GetGroup(r.Context(), groupID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !ok {
		http.Error(w, "group not found", http.StatusNotFound)
		return
	}
	if g.TenantID != tenantID {
		http.Error(w, "forbidden: cross-tenant access denied", http.StatusForbidden)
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

// ListenAndServe starts the HTTP server on the given address with safe timeouts.
func (s *Server) ListenAndServe(addr string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("pipeline server listening on %s", addr)
	return srv.ListenAndServe()
}
