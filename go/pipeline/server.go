// Package pipeline holds the alert pipeline core: ingestion, fingerprinting,
// deduplication and topology-aware correlation.
//
// This file wires the HTTP server that exposes the pipeline: CEM + multi-source
// ingestion, unbound alert triage, maintenance windows, RCA feedback, group
// queries, Prometheus metrics, SSE streaming, and health/readiness checks.

package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// WebhookDLQEntry captures a failed downstream webhook delivery for inspection/replay.
type WebhookDLQEntry struct {
	GroupID  string    `json:"group_id"`
	TenantID string    `json:"tenant_id"`
	URL      string    `json:"url"`
	Error    string    `json:"error"`
	FailedAt time.Time `json:"failed_at"`
}

// Server bundles the pipeline runtime components exposed over HTTP.
type Server struct {
	Gateway       *Gateway
	Deduper       *Deduper
	Correlator    *Correlator
	Persistence   GroupStore
	Producer      *MemProducer
	ExtraProducer Producer // optional external producer (e.g. Kafka)
	CIStore       *DynamicCIStore
	TopoStore     *DynamicTopo
	MaintStore    *DynamicMaintenance
	Metrics       *MetricsRegistry
	MetricsToken  string
	Stream        *SSEBroadcaster
	Tracer        *OTLPExporter
	ReadyCheck    func(ctx context.Context) error
	OnCorrelated     func(ctx context.Context, g *Group)
	OnGroupLifecycle func(ctx context.Context, g *Group)
	PIRFetcher       func(ctx context.Context, g *StoredGroup) map[string]interface{}
	Anomaly          *AnomalyDetector
	CORSOrigin       string
	Now           func() time.Time

	dlqMu sync.Mutex
	dlq   []WebhookDLQEntry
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
		if d.server.Anomaly != nil {
			d.server.Anomaly.EvaluateEvent(&ev)
		}
		d.server.Metrics.EventsIngested.Add(1)
		if _, err := d.server.Deduper.Handle(ctx, &ev); err != nil {
			return fmt.Errorf("dedup event: %w", err)
		}
	case TopicDeduped:
		var alert Alert
		if err := json.Unmarshal(value, &alert); err != nil {
			return fmt.Errorf("decode deduped alert: %w", err)
		}
		if alert.State == StateSuppressed {
			d.server.Metrics.AlertsSuppressed.Add(1)
			return nil
		}
		d.server.Metrics.AlertsDeduped.Add(1)
		if alert.CIID == "" {
			d.server.Metrics.UnboundAlerts.Add(1)
			_ = d.server.Persistence.RecordUnbound(ctx, &alert)
			jsonLogger.Warn("unbound alert queued", "tenant_id", alert.TenantID, "alert_id", alert.AlertID, "check", alert.CheckName)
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
		d.server.Stream.Publish(grp.TenantID, "group.updated", &grp)
		if d.server.OnCorrelated != nil && grp.RootCause != nil && grp.Status != "resolved" {
			d.server.OnCorrelated(ctx, &grp)
		}
		if d.server.OnGroupLifecycle != nil {
			d.server.OnGroupLifecycle(ctx, &grp)
		}
	}
	return nil
}

// NewServer creates a Server with default configuration, wired pipeline stages,
// dynamic CMDB/maintenance stores, Prometheus metrics, and SSE broadcaster.
func NewServer() *Server {
	producer := NewMemProducer()
	store := NewMemStore()
	persistence := NewMemPersistence()
	ciStore := NewDynamicCIStore(nil)
	topoStore := NewDynamicTopo(nil)
	maintStore := NewDynamicMaintenance()

	s := &Server{
		Persistence: persistence,
		Producer:    producer,
		CIStore:     ciStore,
		TopoStore:   topoStore,
		MaintStore:  maintStore,
		Metrics:     NewMetricsRegistry(),
		Stream:      NewSSEBroadcaster(),
		Anomaly:     NewAnomalyDetector(5, 3.0),
		CORSOrigin:  "*",
		Now:         time.Now,
	}
	dispatcher := &pipelineDispatcher{server: s}

	s.Deduper = &Deduper{
		Store:         store,
		Maintenance:   maintStore,
		Producer:      dispatcher,
		StaleAfter:    time.Hour,
		FlapThreshold: 4,
	}
	s.Correlator = NewCorrelator(DefaultCorrelatorConfig(), topoStore, nil, dispatcher)
	s.Gateway = &Gateway{
		Tenants:     EnterpriseTenantResolver{DefaultTenant: "default"},
		CIs:         ciStore,
		Producer:    dispatcher,
		RateLimiter: NewTenantRateLimiter(0, 0),
		RedactPII:   true,
		Now:         time.Now,
	}
	return s
}

// StartSweeper periodically expires stale/over-age correlation groups.
func (s *Server) StartSweeper(ctx context.Context, interval, idleAfter time.Duration) {
	if interval <= 0 {
		interval = time.Minute
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				if closed, err := s.Correlator.ExpireStale(ctx, now, idleAfter); err != nil {
					jsonLogger.Error("sweeper expire error", "err", err)
				} else if len(closed) > 0 {
					jsonLogger.Info("sweeper closed stale groups", "count", len(closed))
				}
			}
		}
	}()
}

// SetWebhook configures an asynchronous webhook with exponential backoff retry
// and DLQ capture invoked whenever an open group is correlated with a root cause.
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
			var lastErr error
			backoff := 200 * time.Millisecond
			for attempt := 0; attempt < 3; attempt++ {
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
				if err != nil {
					cancel()
					lastErr = err
					break
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Tenant-ID", g.TenantID)
				if apiKey != "" {
					req.Header.Set("X-API-Key", apiKey)
				}
				resp, err := client.Do(req)
				cancel()
				if err == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
					resp.Body.Close()
					s.Metrics.WebhookSuccess.Add(1)
					return
				}
				if err != nil {
					lastErr = err
				} else {
					lastErr = fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
					resp.Body.Close()
				}
				time.Sleep(backoff)
				backoff *= 2
			}
			s.Metrics.WebhookFailures.Add(1)
			s.dlqMu.Lock()
			s.dlq = append(s.dlq, WebhookDLQEntry{
				GroupID:  g.GroupID,
				TenantID: g.TenantID,
				URL:      url,
				Error:    fmt.Sprint(lastErr),
				FailedAt: time.Now().UTC(),
			})
			s.dlqMu.Unlock()
			jsonLogger.Error("webhook delivery failed after retries", "group_id", g.GroupID, "tenant_id", g.TenantID, "err", lastErr)
		}()
	}
}

// Routes returns an http.Handler with all pipeline routes and observability/security middleware.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/events", IngestHandler(s.Gateway))
	mux.HandleFunc("/v1/ingest/alertmanager", s.handleIngestAdapter(ParseAlertmanagerWebhook))
	mux.HandleFunc("/v1/ingest/datadog", s.handleIngestAdapter(ParseDatadogWebhook))
	mux.HandleFunc("/v1/ingest/cloudwatch", s.handleIngestAdapter(ParseCloudWatchWebhook))
	mux.HandleFunc("/v1/groups", s.handleGroups)
	mux.HandleFunc("/v1/groups/", s.handleGroupRoutes)
	mux.HandleFunc("/v1/unbound-alerts", s.handleUnboundAlerts)
	mux.HandleFunc("/v1/unbound-alerts/", s.handleUnboundBind)
	mux.HandleFunc("/v1/maintenance", s.handleMaintenance)
	mux.HandleFunc("/v1/maintenance/", s.handleMaintenanceDelete)
	mux.HandleFunc("/v1/topology", s.handleTopology)
	mux.HandleFunc("/v1/rca-feedback", s.handleListFeedback)
	mux.HandleFunc("/v1/dlq", s.handleDLQ)
	mux.HandleFunc("/v1/stream", s.handleStream)
	mux.HandleFunc("/v1/health", s.handleHealth)
	mux.HandleFunc("/v1/ready", s.handleReady)
	mux.HandleFunc("/v1/metrics", s.handleMetrics)
	mux.HandleFunc("/metrics", s.handlePrometheusMetrics)
	return s.withMiddleware(mux)
}

func (s *Server) withMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		traceID := traceIDFromRequest(r)
		w.Header().Set("X-Trace-ID", traceID)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Cache-Control", "no-store")
		if s.CORSOrigin != "" {
			w.Header().Set("Access-Control-Allow-Origin", s.CORSOrigin)
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key, X-Tenant-ID, traceparent, X-Trace-ID")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		dur := time.Since(start)
		normPath := normalizeMetricPath(r.URL.Path)
		s.Metrics.ObserveHTTP(r.Method, normPath, rec.status, dur)
		if s.Tracer != nil && r.URL.Path != "/v1/health" && r.URL.Path != "/v1/ready" && r.URL.Path != "/metrics" {
			s.Tracer.EmitSpan(traceID, r.Method+" "+normPath, start, start.Add(dur), map[string]string{
				"http.method":      r.Method,
				"http.target":      r.URL.Path,
				"http.status_code": fmt.Sprintf("%d", rec.status),
			})
		}
		if r.URL.Path != "/v1/health" && r.URL.Path != "/v1/ready" {
			jsonLogger.Info("http_request",
				"method", r.Method,
				"path", r.URL.Path,
				"status", rec.status,
				"duration_ms", dur.Milliseconds(),
				"trace_id", traceID,
			)
		}
	})
}

func (s *Server) handleIngestAdapter(parser func([]byte) ([]Event, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		tenantID, err := s.Gateway.Tenants.Resolve(r)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if s.Gateway.RateLimiter != nil && !s.Gateway.RateLimiter.Allow(tenantID) {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
		if err != nil {
			http.Error(w, "invalid payload", http.StatusBadRequest)
			return
		}
		batch, err := parser(raw)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		now := s.Gateway.Now()
		for i := range batch {
			e := &batch[i]
			if s.Gateway.RedactPII {
				RedactEvent(e)
			}
			e.TenantID = tenantID
			e.EventID = newID()
			e.ReceivedAt = now
			if e.ObservedAt.IsZero() || e.ObservedAt.After(now.Add(5*time.Minute)) {
				e.ObservedAt = now
			}
			if e.CIID == "" && s.Gateway.CIs != nil {
				if ci, ok := s.Gateway.CIs.Resolve(r.Context(), tenantID, e.Node, e.Labels); ok {
					e.CIID = ci
				}
			}
			e.Fingerprint = Fingerprint(e)
		}
		for i := range batch {
			e := &batch[i]
			payload, _ := json.Marshal(e)
			if err := s.Gateway.Producer.Produce(r.Context(), TopicNormalized, e.TenantID+"|"+e.Fingerprint, payload); err != nil {
				http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		writeJSONStatus(w, http.StatusAccepted, map[string]interface{}{
			"accepted": len(batch),
			"source":   batch[0].SourceSys,
		})
	}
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
	fmt.Fprintf(w, `{"groups":%d,"messages":%d,"events_ingested":%d,"alerts_deduped":%d,"alerts_suppressed":%d,"unbound_alerts":%d,"webhook_failures":%d}`,
		s.Persistence.GroupsCount(r.Context()),
		len(s.Producer.Messages(TopicDeduped)),
		s.Metrics.EventsIngested.Load(),
		s.Metrics.AlertsDeduped.Load(),
		s.Metrics.AlertsSuppressed.Load(),
		s.Metrics.UnboundAlerts.Load(),
		s.Metrics.WebhookFailures.Load())
}

func (s *Server) resolveAuthorized(w http.ResponseWriter, r *http.Request, perm string) (string, bool) {
	if resolver, ok := s.Gateway.Tenants.(EnterpriseTenantResolver); ok {
		id, err := resolver.ResolveIdentity(r)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return "", false
		}
		if perm != "" && !HasPermission(id, perm) {
			http.Error(w, "forbidden: insufficient scope "+perm, http.StatusForbidden)
			return "", false
		}
		return id.TenantID, true
	}
	tenantID, err := s.Gateway.Tenants.Resolve(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return "", false
	}
	return tenantID, true
}

func (s *Server) handlePrometheusMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.MetricsToken != "" {
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		tok := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		if tok == "" {
			tok = strings.TrimSpace(r.Header.Get("X-Metrics-Token"))
		}
		if tok != s.MetricsToken {
			http.Error(w, "unauthorized metrics scrape", http.StatusUnauthorized)
			return
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(s.Metrics.RenderPrometheus(s.Persistence.GroupsCount(r.Context()))))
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

func (s *Server) handleGroupRoutes(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/groups/")
	if strings.HasSuffix(rest, "/rca-feedback") {
		groupID := strings.TrimSuffix(rest, "/rca-feedback")
		s.handleRCAFeedback(w, r, groupID)
		return
	}
	if strings.HasSuffix(rest, "/pir") {
		groupID := strings.TrimSuffix(rest, "/pir")
		s.handleGroupPIR(w, r, groupID)
		return
	}
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, err := s.Gateway.Tenants.Resolve(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if rest == "" || strings.Contains(rest, "/") {
		http.Error(w, "group id required", http.StatusBadRequest)
		return
	}
	g, ok, err := s.Persistence.GetGroup(r.Context(), rest)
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

func (s *Server) handleGroupPIR(w http.ResponseWriter, r *http.Request, groupID string) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, authOK := s.resolveAuthorized(w, r, "groups:read")
	if !authOK {
		return
	}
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

	impacted := make([]string, 0, len(g.Alerts))
	seenCI := map[string]bool{}
	for _, a := range g.Alerts {
		if a != nil && a.CIID != "" && !seenCI[a.CIID] {
			seenCI[a.CIID] = true
			impacted = append(impacted, a.CIID)
		}
	}
	dedupRatio := 1.0
	if len(g.Alerts) > 0 {
		dedupRatio = float64(g.RawEvents) / float64(len(g.Alerts))
	}
	pir := map[string]interface{}{
		"group_id":           g.GroupID,
		"tenant_id":          g.TenantID,
		"status":             g.Status,
		"opened_at":          g.OpenedAt,
		"last_activity_at":   g.LastActivity,
		"duration_seconds":   g.LastActivity.Sub(g.OpenedAt).Seconds(),
		"alert_count":        len(g.Alerts),
		"raw_event_count":    g.RawEvents,
		"deduplication_ratio": dedupRatio,
		"root_cause":         g.RootCause,
		"candidates":         g.Candidates,
		"impacted_cis":       impacted,
	}
	if s.PIRFetcher != nil {
		for k, v := range s.PIRFetcher(r.Context(), g) {
			pir[k] = v
		}
	}
	writeJSON(w, pir)
}

func (s *Server) handleRCAFeedback(w http.ResponseWriter, r *http.Request, groupID string) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, authOK := s.resolveAuthorized(w, r, "rca:feedback")
	if !authOK {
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
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var req struct {
		ActualCI string `json:"actual_ci"`
		Accurate bool   `json:"accurate"`
		Actor    string `json:"actor"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&req); err != nil {
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}
	predictedCI := ""
	var predFeatures, actualFeatures map[string]float64
	if g.RootCause != nil {
		predictedCI = g.RootCause.CIID
		predFeatures = g.RootCause.Features
	}
	for _, c := range g.Candidates {
		if c.CIID == req.ActualCI {
			actualFeatures = c.Features
			break
		}
	}
	fb := &RCAFeedback{
		GroupID:     groupID,
		TenantID:    tenantID,
		PredictedCI: predictedCI,
		ActualCI:    req.ActualCI,
		Accurate:    req.Accurate,
		Actor:       req.Actor,
		At:          s.Now().UTC(),
	}
	if err := s.Persistence.RecordRCAFeedback(r.Context(), fb); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.Correlator.TuneWeights(tenantID, req.Accurate, predFeatures, actualFeatures)
	writeJSONStatus(w, http.StatusCreated, fb)
}

func (s *Server) handleListFeedback(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, err := s.Gateway.Tenants.Resolve(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	list, err := s.Persistence.ListRCAFeedback(r.Context(), tenantID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, list)
}

func (s *Server) handleUnboundAlerts(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, err := s.Gateway.Tenants.Resolve(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	alerts, err := s.Persistence.ListUnbound(r.Context(), tenantID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, alerts)
}

func (s *Server) handleUnboundBind(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, authOK := s.resolveAuthorized(w, r, "unbound:write")
	if !authOK {
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/v1/unbound-alerts/")
	if !strings.HasSuffix(rest, "/bind") {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	alertID := strings.TrimSuffix(rest, "/bind")
	var req struct {
		CIID string `json:"ci_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&req); err != nil || strings.TrimSpace(req.CIID) == "" {
		http.Error(w, "ci_id is required", http.StatusBadRequest)
		return
	}
	alert, ok, err := s.Persistence.DeleteUnbound(r.Context(), tenantID, alertID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !ok {
		http.Error(w, "unbound alert not found", http.StatusNotFound)
		return
	}
	if s.CIStore != nil && alert.Node != "" {
		s.CIStore.Bind(tenantID, alert.Node, req.CIID)
	}
	alert.CIID = req.CIID
	group, err := s.Correlator.Handle(r.Context(), alert)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]interface{}{"bound": true, "alert_id": alertID, "ci_id": req.CIID, "group": group})
}

func (s *Server) handleMaintenance(w http.ResponseWriter, r *http.Request) {
	perm := "maintenance:read"
	if r.Method == http.MethodPost {
		perm = "maintenance:write"
	}
	tenantID, authOK := s.resolveAuthorized(w, r, perm)
	if !authOK {
		return
	}
	if s.MaintStore == nil {
		http.Error(w, "maintenance store not configured", http.StatusNotImplemented)
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, s.MaintStore.List(tenantID))
	case http.MethodPost:
		var rec MaintenanceWindowRecord
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&rec); err != nil {
			http.Error(w, "invalid payload", http.StatusBadRequest)
			return
		}
		if rec.CIID == "" {
			http.Error(w, "ci_id is required", http.StatusBadRequest)
			return
		}
		if rec.WindowID == "" {
			rec.WindowID = "mw-" + newID()[:8]
		}
		rec.TenantID = tenantID
		if rec.StartsAt.IsZero() {
			rec.StartsAt = s.Now().UTC()
		}
		if rec.EndsAt.IsZero() {
			rec.EndsAt = rec.StartsAt.Add(time.Hour)
		}
		s.MaintStore.Upsert(&rec)
		writeJSONStatus(w, http.StatusCreated, rec)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleMaintenanceDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, authOK := s.resolveAuthorized(w, r, "maintenance:write")
	if !authOK {
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/v1/maintenance/")
	if id == "" || s.MaintStore == nil || !s.MaintStore.Delete(tenantID, id) {
		http.Error(w, "maintenance window not found", http.StatusNotFound)
		return
	}
	writeJSON(w, map[string]bool{"deleted": true})
}

func (s *Server) handleTopology(w http.ResponseWriter, r *http.Request) {
	perm := "topology:read"
	if r.Method == http.MethodPost {
		perm = "topology:write"
	}
	tenantID, authOK := s.resolveAuthorized(w, r, perm)
	if !authOK {
		return
	}
	switch r.Method {
	case http.MethodGet:
		var cis map[string]string
		var edges map[string][]string
		if s.CIStore != nil {
			cis = s.CIStore.Snapshot()
		}
		if s.TopoStore != nil {
			edges = s.TopoStore.Snapshot()
		}
		writeJSON(w, map[string]interface{}{"cis": cis, "edges": edges})
	case http.MethodPost:
		var req struct {
			CIs []struct {
				Node string `json:"node"`
				CIID string `json:"ci_id"`
			} `json:"cis"`
			Edges   map[string][]string `json:"edges"`
			Replace bool                `json:"replace"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&req); err != nil {
			http.Error(w, "invalid payload", http.StatusBadRequest)
			return
		}
		if s.CIStore != nil {
			for _, c := range req.CIs {
				if c.Node != "" && c.CIID != "" {
					s.CIStore.Bind(tenantID, c.Node, c.CIID)
				}
			}
		}
		if s.TopoStore != nil && len(req.Edges) > 0 {
			if req.Replace {
				s.TopoStore.ReplaceAll(req.Edges)
			} else {
				s.TopoStore.Merge(req.Edges)
			}
		}
		writeJSON(w, map[string]bool{"updated": true})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleDLQ(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, authOK := s.resolveAuthorized(w, r, "dlq:read")
	if !authOK {
		return
	}
	s.dlqMu.Lock()
	defer s.dlqMu.Unlock()
	out := []WebhookDLQEntry{}
	for _, e := range s.dlq {
		if e.TenantID == tenantID {
			out = append(out, e)
		}
	}
	writeJSON(w, out)
}

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, err := s.Gateway.Tenants.Resolve(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	ch := s.Stream.Subscribe(tenantID)
	defer s.Stream.Unsubscribe(ch)

	_, _ = fmt.Fprintf(w, "event: connected\ndata: {\"tenant_id\":%q}\n\n", tenantID)
	flusher.Flush()

	keepAlive := time.NewTicker(15 * time.Second)
	defer keepAlive.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case msg, open := <-ch:
			if !open {
				return
			}
			_, _ = w.Write(msg)
			flusher.Flush()
		case <-keepAlive.C:
			_, _ = w.Write([]byte(": keepalive\n\n"))
			flusher.Flush()
		}
	}
}

func writeJSON(w http.ResponseWriter, v interface{}) {
	writeJSONStatus(w, http.StatusOK, v)
}

func writeJSONStatus(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		jsonLogger.Error("failed to write JSON", "err", err)
	}
}

// ListenAndServe starts the HTTP server on the given address with safe timeouts.
func (s *Server) ListenAndServe(addr string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      0, // allow long-lived SSE streams; handler timeouts enforced per request
		IdleTimeout:       60 * time.Second,
	}
	jsonLogger.Info("pipeline server listening", "addr", addr)
	return srv.ListenAndServe()
}
