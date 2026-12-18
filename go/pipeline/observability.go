// Package pipeline holds the alert pipeline core.
//
// This file provides Prometheus metrics exposition (/metrics), W3C traceparent
// propagation, structured JSON logging (slog), and SSE event broadcasting.

package pipeline

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var jsonLogger = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

// MetricsRegistry tracks operational counters & latencies for Prometheus /metrics.
type MetricsRegistry struct {
	EventsIngested   atomic.Int64
	AlertsDeduped    atomic.Int64
	AlertsSuppressed atomic.Int64
	UnboundAlerts    atomic.Int64
	WebhookSuccess   atomic.Int64
	WebhookFailures  atomic.Int64

	mu           sync.Mutex
	httpRequests map[string]int64
	httpDurMs    map[string]float64
}

func NewMetricsRegistry() *MetricsRegistry {
	return &MetricsRegistry{
		httpRequests: map[string]int64{},
		httpDurMs:    map[string]float64{},
	}
}

func (m *MetricsRegistry) ObserveHTTP(method, path string, status int, dur time.Duration) {
	key := fmt.Sprintf(`method="%s",path="%s",status="%d"`, method, path, status)
	durKey := fmt.Sprintf(`method="%s",path="%s"`, method, path)
	m.mu.Lock()
	m.httpRequests[key]++
	m.httpDurMs[durKey] += float64(dur.Microseconds()) / 1000.0
	m.mu.Unlock()
}

func (m *MetricsRegistry) RenderPrometheus(groupsCount int) string {
	var b strings.Builder
	b.WriteString("# HELP itom_events_ingested_total Total raw events ingested.\n")
	b.WriteString("# TYPE itom_events_ingested_total counter\n")
	fmt.Fprintf(&b, "itom_events_ingested_total %d\n", m.EventsIngested.Load())

	b.WriteString("# HELP itom_alerts_deduped_total Total deduplicated alerts emitted downstream.\n")
	b.WriteString("# TYPE itom_alerts_deduped_total counter\n")
	fmt.Fprintf(&b, "itom_alerts_deduped_total %d\n", m.AlertsDeduped.Load())

	b.WriteString("# HELP itom_alerts_suppressed_total Total maintenance-suppressed alerts.\n")
	b.WriteString("# TYPE itom_alerts_suppressed_total counter\n")
	fmt.Fprintf(&b, "itom_alerts_suppressed_total %d\n", m.AlertsSuppressed.Load())

	b.WriteString("# HELP itom_unbound_alerts_total Total alerts routed to unbound queue.\n")
	b.WriteString("# TYPE itom_unbound_alerts_total counter\n")
	fmt.Fprintf(&b, "itom_unbound_alerts_total %d\n", m.UnboundAlerts.Load())

	b.WriteString("# HELP itom_groups_active Current persisted correlation groups.\n")
	b.WriteString("# TYPE itom_groups_active gauge\n")
	fmt.Fprintf(&b, "itom_groups_active %d\n", groupsCount)

	b.WriteString("# HELP itom_webhook_deliveries_total Webhook deliveries by outcome.\n")
	b.WriteString("# TYPE itom_webhook_deliveries_total counter\n")
	fmt.Fprintf(&b, "itom_webhook_deliveries_total{status=\"success\"} %d\n", m.WebhookSuccess.Load())
	fmt.Fprintf(&b, "itom_webhook_deliveries_total{status=\"failure\"} %d\n", m.WebhookFailures.Load())

	m.mu.Lock()
	reqKeys := make([]string, 0, len(m.httpRequests))
	for k := range m.httpRequests {
		reqKeys = append(reqKeys, k)
	}
	sort.Strings(reqKeys)
	b.WriteString("# HELP itom_http_requests_total Total HTTP requests.\n")
	b.WriteString("# TYPE itom_http_requests_total counter\n")
	for _, k := range reqKeys {
		fmt.Fprintf(&b, "itom_http_requests_total{%s} %d\n", k, m.httpRequests[k])
	}

	durKeys := make([]string, 0, len(m.httpDurMs))
	for k := range m.httpDurMs {
		durKeys = append(durKeys, k)
	}
	sort.Strings(durKeys)
	b.WriteString("# HELP itom_http_request_duration_ms_sum Total HTTP request duration in ms.\n")
	b.WriteString("# TYPE itom_http_request_duration_ms_sum counter\n")
	for _, k := range durKeys {
		fmt.Fprintf(&b, "itom_http_request_duration_ms_sum{%s} %.3f\n", k, m.httpDurMs[k])
	}
	m.mu.Unlock()
	return b.String()
}

// SSEBroadcaster fans out real-time group updates to connected SSE subscribers.
type SSEBroadcaster struct {
	mu   sync.Mutex
	subs map[chan []byte]string // channel -> tenantID ("" = all)
}

func NewSSEBroadcaster() *SSEBroadcaster {
	return &SSEBroadcaster{subs: map[chan []byte]string{}}
}

func (s *SSEBroadcaster) Subscribe(tenantID string) chan []byte {
	ch := make(chan []byte, 32)
	s.mu.Lock()
	s.subs[ch] = tenantID
	s.mu.Unlock()
	return ch
}

func (s *SSEBroadcaster) Unsubscribe(ch chan []byte) {
	s.mu.Lock()
	delete(s.subs, ch)
	close(ch)
	s.mu.Unlock()
}

func (s *SSEBroadcaster) Publish(tenantID string, eventName string, payload interface{}) {
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	msg := []byte(fmt.Sprintf("event: %s\ndata: %s\n\n", eventName, string(data)))
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch, subTenant := range s.subs {
		if subTenant != "" && subTenant != tenantID {
			continue
		}
		select {
		case ch <- msg:
		default:
			// Drop slow subscriber frame rather than blocking the pipeline
		}
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func traceIDFromRequest(r *http.Request) string {
	if tp := strings.TrimSpace(r.Header.Get("traceparent")); tp != "" {
		parts := strings.Split(tp, "-")
		if len(parts) >= 2 && len(parts[1]) == 32 {
			return parts[1]
		}
	}
	if x := strings.TrimSpace(r.Header.Get("X-Trace-ID")); x != "" {
		return x
	}
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func normalizeMetricPath(p string) string {
	switch {
	case strings.HasPrefix(p, "/v1/groups/"):
		return "/v1/groups/:id"
	case strings.HasPrefix(p, "/v1/unbound-alerts/"):
		return "/v1/unbound-alerts/:id"
	case strings.HasPrefix(p, "/v1/maintenance/"):
		return "/v1/maintenance/:id"
	default:
		return p
	}
}
