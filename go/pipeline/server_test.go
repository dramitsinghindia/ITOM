package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestServerEndToEndIngestionAndCorrelation(t *testing.T) {
	s := NewServer()
	s.Gateway.CIs = CIByNode{
		"web01": "app-cart",
		"api01": "app-pay",
		"db01":  "db-orders",
	}
	s.Correlator.Topo = MemTopo{
		"app-cart": {"db-orders"},
		"app-pay":  {"db-orders"},
	}

	events := []Event{
		{SourceSys: "prometheus", Node: "web01", CheckName: "HighLatency", Severity: SevMajor, EventClass: "latency", ObservedAt: t0.Add(5 * time.Second)},
		{SourceSys: "zabbix", Node: "db01", CheckName: "Down", Severity: SevCritical, EventClass: "availability", ObservedAt: t0},
		{SourceSys: "prometheus", Node: "api01", CheckName: "Errors", Severity: SevMajor, EventClass: "errors", ObservedAt: t0.Add(8 * time.Second)},
		// Duplicate repeat of db01 should collapse in dedup
		{SourceSys: "zabbix", Node: "db01", CheckName: "Down", Severity: SevCritical, EventClass: "availability", ObservedAt: t0.Add(10 * time.Second)},
	}
	body, _ := json.Marshal(events)

	req := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(body))
	req.Header.Set("X-Tenant-ID", "t1")
	rec := httptest.NewRecorder()
	handler := s.Routes()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("missing security header X-Content-Type-Options")
	}
	if rec.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatal("missing security header X-Frame-Options")
	}

	// List groups for t1
	gReq := httptest.NewRequest(http.MethodGet, "/v1/groups", nil)
	gReq.Header.Set("X-Tenant-ID", "t1")
	gRec := httptest.NewRecorder()
	handler.ServeHTTP(gRec, gReq)
	if gRec.Code != http.StatusOK {
		t.Fatalf("GET /v1/groups status %d", gRec.Code)
	}
	var groups []*StoredGroup
	if err := json.Unmarshal(gRec.Body.Bytes(), &groups); err != nil {
		t.Fatalf("decode groups: %v", err)
	}
	if len(groups) != 1 {
		t.Fatalf("expected 1 correlated group, got %d", len(groups))
	}
	if groups[0].RootCause == nil || groups[0].RootCause.CIID != "db-orders" {
		t.Fatalf("expected root cause db-orders, got %+v", groups[0].RootCause)
	}
	if groups[0].AlertCount != 3 || groups[0].RawEvents != 3 {
		t.Fatalf("expected 3 deduped alerts and 3 correlated raw events (4th was noise-reduced by deduper), got alerts=%d raw=%d", groups[0].AlertCount, groups[0].RawEvents)
	}
	if s.Metrics.EventsIngested.Load() != 4 {
		t.Fatalf("expected 4 ingested events, got %d", s.Metrics.EventsIngested.Load())
	}
	// Escalate db01? No, send a new escalation on web01 (major -> critical) to verify RawEvents updates on emit.
	escBody, _ := json.Marshal([]Event{
		{SourceSys: "prometheus", Node: "web01", CheckName: "HighLatency", Severity: SevCritical, EventClass: "latency", ObservedAt: t0.Add(15 * time.Second)},
	})
	escReq := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(escBody))
	escReq.Header.Set("X-Tenant-ID", "t1")
	escRec := httptest.NewRecorder()
	handler.ServeHTTP(escRec, escReq)
	if escRec.Code != http.StatusAccepted {
		t.Fatalf("escalation status %d", escRec.Code)
	}
	groupsAfter, _ := s.Persistence.ListGroups(context.Background(), "t1")
	if groupsAfter[0].RawEvents != 4 {
		t.Fatalf("expected raw_event_count=4 after escalation emit, got %d", groupsAfter[0].RawEvents)
	}

	// Fetch single group by ID
	oneReq := httptest.NewRequest(http.MethodGet, "/v1/groups/"+groups[0].GroupID, nil)
	oneReq.Header.Set("X-Tenant-ID", "t1")
	oneRec := httptest.NewRecorder()
	handler.ServeHTTP(oneRec, oneReq)
	if oneRec.Code != http.StatusOK {
		t.Fatalf("GET /v1/groups/:id status %d", oneRec.Code)
	}
}

func TestServerMultiTenantIsolationAndAPIKeyAuth(t *testing.T) {
	s := NewServer()
	s.Gateway.Tenants = APIKeyTenant{Keys: map[string]string{
		"key-t1": "t1",
		"key-t2": "t2",
	}}
	s.Gateway.CIs = CIByNode{"db01": "db-orders"}
	handler := s.Routes()

	body, _ := json.Marshal([]Event{{SourceSys: "zabbix", Node: "db01", CheckName: "Down", Severity: SevCritical}})

	// Unauthenticated request fails closed with 401
	unauthRec := httptest.NewRecorder()
	handler.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(body)))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without API key, got %d", unauthRec.Code)
	}

	// Authenticated ingest as t1
	req := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer key-t1")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 with bearer key, got %d", rec.Code)
	}

	// t1 queries with mismatched ?tenant_id=t2 -> 403 Forbidden
	mismatchReq := httptest.NewRequest(http.MethodGet, "/v1/groups?tenant_id=t2", nil)
	mismatchReq.Header.Set("X-API-Key", "key-t1")
	mismatchRec := httptest.NewRecorder()
	handler.ServeHTTP(mismatchRec, mismatchReq)
	if mismatchRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on tenant_id query mismatch, got %d", mismatchRec.Code)
	}

	// Find t1's group ID
	groups, _ := s.Persistence.ListGroups(context.Background(), "t1")
	if len(groups) != 1 {
		t.Fatalf("expected 1 group for t1, got %d", len(groups))
	}

	// t2 tries to read t1's group by ID -> 403 Forbidden
	crossReq := httptest.NewRequest(http.MethodGet, "/v1/groups/"+groups[0].GroupID, nil)
	crossReq.Header.Set("X-API-Key", "key-t2")
	crossRec := httptest.NewRecorder()
	handler.ServeHTTP(crossRec, crossReq)
	if crossRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-tenant group lookup, got %d", crossRec.Code)
	}
}

func TestServerValidationAndReadiness(t *testing.T) {
	s := NewServer()
	handler := s.Routes()

	// Empty batch -> 400
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewBufferString("[]")))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty batch, got %d", rec.Code)
	}

	// Invalid severity -> 422
	badSev, _ := json.Marshal([]Event{{Node: "n1", CheckName: "c1", Severity: Severity("bogus")}})
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(badSev)))
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for invalid severity, got %d", rec.Code)
	}

	// Readiness failure -> 503
	s.ReadyCheck = func(context.Context) error { return errors.New("redis down") }
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when not ready, got %d", rec.Code)
	}
}
