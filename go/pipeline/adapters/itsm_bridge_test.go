package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"itom/go/pipeline"
)

func TestITSMBridgeCreateAndResolve(t *testing.T) {
	var createdTicket bool
	var resolvedTicket bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/auth/login":
			_ = json.NewEncoder(w).Encode(map[string]string{"accessToken": "test-itsm-jwt"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/tickets":
			if r.Header.Get("Authorization") != "Bearer test-itsm-jwt" {
				http.Error(w, "missing auth", http.StatusUnauthorized)
				return
			}
			var body map[string]interface{}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["channel"] != "monitoring" || body["type"] != "incident" {
				t.Fatalf("unexpected ticket payload: %+v", body)
			}
			createdTicket = true
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"id":      "tick-100",
				"number":  "INC-000100",
				"status":  "new",
				"version": 1,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/tickets/tick-100":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"id":      "tick-100",
				"number":  "INC-000100",
				"status":  "new",
				"version": 1,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/tickets/tick-100/transition":
			var body map[string]interface{}
			_ = json.NewDecoder(r.Body).Decode(&body)
			to, _ := body["to"].(string)
			if to == "resolved" {
				resolvedTicket = true
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"id":      "tick-100",
				"number":  "INC-000100",
				"status":  to,
				"version": 2,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bridge := NewITSMBridge(srv.URL, "admin@acme.com", "demo12345", "", 0.5, 2*time.Second)
	grp := &pipeline.Group{
		GroupID:      "g-itsm-1",
		TenantID:     "t1",
		Status:       "open",
		OpenedAt:     time.Now().UTC(),
		LastActivity: time.Now().UTC(),
		RawEvents:    3,
		RootCause:    &pipeline.RCACandidate{CIID: "db-orders", Score: 0.88},
		Alerts: map[string]*pipeline.Alert{
			"a1": {AlertID: "a1", CIID: "db-orders", CheckName: "pg_up", Severity: pipeline.SevCritical},
		},
	}

	if err := bridge.HandleGroup(context.Background(), grp); err != nil {
		t.Fatalf("HandleGroup open err=%v", err)
	}
	if !createdTicket {
		t.Fatalf("expected ITSM ticket creation")
	}
	ref, ok := bridge.TicketForGroup("g-itsm-1")
	if !ok || ref.TicketID != "tick-100" {
		t.Fatalf("expected linked ticket ref, got ok=%v ref=%+v", ok, ref)
	}

	grp.Status = "resolved"
	if err := bridge.HandleGroup(context.Background(), grp); err != nil {
		t.Fatalf("HandleGroup resolve err=%v", err)
	}
	if !resolvedTicket {
		t.Fatalf("expected ITSM ticket auto-resolution")
	}
}

func TestITSMBridgePersistentStoreAndTracePropagation(t *testing.T) {
	var createCalls int
	var gotTraceparent string
	var gotIdemKey string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/tickets":
			createCalls++
			gotTraceparent = r.Header.Get("traceparent")
			gotIdemKey = r.Header.Get("Idempotency-Key")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"id":      "tick-persist-1",
				"number":  "INC-000901",
				"status":  "new",
				"version": 1,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/tickets/tick-persist-1":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"id":      "tick-persist-1",
				"number":  "INC-000901",
				"status":  "in_progress",
				"version": 2,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/tickets/tick-persist-1/transition":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"id":      "tick-persist-1",
				"number":  "INC-000901",
				"status":  "resolved",
				"version": 3,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	sharedStore := NewMemoryITSMTicketStore()
	bridge1 := NewITSMBridge(srv.URL, "", "", "static-jwt", 0.5, 2*time.Second)
	bridge1.Store = sharedStore

	grp := &pipeline.Group{
		GroupID:   "g-persist-1",
		TenantID:  "t1",
		Status:    "open",
		RootCause: &pipeline.RCACandidate{CIID: "db-orders", Score: 0.9},
	}
	tp := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	if err := bridge1.HandleGroup(WithTraceparent(context.Background(), tp), grp); err != nil {
		t.Fatalf("bridge1 open err=%v", err)
	}
	if gotTraceparent != tp {
		t.Fatalf("expected traceparent %q, got %q", tp, gotTraceparent)
	}
	if gotIdemKey != "itom-group-g-persist-1-open" {
		t.Fatalf("unexpected Idempotency-Key %q", gotIdemKey)
	}

	// Simulate restart: new bridge instance sharing the same persistent store
	bridge2 := NewITSMBridge(srv.URL, "", "", "static-jwt", 0.5, 2*time.Second)
	bridge2.Store = sharedStore
	if err := bridge2.HandleGroup(context.Background(), grp); err != nil {
		t.Fatalf("bridge2 duplicate open err=%v", err)
	}
	if createCalls != 1 {
		t.Fatalf("expected 1 create call across restart, got %d", createCalls)
	}
	grp.Status = "resolved"
	if err := bridge2.HandleGroup(context.Background(), grp); err != nil {
		t.Fatalf("bridge2 resolve err=%v", err)
	}
	ref, ok := bridge2.TicketForGroup("g-persist-1")
	if !ok || ref.Status != "resolved" {
		t.Fatalf("expected resolved ref after restart, got ok=%v ref=%+v", ok, ref)
	}
}

func TestLokiLogCorrelator(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.RawQuery, "db-orders") {
			t.Fatalf("expected db-orders in query, got %s", r.URL.RawQuery)
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"data": map[string]interface{}{
				"result": []map[string]interface{}{
					{
						"stream": map[string]string{"service": "db-orders"},
						"values": [][]string{{"1700000000000000000", "FATAL: too many connections on db-orders"}},
					},
				},
			},
		})
	}))
	defer srv.Close()

	lc := NewLokiLogCorrelator(srv.URL, 2*time.Second)
	logs := lc.QueryErrorBurst(context.Background(), "t1", []string{"db-orders"}, time.Now().Add(-5*time.Minute), time.Now(), 10)
	if len(logs) != 1 || logs[0].Service != "db-orders" {
		t.Fatalf("unexpected correlated logs: %+v", logs)
	}
}
