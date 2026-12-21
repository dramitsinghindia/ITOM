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
