package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"itom/go/pipeline"
)

func TestHeaderTenant(t *testing.T) {
	h := HeaderTenant{Header: "X-Tenant-ID"}
	req := httptest.NewRequest(http.MethodGet, "/v1/events", nil)
	if _, err := h.Resolve(req); err == nil {
		t.Fatal("expected error when header is missing")
	}
	req.Header.Set("X-Tenant-ID", "acme")
	got, err := h.Resolve(req)
	if err != nil || got != "acme" {
		t.Fatalf("got (%q, %v), want (acme, nil)", got, err)
	}
}

func TestRedisHashAlertRoundTrip(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 123456000, time.UTC)
	orig := &pipeline.Alert{
		AlertID:      "a1",
		TenantID:     "t1",
		Fingerprint:  "fp1",
		CIID:         "ci-db",
		CheckName:    "Down",
		EventClass:   "availability",
		Severity:     pipeline.SevCritical,
		State:        pipeline.StateOpen,
		FirstSeen:    now,
		LastSeen:     now.Add(5 * time.Second),
		EventCount:   42,
		SuppressedBy: "",
		Summary:      "db down",
	}
	fields := alertToHash(orig)
	asStrings := make(map[string]string, len(fields))
	for k, v := range fields {
		asStrings[k] = v.(string)
	}
	var decoded pipeline.Alert
	if err := hashToAlert(asStrings, &decoded); err != nil {
		t.Fatalf("hashToAlert error: %v", err)
	}
	if decoded.EventCount != 42 || decoded.CIID != "ci-db" || !decoded.FirstSeen.Equal(orig.FirstSeen) {
		t.Fatalf("roundtrip mismatch: %+v", decoded)
	}
}

func TestHTTPAdapters(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/cmdb":
			_ = json.NewEncoder(w).Encode(cmdbResponse{CIID: "ci-db", CIClass: "database"})
		case "/topo":
			_ = json.NewEncoder(w).Encode(topologyResponse{Dependencies: []depEntry{{CIID: "ci-host", Hop: 1}}})
		case "/maint":
			_ = json.NewEncoder(w).Encode(maintenanceResponse{Active: true, WindowID: "mw-9"})
		case "/changes":
			_ = json.NewEncoder(w).Encode(changeResponse{Changed: true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	ci, ok := NewCMDBCIResolver(srv.URL+"/cmdb", time.Second).Resolve(ctx, "t1", "db01", nil)
	if !ok || ci != "ci-db" {
		t.Fatalf("cmdb got (%q, %v)", ci, ok)
	}
	deps, err := NewTopologyService(srv.URL+"/topo", time.Second).Dependencies(ctx, "t1", "ci-db", 3)
	if err != nil || deps["ci-host"] != 1 {
		t.Fatalf("topo got (%v, %v)", deps, err)
	}
	win, active := NewMaintenanceChecker(srv.URL+"/maint", time.Second).ActiveWindow(ctx, "t1", "ci-db", time.Now())
	if !active || win != "mw-9" {
		t.Fatalf("maint got (%q, %v)", win, active)
	}
	if !NewChangeLookup(srv.URL+"/changes", time.Second).RecentChange(ctx, "t1", "ci-db", time.Now().Add(-time.Hour)) {
		t.Fatal("expected recent change true")
	}
}
