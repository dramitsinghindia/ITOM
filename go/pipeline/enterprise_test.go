package pipeline

import (
	"bytes"
	"context"
	"crypto"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func signTestJWT(t *testing.T, claims JWTClaims, secret []byte) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT"})
	pay, _ := json.Marshal(claims)
	input := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(pay)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(input))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return input + "." + sig
}

func TestEnterpriseJWTAuthAndPrometheusMetrics(t *testing.T) {
	secret := []byte("super-secret-jwt-key")
	s := NewServer()
	s.Gateway.Tenants = EnterpriseTenantResolver{
		JWTSecret:   secret,
		RequireAuth: true,
	}
	handler := s.Routes()

	tok := signTestJWT(t, JWTClaims{
		Sub:      "user-1",
		TenantID: "acme",
		Roles:    []string{"runbook:execute"},
		Exp:      time.Now().Add(time.Hour).Unix(),
	}, secret)

	body, _ := json.Marshal([]Event{{SourceSys: "prometheus", Node: "unknown-node", CheckName: "HighCPU", Severity: SevMajor}})
	req := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 with valid JWT, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-Trace-ID") == "" {
		t.Fatal("expected X-Trace-ID response header")
	}

	// Prometheus /metrics
	mRec := httptest.NewRecorder()
	handler.ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if mRec.Code != http.StatusOK {
		t.Fatalf("expected 200 /metrics, got %d", mRec.Code)
	}
	prom := mRec.Body.String()
	if !strings.Contains(prom, "itom_events_ingested_total 1") || !strings.Contains(prom, "itom_unbound_alerts_total 1") {
		t.Fatalf("unexpected prometheus output:\n%s", prom)
	}
}

func TestMultiSourceIngestAdaptersAndUnboundBind(t *testing.T) {
	s := NewServer()
	s.Correlator.Topo = MemTopo{"app-cart": {"db-orders"}}
	handler := s.Routes()

	// Alertmanager webhook
	amPayload := `{"alerts":[{"status":"firing","labels":{"alertname":"DBDown","severity":"critical","node":"mystery-db-node"},"annotations":{"summary":"db down"}}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/ingest/alertmanager", strings.NewReader(amPayload))
	req.Header.Set("X-Tenant-ID", "t1")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("alertmanager ingest got %d: %s", rec.Code, rec.Body.String())
	}

	// Datadog webhook
	ddPayload := `{"title":"HighLatency","alert_status":"Triggered","priority":"P2","hostname":"app-cart","ci_id":"app-cart","tags":["env:prod"]}`
	ddReq := httptest.NewRequest(http.MethodPost, "/v1/ingest/datadog", strings.NewReader(ddPayload))
	ddReq.Header.Set("X-Tenant-ID", "t1")
	ddRec := httptest.NewRecorder()
	handler.ServeHTTP(ddRec, ddReq)
	if ddRec.Code != http.StatusAccepted {
		t.Fatalf("datadog ingest got %d", ddRec.Code)
	}

	// CloudWatch webhook (OK -> clear)
	cwPayload := `{"AlarmName":"HighCPU","NewStateValue":"ALARM","NewStateReason":"Threshold Crossed","Trigger":{"MetricName":"CPUUtilization","Namespace":"AWS/RDS","Dimensions":[{"name":"ci_id","value":"db-orders"}]}}`
	cwReq := httptest.NewRequest(http.MethodPost, "/v1/ingest/cloudwatch", strings.NewReader(cwPayload))
	cwReq.Header.Set("X-Tenant-ID", "t1")
	cwRec := httptest.NewRecorder()
	handler.ServeHTTP(cwRec, cwReq)
	if cwRec.Code != http.StatusAccepted {
		t.Fatalf("cloudwatch ingest got %d", cwRec.Code)
	}

	// Check unbound alert exists for mystery-db-node and bind it to db-orders
	ubReq := httptest.NewRequest(http.MethodGet, "/v1/unbound-alerts", nil)
	ubReq.Header.Set("X-Tenant-ID", "t1")
	ubRec := httptest.NewRecorder()
	handler.ServeHTTP(ubRec, ubReq)
	var unbound []*Alert
	_ = json.Unmarshal(ubRec.Body.Bytes(), &unbound)
	if len(unbound) != 1 || unbound[0].Node != "mystery-db-node" {
		t.Fatalf("expected 1 unbound alert, got %+v", unbound)
	}

	bindReq := httptest.NewRequest(http.MethodPost, "/v1/unbound-alerts/"+unbound[0].AlertID+"/bind", strings.NewReader(`{"ci_id":"db-orders"}`))
	bindReq.Header.Set("X-Tenant-ID", "t1")
	bindRec := httptest.NewRecorder()
	handler.ServeHTTP(bindRec, bindReq)
	if bindRec.Code != http.StatusOK {
		t.Fatalf("bind got %d: %s", bindRec.Code, bindRec.Body.String())
	}
	if _, ok := s.CIStore.Resolve(context.Background(), "t1", "mystery-db-node", nil); !ok {
		t.Fatal("expected mystery-db-node to be bound in CIStore")
	}
}

func TestMaintenanceAPIAndFilePersistenceAndRCAFeedback(t *testing.T) {
	snapPath := filepath.Join(t.TempDir(), "itom-state.json")
	fp, err := NewFileBackedPersistence(snapPath)
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer()
	s.Persistence = fp
	s.CIStore.Bind("t1", "db01", "db-orders")
	handler := s.Routes()

	// Create maintenance window for db-orders
	mwReq := httptest.NewRequest(http.MethodPost, "/v1/maintenance", strings.NewReader(`{"ci_id":"db-orders","reason":"planned patching"}`))
	mwReq.Header.Set("X-Tenant-ID", "t1")
	mwRec := httptest.NewRecorder()
	handler.ServeHTTP(mwRec, mwReq)
	if mwRec.Code != http.StatusCreated {
		t.Fatalf("create maintenance got %d", mwRec.Code)
	}

	// Alert on db-orders during window should be suppressed
	evBody, _ := json.Marshal([]Event{{SourceSys: "zabbix", Node: "db01", CheckName: "Down", Severity: SevCritical}})
	evReq := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(evBody))
	evReq.Header.Set("X-Tenant-ID", "t1")
	evRec := httptest.NewRecorder()
	handler.ServeHTTP(evRec, evReq)
	if evRec.Code != http.StatusAccepted {
		t.Fatalf("event ingest got %d", evRec.Code)
	}
	if s.Metrics.AlertsSuppressed.Load() != 1 {
		t.Fatalf("expected 1 suppressed alert, got %d", s.Metrics.AlertsSuppressed.Load())
	}

	// Unsuppressed node creates group + RCA feedback persists to file
	s.CIStore.Bind("t1", "web01", "app-cart")
	evBody2, _ := json.Marshal([]Event{{SourceSys: "prometheus", Node: "web01", CheckName: "Errors", Severity: SevMajor}})
	evReq2 := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(evBody2))
	evReq2.Header.Set("X-Tenant-ID", "t1")
	handler.ServeHTTP(httptest.NewRecorder(), evReq2)

	groups, _ := s.Persistence.ListGroups(context.Background(), "t1")
	if len(groups) != 1 {
		t.Fatalf("expected 1 persisted group, got %d", len(groups))
	}

	fbReq := httptest.NewRequest(http.MethodPost, "/v1/groups/"+groups[0].GroupID+"/rca-feedback", strings.NewReader(`{"actual_ci":"app-cart","accurate":true,"actor":"sre1"}`))
	fbReq.Header.Set("X-Tenant-ID", "t1")
	fbRec := httptest.NewRecorder()
	handler.ServeHTTP(fbRec, fbReq)
	if fbRec.Code != http.StatusCreated {
		t.Fatalf("rca feedback got %d", fbRec.Code)
	}

	// Reload snapshot into a fresh FileBackedPersistence
	fp2, err := NewFileBackedPersistence(snapPath)
	if err != nil {
		t.Fatal(err)
	}
	reloaded, _ := fp2.ListGroups(context.Background(), "t1")
	if len(reloaded) != 1 || reloaded[0].GroupID != groups[0].GroupID {
		t.Fatalf("expected reloaded group from disk snapshot, got %+v", reloaded)
	}
}

func TestRS256JWKSAndRateLimiterAndRedaction(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	eBytes := big.NewInt(int64(priv.PublicKey.E)).Bytes()
	jwksJSON, _ := json.Marshal(map[string]interface{}{
		"keys": []JWK{{
			Kty: "RSA",
			Kid: "k1",
			Alg: "RS256",
			N:   base64.RawURLEncoding.EncodeToString(priv.PublicKey.N.Bytes()),
			E:   base64.RawURLEncoding.EncodeToString(eBytes),
		}},
	})
	jwks, err := NewJWKSProvider("", jwksJSON, time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	hdr, _ := json.Marshal(map[string]string{"alg": "RS256", "kid": "k1", "typ": "JWT"})
	pay, _ := json.Marshal(JWTClaims{Sub: "oidc-user", TenantID: "t-oidc", Exp: time.Now().Add(time.Hour).Unix()})
	input := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(pay)
	sum := sha256.Sum256([]byte(input))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatal(err)
	}
	rsTok := input + "." + base64.RawURLEncoding.EncodeToString(sig)

	s := NewServer()
	s.Gateway.Tenants = EnterpriseTenantResolver{JWKS: jwks, RequireAuth: true}
	s.Gateway.RateLimiter = NewTenantRateLimiter(0.001, 1) // burst 1 -> 2nd request 429
	handler := s.Routes()

	evBody, _ := json.Marshal([]Event{{
		SourceSys: "prometheus",
		Node:      "db01",
		CheckName: "LeakCheck",
		Severity:  SevMajor,
		Summary:   "token=supersecret123 user@example.com failed with Bearer abcdefghij12345",
		Labels:    map[string]string{"api_key": "raw-key", "env": "prod"},
	}})

	req1 := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(evBody))
	req1.Header.Set("Authorization", "Bearer "+rsTok)
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("expected 202 with RS256 JWKS JWT, got %d: %s", rec1.Code, rec1.Body.String())
	}

	// Verify PII & secret redaction happened before publishing to TopicNormalized
	var norm Event
	_ = json.Unmarshal(s.Producer.Messages(TopicNormalized)[0], &norm)
	if strings.Contains(norm.Summary, "supersecret123") || strings.Contains(norm.Summary, "user@example.com") || strings.Contains(norm.Summary, "abcdefghij12345") {
		t.Fatalf("expected secrets/PII redacted in summary, got %q", norm.Summary)
	}
	if norm.Labels["api_key"] != "[REDACTED]" {
		t.Fatalf("expected api_key label redacted, got %q", norm.Labels["api_key"])
	}

	// Second request exceeds burst=1 -> 429 Too Many Requests
	req2 := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(evBody))
	req2.Header.Set("Authorization", "Bearer "+rsTok)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusTooManyRequests || rec2.Header().Get("Retry-After") == "" {
		t.Fatalf("expected 429 with Retry-After, got %d", rec2.Code)
	}
}

func TestDynamicTopologyEndpoint(t *testing.T) {
	s := NewServer()
	handler := s.Routes()

	topoBody := `{"cis":[{"node":"billing-web-01","ci_id":"svc-billing"},{"node":"billing-db-01","ci_id":"db-billing"}],"edges":{"svc-billing":["db-billing"]}}`
	req := httptest.NewRequest(http.MethodPost, "/v1/topology", strings.NewReader(topoBody))
	req.Header.Set("X-Tenant-ID", "t1")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/topology got %d: %s", rec.Code, rec.Body.String())
	}

	evBody, _ := json.Marshal([]Event{
		{SourceSys: "prometheus", Node: "billing-web-01", CheckName: "Latency", EventClass: "latency", Severity: SevMajor, ObservedAt: t0.Add(5 * time.Second)},
		{SourceSys: "zabbix", Node: "billing-db-01", CheckName: "Down", EventClass: "availability", Severity: SevCritical, ObservedAt: t0},
	})
	evReq := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(evBody))
	evReq.Header.Set("X-Tenant-ID", "t1")
	evRec := httptest.NewRecorder()
	handler.ServeHTTP(evRec, evReq)
	if evRec.Code != http.StatusAccepted {
		t.Fatalf("events got %d", evRec.Code)
	}

	groups, _ := s.Persistence.ListGroups(context.Background(), "t1")
	if len(groups) != 1 || groups[0].RootCause == nil || groups[0].RootCause.CIID != "db-billing" {
		t.Fatalf("expected dynamic topology correlation to identify db-billing, got %+v", groups)
	}
}
