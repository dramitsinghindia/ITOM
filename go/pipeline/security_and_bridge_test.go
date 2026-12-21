package pipeline

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func signTestJWTWithKid(claims map[string]interface{}, secret []byte, kid string) string {
	hdrMap := map[string]string{"alg": "HS256", "typ": "JWT"}
	if kid != "" {
		hdrMap["kid"] = kid
	}
	hdrRaw, _ := json.Marshal(hdrMap)
	payRaw, _ := json.Marshal(claims)
	hB64 := base64.RawURLEncoding.EncodeToString(hdrRaw)
	pB64 := base64.RawURLEncoding.EncodeToString(payRaw)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(hB64 + "." + pB64))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return hB64 + "." + pB64 + "." + sig
}

func TestIsWeakSecretAndKeyRotation(t *testing.T) {
	if !IsWeakSecret("dev-secret") || !IsWeakSecret("short") {
		t.Fatalf("expected weak/short secrets to be flagged")
	}
	if IsWeakSecret("prod-strong-random-key-32-chars-ok") {
		t.Fatalf("expected strong secret to pass validation")
	}

	k1 := []byte("rotation-key-one-super-secret-01")
	k2 := []byte("rotation-key-two-super-secret-02")
	resolver := EnterpriseTenantResolver{
		JWTSecretsByKid: map[string][]byte{"k1": k1, "k2": k2},
		RequireAuth:     true,
	}

	tok2 := signTestJWTWithKid(map[string]interface{}{
		"sub":       "u1",
		"tenant_id": "t1",
		"scopes":    []string{"topology:read", "groups:read"},
		"exp":       time.Now().Add(time.Hour).Unix(),
	}, k2, "k2")

	req := httptest.NewRequest(http.MethodGet, "/v1/topology", nil)
	req.Header.Set("Authorization", "Bearer "+tok2)
	id, err := resolver.ResolveIdentity(req)
	if err != nil {
		t.Fatalf("expected kid=k2 JWT to resolve, got err=%v", err)
	}
	if id.TenantID != "t1" || !HasPermission(id, "topology:read") || HasPermission(id, "topology:write") {
		t.Fatalf("unexpected identity or permission result: %+v", id)
	}
}

func TestGranularScopesAndMetricsTokenOnServer(t *testing.T) {
	s := NewServer()
	k := []byte("enterprise-hmac-signing-key-32-bytes")
	s.MetricsToken = "scrape-secret-token"
	s.Gateway.Tenants = EnterpriseTenantResolver{
		JWTSecret:   k,
		RequireAuth: true,
	}
	h := s.Routes()

	// 1. /metrics rejects missing token and accepts valid Bearer token
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on /metrics without token, got %d", rec.Code)
	}
	reqMetrics := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	reqMetrics.Header.Set("Authorization", "Bearer scrape-secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqMetrics)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics with valid token, got %d", rec.Code)
	}

	// 2. Read-only scoped JWT cannot POST /v1/maintenance, while maintenance:write succeeds
	roTok := signTestJWTWithKid(map[string]interface{}{
		"sub":       "viewer",
		"tenant_id": "t1",
		"scopes":    []string{"maintenance:read"},
		"exp":       time.Now().Add(time.Hour).Unix(),
	}, k, "")
	reqDenied := httptest.NewRequest(http.MethodPost, "/v1/maintenance", bytes.NewBufferString(`{"ci_id":"db-1"}`))
	reqDenied.Header.Set("Authorization", "Bearer "+roTok)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqDenied)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for missing maintenance:write scope, got %d", rec.Code)
	}

	rwTok := signTestJWTWithKid(map[string]interface{}{
		"sub":       "ops",
		"tenant_id": "t1",
		"scopes":    []string{"maintenance:write", "groups:read"},
		"exp":       time.Now().Add(time.Hour).Unix(),
	}, k, "")
	reqAllow := httptest.NewRequest(http.MethodPost, "/v1/maintenance", bytes.NewBufferString(`{"ci_id":"db-1"}`))
	reqAllow.Header.Set("Authorization", "Bearer "+rwTok)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqAllow)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 for maintenance:write scope, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 3. Test PIR endpoint for a stored group
	now := time.Now().UTC()
	_ = s.Persistence.StoreGroup(context.Background(), &Group{
		GroupID:      "grp-pir-1",
		TenantID:     "t1",
		Status:       "open",
		OpenedAt:     now.Add(-5 * time.Minute),
		LastActivity: now,
		RawEvents:    12,
		RootCause:    &RCACandidate{CIID: "db-orders", Score: 0.91},
		Alerts: map[string]*Alert{
			"a1": {AlertID: "a1", CIID: "db-orders", CheckName: "pg_up", Severity: SevCritical},
		},
	})
	reqPIR := httptest.NewRequest(http.MethodGet, "/v1/groups/grp-pir-1/pir", nil)
	reqPIR.Header.Set("Authorization", "Bearer "+rwTok)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqPIR)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on PIR endpoint, got %d (%s)", rec.Code, rec.Body.String())
	}
	var pir map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &pir); err != nil {
		t.Fatalf("invalid PIR json: %v", err)
	}
	if pir["group_id"] != "grp-pir-1" {
		t.Fatalf("unexpected PIR group_id: %v", pir["group_id"])
	}
}

func TestAnomalyDetectorZScore(t *testing.T) {
	det := NewAnomalyDetector(5, 3.0)
	baseline := []float64{20.1, 19.9, 20.0, 20.2, 19.8, 20.0}
	for _, v := range baseline {
		r := det.Observe("t1", "db-orders", "cpu_pct", v)
		if r.IsAnomaly {
			t.Fatalf("unexpected anomaly during stable baseline sample %v: %+v", v, r)
		}
	}
	spike := det.Observe("t1", "db-orders", "cpu_pct", 98.5)
	if !spike.IsAnomaly || spike.ZScore < 10.0 {
		t.Fatalf("expected high-z anomaly on 98.5 spike, got %+v", spike)
	}
}
