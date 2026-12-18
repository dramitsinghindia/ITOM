// Package pipeline holds the alert pipeline core: ingestion, fingerprinting,
// deduplication and topology-aware correlation.
//
// This file provides JWT (HS256) and hybrid enterprise authentication resolvers.

package pipeline

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
)

// JWTClaims represents verified identity claims extracted from a Bearer JWT.
type JWTClaims struct {
	Sub      string   `json:"sub"`
	TenantID string   `json:"tenant_id"`
	Tid      string   `json:"tid"`
	Roles    []string `json:"roles"`
	Exp      int64    `json:"exp"`
	Nbf      int64    `json:"nbf"`
	Iss      string   `json:"iss"`
}

// VerifyHS256JWT verifies a compact HS256 JWT and returns its claims.
func VerifyHS256JWT(token string, secret []byte, now time.Time) (*JWTClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, errors.New("malformed jwt")
	}
	hdrRaw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, errors.New("invalid jwt header")
	}
	var hdr struct {
		Alg string `json:"alg"`
	}
	if err := json.Unmarshal(hdrRaw, &hdr); err != nil || hdr.Alg != "HS256" {
		return nil, errors.New("unsupported jwt alg")
	}

	signingInput := parts[0] + "." + parts[1]
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(signingInput))
	expectedSig := mac.Sum(nil)
	gotSig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || !hmac.Equal(expectedSig, gotSig) {
		return nil, errors.New("invalid jwt signature")
	}

	payloadRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, errors.New("invalid jwt payload")
	}
	var claims JWTClaims
	if err := json.Unmarshal(payloadRaw, &claims); err != nil {
		return nil, errors.New("invalid jwt claims")
	}
	unix := now.Unix()
	if claims.Exp > 0 && unix >= claims.Exp {
		return nil, errors.New("jwt expired")
	}
	if claims.Nbf > 0 && unix < claims.Nbf {
		return nil, errors.New("jwt not yet valid")
	}
	if claims.TenantID == "" {
		claims.TenantID = claims.Tid
	}
	if claims.TenantID == "" {
		return nil, errors.New("jwt missing tenant_id claim")
	}
	return &claims, nil
}

// EnterpriseTenantResolver supports JWT Bearer tokens, API keys, and optional
// dev fallback when RequireAuth is false.
type EnterpriseTenantResolver struct {
	JWTSecret     []byte
	APIKeys       map[string]string
	RequireAuth   bool
	DefaultTenant string
	Now           func() time.Time
}

func (e EnterpriseTenantResolver) Resolve(r *http.Request) (string, error) {
	nowFn := e.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(e.JWTSecret) > 0 && len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		tok := strings.TrimSpace(auth[7:])
		if strings.Count(tok, ".") == 2 {
			claims, err := VerifyHS256JWT(tok, e.JWTSecret, nowFn())
			if err != nil {
				return "", err
			}
			return claims.TenantID, nil
		}
	}
	if len(e.APIKeys) > 0 || e.RequireAuth {
		return APIKeyTenant{Keys: e.APIKeys}.Resolve(r)
	}
	if t := strings.TrimSpace(r.Header.Get("X-Tenant-ID")); t != "" {
		return t, nil
	}
	if t := strings.TrimSpace(r.URL.Query().Get("tenant_id")); t != "" && r.Method == http.MethodGet {
		return t, nil
	}
	if e.DefaultTenant != "" {
		return e.DefaultTenant, nil
	}
	return "", errors.New("missing tenant identity")
}

var _ TenantResolver = EnterpriseTenantResolver{}
