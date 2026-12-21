// Package pipeline holds the alert pipeline core: ingestion, fingerprinting,
// deduplication and topology-aware correlation.
//
// This file provides HS256 & RS256 (OIDC JWKS) JWT verification and hybrid
// enterprise authentication resolvers.

package pipeline

import (
	"crypto"
	"crypto/hmac"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"
)

// JWTClaims represents verified identity claims extracted from a Bearer JWT.
type JWTClaims struct {
	Sub      string   `json:"sub"`
	TenantID string   `json:"tenant_id"`
	Tid      string   `json:"tid"`
	Roles    []string `json:"roles"`
	Scopes   []string `json:"scopes"`
	Scope    string   `json:"scope"`
	Exp      int64    `json:"exp"`
	Nbf      int64    `json:"nbf"`
	Iss      string   `json:"iss"`
}

// ResolvedIdentity carries the verified tenant, subject, and RBAC/ABAC claims.
type ResolvedIdentity struct {
	TenantID string
	Subject  string
	Roles    []string
	Scopes   []string
	ViaJWT   bool
}

// IsWeakSecret reports whether a signing or JWT secret is a well-known dev
// placeholder or shorter than 16 bytes (unsafe when REQUIRE_AUTH=true).
func IsWeakSecret(secret string) bool {
	s := strings.TrimSpace(secret)
	if len(s) < 16 {
		return true
	}
	lower := strings.ToLower(s)
	for _, weak := range []string{
		"dev-secret",
		"dev-secret-change-in-production",
		"itom-dev-signing-secret",
		"changeme",
		"secret",
		"password",
		"test-secret",
	} {
		if lower == weak {
			return true
		}
	}
	return false
}

// JWK represents an RSA JSON Web Key from an OIDC JWKS endpoint.
type JWK struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// JWKSProvider caches RSA public keys from a static JSON payload or OIDC JWKS URL.
type JWKSProvider struct {
	URL      string
	CacheTTL time.Duration

	mu        sync.RWMutex
	keys      map[string]*rsa.PublicKey
	fetchedAt time.Time
	client    *http.Client
}

func NewJWKSProvider(url string, staticJSON []byte, ttl time.Duration) (*JWKSProvider, error) {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	p := &JWKSProvider{
		URL:      url,
		CacheTTL: ttl,
		keys:     map[string]*rsa.PublicKey{},
		client:   &http.Client{Timeout: 5 * time.Second},
	}
	if len(staticJSON) > 0 {
		if err := p.LoadJSON(staticJSON); err != nil {
			return nil, err
		}
		p.fetchedAt = time.Now()
	}
	return p, nil
}

func (p *JWKSProvider) LoadJSON(raw []byte) error {
	var set struct {
		Keys []JWK `json:"keys"`
	}
	if err := json.Unmarshal(raw, &set); err != nil {
		return err
	}
	parsed := map[string]*rsa.PublicKey{}
	for _, k := range set.Keys {
		if k.Kty != "RSA" || k.N == "" || k.E == "" {
			continue
		}
		pub, err := parseRSAPublicJWK(k.N, k.E)
		if err == nil {
			parsed[k.Kid] = pub
		}
	}
	p.mu.Lock()
	p.keys = parsed
	p.fetchedAt = time.Now()
	p.mu.Unlock()
	return nil
}

func (p *JWKSProvider) GetKey(kid string) (*rsa.PublicKey, error) {
	p.mu.RLock()
	k, ok := p.keys[kid]
	stale := p.URL != "" && time.Since(p.fetchedAt) > p.CacheTTL
	p.mu.RUnlock()
	if ok && !stale {
		return k, nil
	}
	if p.URL != "" {
		resp, err := p.client.Get(p.URL)
		if err == nil {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var buf []byte
				buf = make([]byte, 0, 4096)
				tmp := make([]byte, 1024)
				for {
					n, rErr := resp.Body.Read(tmp)
					if n > 0 {
						buf = append(buf, tmp[:n]...)
					}
					if rErr != nil {
						break
					}
				}
				_ = p.LoadJSON(buf)
			}
		}
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if k, ok := p.keys[kid]; ok {
		return k, nil
	}
	if len(p.keys) == 1 && kid == "" {
		for _, only := range p.keys {
			return only, nil
		}
	}
	return nil, errors.New("jwk key not found")
}

func parseRSAPublicJWK(nB64, eB64 string) (*rsa.PublicKey, error) {
	nBytes, err := base64.RawURLEncoding.DecodeString(nB64)
	if err != nil {
		return nil, err
	}
	eBytes, err := base64.RawURLEncoding.DecodeString(eB64)
	if err != nil {
		return nil, err
	}
	n := new(big.Int).SetBytes(nBytes)
	e := int(new(big.Int).SetBytes(eBytes).Int64())
	if e <= 0 {
		return nil, errors.New("invalid rsa exponent")
	}
	return &rsa.PublicKey{N: n, E: e}, nil
}

// VerifyHS256JWT verifies a compact HS256 JWT and returns its claims.
func VerifyHS256JWT(token string, secret []byte, now time.Time) (*JWTClaims, error) {
	return verifyJWT(token, secret, nil, nil, now)
}

// VerifyRS256JWT verifies a compact RS256 JWT against a JWKSProvider.
func VerifyRS256JWT(token string, jwks *JWKSProvider, now time.Time) (*JWTClaims, error) {
	return verifyJWT(token, nil, nil, jwks, now)
}

func verifyJWT(token string, hmacSecret []byte, hmacByKid map[string][]byte, jwks *JWKSProvider, now time.Time) (*JWTClaims, error) {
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
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(hdrRaw, &hdr); err != nil {
		return nil, errors.New("invalid jwt header")
	}

	signingInput := parts[0] + "." + parts[1]
	gotSig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, errors.New("invalid jwt signature encoding")
	}

	switch hdr.Alg {
	case "HS256":
		key := hmacSecret
		if hdr.Kid != "" && len(hmacByKid) > 0 {
			if k, ok := hmacByKid[hdr.Kid]; ok {
				key = k
			} else if len(hmacSecret) == 0 {
				return nil, errors.New("hs256 key id not found")
			}
		} else if len(key) == 0 && len(hmacByKid) > 0 {
			// Try default/unnamed entry if present
			key = hmacByKid[""]
		}
		if len(key) == 0 {
			return nil, errors.New("hs256 not configured")
		}
		mac := hmac.New(sha256.New, key)
		mac.Write([]byte(signingInput))
		if !hmac.Equal(mac.Sum(nil), gotSig) {
			return nil, errors.New("invalid jwt signature")
		}
	case "RS256":
		if jwks == nil {
			return nil, errors.New("rs256 jwks not configured")
		}
		pub, err := jwks.GetKey(hdr.Kid)
		if err != nil {
			return nil, err
		}
		digest := sha256.Sum256([]byte(signingInput))
		if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], gotSig); err != nil {
			return nil, errors.New("invalid rs256 jwt signature")
		}
	default:
		return nil, errors.New("unsupported jwt alg")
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
	if len(claims.Scopes) == 0 && strings.TrimSpace(claims.Scope) != "" {
		claims.Scopes = strings.Fields(claims.Scope)
	}
	return &claims, nil
}

// EnterpriseTenantResolver supports RS256 OIDC JWKS, HS256 JWTs (with optional kid
// rotation), API keys, and dev fallback when RequireAuth is false.
type EnterpriseTenantResolver struct {
	JWTSecret       []byte
	JWTSecretsByKid map[string][]byte
	JWKS            *JWKSProvider
	APIKeys         map[string]string
	RequireAuth     bool
	DefaultTenant   string
	Now             func() time.Time
}

func (e EnterpriseTenantResolver) Resolve(r *http.Request) (string, error) {
	id, err := e.ResolveIdentity(r)
	if err != nil {
		return "", err
	}
	return id.TenantID, nil
}

// ResolveIdentity authenticates the request and returns tenant + RBAC/ABAC claims.
func (e EnterpriseTenantResolver) ResolveIdentity(r *http.Request) (ResolvedIdentity, error) {
	nowFn := e.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if (len(e.JWTSecret) > 0 || len(e.JWTSecretsByKid) > 0 || e.JWKS != nil) && len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		tok := strings.TrimSpace(auth[7:])
		if strings.Count(tok, ".") == 2 {
			claims, err := verifyJWT(tok, e.JWTSecret, e.JWTSecretsByKid, e.JWKS, nowFn())
			if err != nil {
				return ResolvedIdentity{}, err
			}
			return ResolvedIdentity{
				TenantID: claims.TenantID,
				Subject:  claims.Sub,
				Roles:    claims.Roles,
				Scopes:   claims.Scopes,
				ViaJWT:   true,
			}, nil
		}
	}
	if len(e.APIKeys) > 0 || e.RequireAuth {
		t, err := APIKeyTenant{Keys: e.APIKeys}.Resolve(r)
		if err != nil {
			return ResolvedIdentity{}, err
		}
		return ResolvedIdentity{TenantID: t, Subject: "api-key"}, nil
	}
	if t := strings.TrimSpace(r.Header.Get("X-Tenant-ID")); t != "" {
		return ResolvedIdentity{TenantID: t, Subject: "dev"}, nil
	}
	if t := strings.TrimSpace(r.URL.Query().Get("tenant_id")); t != "" && r.Method == http.MethodGet {
		return ResolvedIdentity{TenantID: t, Subject: "dev"}, nil
	}
	if e.DefaultTenant != "" {
		return ResolvedIdentity{TenantID: e.DefaultTenant, Subject: "dev"}, nil
	}
	return ResolvedIdentity{}, errors.New("missing tenant identity")
}

// HasPermission validates granular scopes/roles on JWT-authenticated requests.
// Admin roles (admin, tenant_admin, sre_lead, change_manager) or wildcard
// scopes (itom:*, *) satisfy all permissions; non-JWT API-key / dev requests
// remain permitted unless scoped explicitly via JWT claims.
func HasPermission(id ResolvedIdentity, perm string) bool {
	if !id.ViaJWT {
		return true
	}
	for _, r := range id.Roles {
		switch strings.ToLower(strings.TrimSpace(r)) {
		case "admin", "tenant_admin", "sre_lead", "itom_admin":
			return true
		case "operator", "tier2_specialist", "change_manager":
			if perm != "audit:admin" {
				return true
			}
		}
	}
	for _, s := range id.Scopes {
		sc := strings.TrimSpace(s)
		if sc == "*" || sc == "itom:*" || sc == perm {
			return true
		}
	}
	return false
}

var _ TenantResolver = EnterpriseTenantResolver{}
