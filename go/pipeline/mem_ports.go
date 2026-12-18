// Package pipeline holds the alert pipeline core: ingestion, fingerprinting,
// deduplication and topology-aware correlation.
//
// This file provides in-memory implementations of the pipeline ports so the
// alert pipeline can run end-to-end without Kafka, Redis, or a graph store.
// Intended for local demos and tests; swap in real backends for production.

package pipeline

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"
)

// ---------- Producer ----------

// MemProducer is an in-memory Kafka producer. Messages are keyed by topic and
// appended in order, mirroring Kafka's per-partition ordering guarantee.
type MemProducer struct {
	mu   sync.RWMutex
	msgs map[string][][]byte
}

func NewMemProducer() *MemProducer {
	return &MemProducer{msgs: map[string][][]byte{}}
}

func (m *MemProducer) Produce(_ context.Context, topic, _ string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.msgs[topic] = append(m.msgs[topic], append([]byte(nil), value...))
	return nil
}

// Messages returns a copy of all messages published to a topic.
func (m *MemProducer) Messages(topic string) [][]byte {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([][]byte, len(m.msgs[topic]))
	for i, v := range m.msgs[topic] {
		out[i] = append([]byte(nil), v...)
	}
	return out
}

// ---------- TenantResolver ----------

// FixedTenant resolves every request to a single tenant ID, ignoring the
// request identity. Useful for single-tenant demos.
type FixedTenant string

func (f FixedTenant) Resolve(_ *http.Request) (string, error) {
	return string(f), nil
}

// HeaderTenant resolves the tenant from a request header (e.g. X-Tenant-ID).
// In production this should only be trusted behind an authenticating proxy/mTLS.
type HeaderTenant struct {
	Header string
}

func (h HeaderTenant) Resolve(r *http.Request) (string, error) {
	t := strings.TrimSpace(r.Header.Get(h.Header))
	if t == "" {
		return "", errors.New("missing tenant header")
	}
	return t, nil
}

// APIKeyTenant maps verified API keys (via X-API-Key or Authorization: Bearer)
// to tenant IDs using constant-time comparison. Fails closed when missing or invalid.
type APIKeyTenant struct {
	Keys map[string]string // apiKey -> tenantID
}

func (a APIKeyTenant) Resolve(r *http.Request) (string, error) {
	token := strings.TrimSpace(r.Header.Get("X-API-Key"))
	if token == "" {
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
			token = strings.TrimSpace(auth[7:])
		}
	}
	if token == "" {
		return "", errors.New("missing credentials")
	}
	var matchedTenant string
	matched := false
	for k, tenant := range a.Keys {
		if subtle.ConstantTimeCompare([]byte(token), []byte(k)) == 1 {
			matchedTenant = tenant
			matched = true
		}
	}
	if !matched || matchedTenant == "" {
		return "", errors.New("invalid credentials")
	}
	return matchedTenant, nil
}

// DevTenantResolver supports API key authentication when configured, and
// otherwise resolves X-Tenant-ID header (falling back to DefaultTenant if non-empty).
type DevTenantResolver struct {
	APIKeys       map[string]string
	RequireAuth   bool
	DefaultTenant string
}

func (d DevTenantResolver) Resolve(r *http.Request) (string, error) {
	if len(d.APIKeys) > 0 || d.RequireAuth {
		return APIKeyTenant{Keys: d.APIKeys}.Resolve(r)
	}
	if t := strings.TrimSpace(r.Header.Get("X-Tenant-ID")); t != "" {
		return t, nil
	}
	if t := strings.TrimSpace(r.URL.Query().Get("tenant_id")); t != "" && r.Method == http.MethodGet {
		return t, nil
	}
	if d.DefaultTenant != "" {
		return d.DefaultTenant, nil
	}
	return "", errors.New("missing tenant identity")
}

// ---------- CIResolver ----------

// CIByNode maps a reported node name to a CI id. Multiple nodes can map to
// the same CI; unknown nodes return ok=false.
type CIByNode map[string]string

func (c CIByNode) Resolve(_ context.Context, _ string, node string, _ map[string]string) (string, bool) {
	ci, ok := c[node]
	return ci, ok
}

// DynamicCIStore is a concurrency-safe CIResolver that supports runtime node->CI bindings.
type DynamicCIStore struct {
	mu    sync.RWMutex
	nodes map[string]string // tenant|node -> ciID (and fallback bare node -> ciID)
}

func NewDynamicCIStore(initial map[string]string) *DynamicCIStore {
	cp := make(map[string]string, len(initial))
	for k, v := range initial {
		cp[k] = v
	}
	return &DynamicCIStore{nodes: cp}
}

func (d *DynamicCIStore) Resolve(_ context.Context, tenantID, node string, _ map[string]string) (string, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if ci, ok := d.nodes[tenantID+"|"+node]; ok {
		return ci, true
	}
	ci, ok := d.nodes[node]
	return ci, ok
}

func (d *DynamicCIStore) Bind(tenantID, node, ciID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if tenantID != "" {
		d.nodes[tenantID+"|"+node] = ciID
	} else {
		d.nodes[node] = ciID
	}
}

func (d *DynamicCIStore) Snapshot() map[string]string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	cp := make(map[string]string, len(d.nodes))
	for k, v := range d.nodes {
		cp[k] = v
	}
	return cp
}

// ---------- MaintenanceChecker ----------

// MaintenanceWindows holds active maintenance windows keyed by CI id.
type MaintenanceWindows map[string]string // ciID -> windowID

func (m MaintenanceWindows) ActiveWindow(_ context.Context, _ string, ciID string, _ time.Time) (string, bool) {
	id, ok := m[ciID]
	return id, ok
}

// MaintenanceWindowRecord represents a time-bounded tenant maintenance window.
type MaintenanceWindowRecord struct {
	WindowID string    `json:"window_id"`
	TenantID string    `json:"tenant_id"`
	CIID     string    `json:"ci_id"`
	Reason   string    `json:"reason,omitempty"`
	StartsAt time.Time `json:"starts_at"`
	EndsAt   time.Time `json:"ends_at"`
}

// DynamicMaintenance is a thread-safe MaintenanceChecker with time-bounded windows.
type DynamicMaintenance struct {
	mu      sync.RWMutex
	windows map[string]*MaintenanceWindowRecord // windowID -> record
}

func NewDynamicMaintenance() *DynamicMaintenance {
	return &DynamicMaintenance{windows: map[string]*MaintenanceWindowRecord{}}
}

func (d *DynamicMaintenance) Upsert(rec *MaintenanceWindowRecord) {
	d.mu.Lock()
	defer d.mu.Unlock()
	cp := *rec
	d.windows[rec.WindowID] = &cp
}

func (d *DynamicMaintenance) Delete(tenantID, windowID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	w, ok := d.windows[windowID]
	if !ok || (tenantID != "" && w.TenantID != tenantID) {
		return false
	}
	delete(d.windows, windowID)
	return true
}

func (d *DynamicMaintenance) List(tenantID string) []*MaintenanceWindowRecord {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := []*MaintenanceWindowRecord{}
	for _, w := range d.windows {
		if tenantID == "" || w.TenantID == tenantID {
			cp := *w
			out = append(out, &cp)
		}
	}
	return out
}

func (d *DynamicMaintenance) ActiveWindow(_ context.Context, tenantID, ciID string, at time.Time) (string, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	for _, w := range d.windows {
		if w.TenantID != tenantID || w.CIID != ciID {
			continue
		}
		if !at.Before(w.StartsAt) && !at.After(w.EndsAt) {
			return w.WindowID, true
		}
	}
	return "", false
}

// ---------- Topology ----------

// MemTopo is an in-memory dependency graph: ci -> direct dependency CIs.
// Dependencies returns the dependency closure up to maxHops, nearest first.
type MemTopo map[string][]string

func (m MemTopo) Dependencies(_ context.Context, _ string, ci string, maxHops int) (map[string]int, error) {
	out := map[string]int{}
	frontier := []string{ci}
	for hop := 1; hop <= maxHops && len(frontier) > 0; hop++ {
		var next []string
		for _, n := range frontier {
			for _, d := range m[n] {
				if _, seen := out[d]; !seen && d != ci {
					out[d] = hop
					next = append(next, d)
				}
			}
		}
		frontier = next
	}
	return out, nil
}

// DynamicTopo is a thread-safe Topology store supporting periodic CMDB sync.
type DynamicTopo struct {
	mu    sync.RWMutex
	edges map[string][]string
}

func NewDynamicTopo(initial map[string][]string) *DynamicTopo {
	cp := make(map[string][]string, len(initial))
	for k, v := range initial {
		cp[k] = append([]string(nil), v...)
	}
	return &DynamicTopo{edges: cp}
}

func (d *DynamicTopo) ReplaceAll(next map[string][]string) {
	cp := make(map[string][]string, len(next))
	for k, v := range next {
		cp[k] = append([]string(nil), v...)
	}
	d.mu.Lock()
	d.edges = cp
	d.mu.Unlock()
}

func (d *DynamicTopo) Merge(next map[string][]string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for k, deps := range next {
		d.edges[k] = append([]string(nil), deps...)
	}
}

func (d *DynamicTopo) Snapshot() map[string][]string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	cp := make(map[string][]string, len(d.edges))
	for k, v := range d.edges {
		cp[k] = append([]string(nil), v...)
	}
	return cp
}

func (d *DynamicTopo) Dependencies(ctx context.Context, tenantID, ci string, maxHops int) (map[string]int, error) {
	d.mu.RLock()
	snapshot := MemTopo(d.edges)
	d.mu.RUnlock()
	return snapshot.Dependencies(ctx, tenantID, ci, maxHops)
}

// ---------- ChangeLookup ----------

// RecentChanges records the most recent change time per CI.
type RecentChanges map[string]time.Time // ciID -> change time

func (r RecentChanges) RecentChange(_ context.Context, _ string, ciID string, since time.Time) bool {
	t, ok := r[ciID]
	return ok && !t.Before(since)
}

// ---------- DedupStore ----------

// MemStore holds one alert record per (tenant, fingerprint) key.
type MemStore struct {
	mu   sync.RWMutex
	recs map[string]*Alert
}

func NewMemStore() *MemStore {
	return &MemStore{recs: map[string]*Alert{}}
}

func dedupKey(tenantID, fingerprint string) string { return tenantID + "|" + fingerprint }

func (s *MemStore) Get(_ context.Context, tenantID, fingerprint string) (*Alert, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	a, ok := s.recs[dedupKey(tenantID, fingerprint)]
	if !ok {
		return nil, false, nil
	}
	cp := *a
	return &cp, true, nil
}

func (s *MemStore) Put(_ context.Context, a *Alert, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *a
	s.recs[dedupKey(a.TenantID, a.Fingerprint)] = &cp
	return nil
}

func (s *MemStore) Delete(_ context.Context, tenantID, fingerprint string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.recs, dedupKey(tenantID, fingerprint))
	return nil
}

// Alerts returns a copy of all stored alerts.
func (s *MemStore) Alerts() []*Alert {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Alert, 0, len(s.recs))
	for _, a := range s.recs {
		cp := *a
		out = append(out, &cp)
	}
	return out
}
