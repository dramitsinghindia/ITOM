// Package pipeline holds the alert pipeline core: ingestion, fingerprinting,
// deduplication and topology-aware correlation.
//
// This file provides an in-memory persistence layer for alert groups, runbook
// runs, and audit entries. It is intended for local demos and tests; swap in
// a real database (Postgres, Redis, etc.) for production.

package pipeline

import (
	"context"
	"sync"
	"time"
)

// StoredGroup is a persisted view of a correlation group.
type StoredGroup struct {
	GroupID      string            `json:"group_id"`
	TenantID     string            `json:"tenant_id"`
	OpenedAt     time.Time         `json:"opened_at"`
	LastActivity time.Time         `json:"last_activity_at"`
	AlertCount   int               `json:"alert_count"`
	RawEvents    int64             `json:"raw_event_count"`
	RootCause    *RCACandidate     `json:"root_cause,omitempty"`
	Candidates   []RCACandidate    `json:"rca_candidates"`
	Alerts       map[string]*Alert `json:"alerts"` // by fingerprint
}

// StoredRun is a persisted view of an orchestrator run.
type StoredRun struct {
	RunID        string   `json:"run_id"`
	TenantID     string   `json:"tenant_id"`
	RunbookID    string   `json:"runbook_id"`
	TargetCI     string   `json:"target_ci"`
	State        string   `json:"state"`
	ApprovedBy   string   `json:"approved_by,omitempty"`
	Reason       string   `json:"reason,omitempty"`
	CompletedSteps []string `json:"completed_steps"`
	RolledBackSteps []string `json:"rolled_back_steps"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// StoredAuditEntry is a persisted audit log entry.
type StoredAuditEntry struct {
	At       int                    `json:"at"`
	TenantID string                 `json:"tenant_id"`
	RunID    string                 `json:"run_id"`
	Actor    string                 `json:"actor"`
	Event    string                 `json:"event"`
	Detail   map[string]interface{} `json:"detail,omitempty"`
}

// MemPersistence is an in-memory implementation of alert group, run, and audit
// persistence. All methods are safe for concurrent use.
type MemPersistence struct {
	mu      sync.RWMutex
	groups  map[string]*StoredGroup // groupID -> group
	runs    map[string]*StoredRun   // runID -> run
	audit   []*StoredAuditEntry
	byTenant map[string][]string // tenantID -> groupIDs
	byTenantRun map[string][]string // tenantID -> runIDs
}

func NewMemPersistence() *MemPersistence {
	return &MemPersistence{
		groups:     map[string]*StoredGroup{},
		runs:       map[string]*StoredRun{},
		audit:      []*StoredAuditEntry{},
		byTenant:   map[string][]string{},
		byTenantRun: map[string][]string{},
	}
}

// StoreGroup upserts a correlation group.
func (p *MemPersistence) StoreGroup(ctx context.Context, g *Group) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	sg := &StoredGroup{
		GroupID:      g.GroupID,
		TenantID:     g.TenantID,
		OpenedAt:     g.OpenedAt,
		LastActivity: g.LastActivity,
		AlertCount:   len(g.Alerts),
		RawEvents:    g.RawEvents,
		RootCause:    g.RootCause,
		Candidates:   g.Candidates,
		Alerts:       map[string]*Alert{},
	}
	for fp, a := range g.Alerts {
		cp := *a
		sg.Alerts[fp] = &cp
	}
	p.groups[g.GroupID] = sg
	p.byTenant[g.TenantID] = appendUnique(p.byTenant[g.TenantID], g.GroupID)
	return nil
}

// GetGroup returns a stored group by ID.
func (p *MemPersistence) GetGroup(ctx context.Context, groupID string) (*StoredGroup, bool, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	g, ok := p.groups[groupID]
	if !ok {
		return nil, false, nil
	}
	cp := *g
	alerts := map[string]*Alert{}
	for fp, a := range g.Alerts {
		c := *a
		alerts[fp] = &c
	}
	cp.Alerts = alerts
	return &cp, true, nil
}

// ListGroups returns all stored groups for a tenant.
func (p *MemPersistence) ListGroups(ctx context.Context, tenantID string) ([]*StoredGroup, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []*StoredGroup
	for _, id := range p.byTenant[tenantID] {
		g, ok := p.groups[id]
		if !ok {
			continue
		}
		cp := *g
		alerts := map[string]*Alert{}
		for fp, a := range g.Alerts {
			c := *a
			alerts[fp] = &c
		}
		cp.Alerts = alerts
		out = append(out, &cp)
	}
	return out, nil
}

// StoreRun upserts a run record.
func (p *MemPersistence) StoreRun(ctx context.Context, run *StoredRun) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.runs[run.RunID] = run
	p.byTenantRun[run.TenantID] = appendUnique(p.byTenantRun[run.TenantID], run.RunID)
	return nil
}

// GetRun returns a stored run by ID.
func (p *MemPersistence) GetRun(ctx context.Context, runID string) (*StoredRun, bool, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	r, ok := p.runs[runID]
	if !ok {
		return nil, false, nil
	}
	cp := *r
	return &cp, true, nil
}

// ListRuns returns all stored runs for a tenant.
func (p *MemPersistence) ListRuns(ctx context.Context, tenantID string) ([]*StoredRun, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []*StoredRun
	for _, id := range p.byTenantRun[tenantID] {
		r, ok := p.runs[id]
		if !ok {
			continue
		}
		cp := *r
		out = append(out, &cp)
	}
	return out, nil
}

// AppendAudit appends an audit entry.
func (p *MemPersistence) AppendAudit(ctx context.Context, entry *StoredAuditEntry) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.audit = append(p.audit, entry)
	return nil
}

// ListAudit returns audit entries, optionally filtered by run ID and tenant.
func (p *MemPersistence) ListAudit(ctx context.Context, tenantID, runID string, limit int) ([]*StoredAuditEntry, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []*StoredAuditEntry
	count := 0
	for i := len(p.audit) - 1; i >= 0; i-- {
		e := p.audit[i]
		if tenantID != "" && e.TenantID != tenantID {
			continue
		}
		if runID != "" && e.RunID != runID {
			continue
		}
		cp := *e
		out = append(out, &cp)
		count++
		if limit > 0 && count >= limit {
			break
		}
	}
	// Reverse to chronological order
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, nil
}

// GroupsCount returns the total number of stored groups.
func (p *MemPersistence) GroupsCount(ctx context.Context) int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.groups)
}

// RunsCount returns the total number of stored runs.
func (p *MemPersistence) RunsCount(ctx context.Context) int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.runs)
}

func appendUnique(slice []string, item string) []string {
	for _, s := range slice {
		if s == item {
			return slice
		}
	}
	return append(slice, item)
}
