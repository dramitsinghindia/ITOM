-- Enterprise PostgreSQL schema for ITOM Alert Pipeline, CMDB, Orchestrator & Audit

CREATE TABLE IF NOT EXISTS tenants (
    tenant_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    config JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS configuration_items (
    tenant_id TEXT NOT NULL REFERENCES tenants(tenant_id),
    ci_id TEXT NOT NULL,
    name TEXT NOT NULL,
    ci_class TEXT NOT NULL,
    environment TEXT NOT NULL DEFAULT 'prod',
    labels JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, ci_id)
);

CREATE TABLE IF NOT EXISTS ci_dependencies (
    tenant_id TEXT NOT NULL,
    edge_id TEXT NOT NULL,
    source_ci TEXT NOT NULL,
    target_ci TEXT NOT NULL,
    rel_type TEXT NOT NULL DEFAULT 'depends_on',
    PRIMARY KEY (tenant_id, edge_id)
);

CREATE TABLE IF NOT EXISTS maintenance_windows (
    window_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    ci_id TEXT NOT NULL,
    reason TEXT,
    starts_at TIMESTAMPTZ NOT NULL,
    ends_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS correlation_groups (
    group_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    opened_at TIMESTAMPTZ NOT NULL,
    last_activity_at TIMESTAMPTZ NOT NULL,
    alert_count INTEGER NOT NULL DEFAULT 0,
    raw_event_count BIGINT NOT NULL DEFAULT 0,
    root_cause JSONB,
    rca_candidates JSONB NOT NULL DEFAULT '[]'::jsonb,
    alerts JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS idx_groups_tenant_status ON correlation_groups(tenant_id, status);

CREATE TABLE IF NOT EXISTS unbound_alerts (
    alert_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    node TEXT NOT NULL,
    check_name TEXT NOT NULL,
    severity TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS rca_feedback (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    group_id TEXT NOT NULL,
    predicted_ci TEXT NOT NULL,
    actual_ci TEXT NOT NULL,
    accurate BOOLEAN NOT NULL,
    actor TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS runbooks (
    runbook_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    risk TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    signature TEXT NOT NULL,
    definition JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS runbook_runs (
    run_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    runbook_id TEXT NOT NULL,
    target_ci TEXT NOT NULL,
    environment TEXT NOT NULL,
    state TEXT NOT NULL,
    approved_by TEXT,
    reason TEXT,
    completed_steps JSONB NOT NULL DEFAULT '[]'::jsonb,
    rolled_back_steps JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_runs_tenant ON runbook_runs(tenant_id, created_at DESC);

-- Append-only tamper-evident hash-chained audit trail
CREATE TABLE IF NOT EXISTS audit_log (
    seq BIGSERIAL PRIMARY KEY,
    at_ms BIGINT NOT NULL,
    tenant_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    actor TEXT NOT NULL,
    event TEXT NOT NULL,
    detail JSONB,
    prev_hash TEXT NOT NULL,
    entry_hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_tenant_run ON audit_log(tenant_id, run_id, seq);
