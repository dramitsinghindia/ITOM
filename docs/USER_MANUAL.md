# ITOM System — User Manual

This guide covers starting, operating, testing, and integrating the **ITOM (IT Operations Management)** platform (`itom-pipeline`, `itom-orchestrator`, `service-map`, `glue`, and React dashboard).

## 1. Architecture Overview

```text
Alert Sources (Prometheus / Alertmanager / Datadog / CloudWatch / CEM)
        │
        ▼
  itom-pipeline (Go, :8080)
  Ingest → Redact → Fingerprint → Dedup → Correlate → Anomaly & RCA
        │
        ├──► Bi-directional ITSM Bridge (auto-create / auto-resolve Incidents)
        ├──► Loki Log Correlator (Post-Incident Review error bursts)
        │
        ▼  (webhook / glue)
  itom-orchestrator & service-map (TypeScript, :8081)
  Blast Radius • Approval Gates • 4-Eyes CriticalProd • Runbooks • Rollback
        │
        ▼
  Web Dashboard (React + Tailwind, :3005)
```

## 2. Quick Start (Docker Compose)

From the repository root:

```bash
docker compose up -d --build
docker compose ps
```

| Service | Default URL / Port | Purpose |
| :--- | :--- | :--- |
| Web UI | `http://localhost:3005` | Interactive Service Map, Alerts, Runbooks (`FRONTEND_HOST_PORT`) |
| Go Alert Pipeline API | `http://localhost:8080` | Event ingestion, dedup, correlation, RCA, maintenance, PIR |
| TS Orchestrator & Service Map | `http://localhost:8081` | Runbooks, approvals, audit verification, blast radius, topology |
| Redis | `localhost:16379` | Optional alert state store (`REDIS_HOST_PORT`) |
| Kafka | `localhost:9092` | Optional event streaming / consumer workers with DLQ |

Stop the stack:

```bash
docker compose down
```

### Readiness Checks

```bash
curl http://localhost:8080/v1/ready
curl http://localhost:8081/v1/ready
```

## 3. Using the Alert Pipeline (`:8080`)

### 3.1 Ingest Events (CEM)

```bash
curl -X POST http://localhost:8080/v1/events \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: t1" \
  -d '[
    {"source_system":"prometheus","node":"app-cart","check_name":"HighLatency","event_class":"latency","severity":"major","summary":"Cart latency elevated"},
    {"source_system":"zabbix","node":"db-orders","check_name":"Down","event_class":"availability","severity":"critical","summary":"Orders DB unreachable"},
    {"source_system":"prometheus","node":"app-pay","check_name":"Errors","event_class":"errors","severity":"major","summary":"Payments 5xx spike"},
    {"source_system":"zabbix","node":"db-orders","check_name":"Down","event_class":"availability","severity":"critical","summary":"Orders DB unreachable (repeat)"}
  ]'
```

Multi-source webhook ingestion endpoints are also available:
- `POST /v1/ingest/alertmanager`
- `POST /v1/ingest/datadog`
- `POST /v1/ingest/cloudwatch`

### 3.2 View Correlation Groups, Metrics & PIR

```bash
curl -H "X-Tenant-ID: t1" http://localhost:8080/v1/groups
curl -H "X-Tenant-ID: t1" http://localhost:8080/v1/metrics
curl -H "X-Tenant-ID: t1" http://localhost:8080/v1/groups/<group_id>/pir
```

### 3.3 Unbound Alert Triage

Alerts whose `node` cannot be matched to a CI are queued for binding:

```bash
curl -H "X-Tenant-ID: t1" http://localhost:8080/v1/unbound-alerts
curl -X POST http://localhost:8080/v1/unbound-alerts/<alert_id>/bind \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: t1" \
  -d '{"ci_id":"db-orders"}'
```

### 3.4 Maintenance Windows & Topology

```bash
curl -X POST http://localhost:8080/v1/maintenance \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: t1" \
  -d '{"window_id":"mw-1","ci_id":"db-orders","reason":"Planned patching"}'

curl -X POST http://localhost:8080/v1/topology \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: t1" \
  -d '{"edges":[{"from":"app-cart","to":"db-orders"}]}'
```

## 4. Using the Orchestrator & Service Map (`:8081`)

### 4.1 Service Map & Blast Radius

```bash
curl -H "X-Tenant-ID: t1" http://localhost:8081/v1/services/checkout
curl -H "X-Tenant-ID: t1" "http://localhost:8081/v1/services/checkout/blast-radius?ci_id=db-orders"
```

### 4.2 Submit, Approve & Audit Runbooks

```bash
# Submit a runbook manually
curl -X POST http://localhost:8081/v1/runs \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: t1" \
  -d '{
    "runbook": {"id": "rb1"},
    "targetCi": {"id": "app-cart", "environment": "staging"},
    "params": {"namespace": "shop", "deployment": "cart"},
    "triggeredBy": {"id": "alice", "tenantId": "t1", "roles": ["runbook:execute"]}
  }'

# List runs
curl -H "X-Tenant-ID: t1" http://localhost:8081/v1/runs

# Approve a run waiting in pending_approval
curl -X POST http://localhost:8081/v1/runs/<run_id>/approve \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: t1" \
  -d '{"approver_id":"lead","approve":true,"comment":"Approved for production failover"}'

# Inspect and verify the hash-chained audit trail
curl -H "X-Tenant-ID: t1" "http://localhost:8081/v1/audit?run_id=<run_id>"
curl -H "X-Tenant-ID: t1" http://localhost:8081/v1/audit/verify
```

When `TWO_PERSON_CRITICAL_PROD=true`, critical production runbooks require two distinct `sre_lead` approvers.

## 5. ITSM Integration

ITOM integrates bi-directionally with the companion **ITSM** platform:

- **ITOM → ITSM**: When `ITSM_URL` is configured (with `ITSM_TOKEN` or login credentials), correlated groups meeting the score threshold automatically open Incidents (`channel: "monitoring"`, `type: "incident"`) and auto-resolve them when ITOM clears the group.
- **ITSM → ITOM**: Active ITSM Changes (`in_progress`) create ITOM maintenance windows (`POST /v1/maintenance`) and toggle change freezes (`POST /v1/change-freezes`) for high-risk changes; resolved/closed/cancelled Changes remove them.

## 6. Security & Configuration

Key environment variables:

| Variable | Purpose |
| :--- | :--- |
| `REQUIRE_AUTH` | Enable fail-closed API key / JWT / OIDC authentication (`true`/`false`) |
| `API_KEYS` | API key mapping for service-to-service and tenant access |
| `JWT_SECRETS_JSON` | HS256 secrets keyed by `kid` for rotation |
| `OIDC_JWKS_URL` / `OIDC_JWKS_JSON` | RS256 OIDC JWKS verification |
| `RUNBOOK_SIGNING_SECRET` | Runbook HMAC signing key (weak/default keys rejected when `REQUIRE_AUTH=true`) |
| `TWO_PERSON_CRITICAL_PROD` | Require two distinct approvers for critical production runs |
| `METRICS_TOKEN` | Bearer token protecting `/metrics` when set |
| `POSTGRES_DSN` | PostgreSQL wire connection string (`migrations/001_init.sql`) |
| `ITSM_URL` | Base URL of the companion ITSM backend |
| `LOKI_URL` / `PROMETHEUS_URL` | Log correlation (PIR) and `slo.verify` probe endpoints |
| `RATE_LIMIT_RPS` / `RATE_LIMIT_BURST` | Per-tenant token-bucket rate limits |

## 7. Running Tests & Builds

### With Local Toolchains

```bash
# Go pipeline
go vet ./go/...
go test -v ./go/...
go build -o bin/itom-pipeline ./go/cmd/pipeline

# TypeScript orchestrator, service map & glue
cd ts
npm ci
npm run build
npm test
```

### With Docker (no local Go/Node required)

```bash
# Go pipeline
docker run --rm -v "${PWD}:/app" -w /app golang:1.24-alpine \
  sh -c "go vet ./go/... && go test -v ./go/... && go build -o /tmp/itom-pipeline ./go/cmd/pipeline"

# TypeScript backend
docker run --rm -v "${PWD}/ts:/app" -w /app node:20-alpine \
  sh -c "npm run build && npm test"
```

## 8. Troubleshooting

- **401 Unauthorized on `/metrics`**: Set `Authorization: Bearer <METRICS_TOKEN>` when `METRICS_TOKEN` is configured.
- **403 Forbidden on write endpoints**: Verify the JWT/API key includes the required granular scope (`topology:write`, `maintenance:write`, `freeze:write`, `audit:read`, `runbooks:write`, `rca:feedback`).
- **Startup failure with `RUNBOOK_SIGNING_SECRET`**: Weak or default secrets are intentionally rejected when `REQUIRE_AUTH=true`. Provide a strong random secret.
- **Empty Service Map in UI**: Select the matching tenant (e.g., `t1`) in the top-right dropdown after ingesting events.
