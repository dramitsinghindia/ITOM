# ITOM System

ITOM (IT Operations Management) system — alert pipeline, runbook orchestration, and service map.

> **User Manual**: See [docs/USER_MANUAL.md](docs/USER_MANUAL.md) for the full operational guide, API walkthroughs, ITSM integration, configuration reference, and Docker test commands.
>
> **Roadmap**: See [docs/ROADMAP.md](docs/ROADMAP.md) for planned enterprise hardening and AI/NLP features.
>
> **Bring Your Own ITSM**: See [docs/ITSM_INTEGRATION.md](docs/ITSM_INTEGRATION.md) for vendor-neutral COTS connectors (ServiceNow, Jira SM, generic webhook) via `ts/itsm`.

## Architecture

```
Alert sources → pipeline (Go): ingest → fingerprint → dedup → correlate → RCA
                                              ↓
                                    correlated group + root cause CI
                                              ↓ (webhook / glue)
                              orchestrator (TypeScript): approved runbook + rollback
                                              ↓
                              service map (TypeScript): blast radius, layout, health
```

## Repository Layout

```
go/
├── cmd/pipeline/       # Go pipeline HTTP service entry point (env config + graceful shutdown)
└── pipeline/           # Go alert pipeline core (ingestion, dedup, correlation, RCA)
    ├── pipeline.go     # core pipeline (Event, Gateway, Deduper, Correlator, etc.)
    ├── mem_ports.go    # in-memory ports + APIKeyTenant / DevTenantResolver
    ├── persistence.go  # thread-safe in-memory persistence (groups, runs, audit)
    ├── server.go       # HTTP server with auth, security headers, wired pipeline, webhook
    ├── demo.go         # RunDemo() end-to-end demo
    ├── Dockerfile
    └── adapters/       # Redis, Kafka, CMDB, Topology, Maintenance, Change HTTP adapters

ts/
├── server.ts           # Unified HTTP server for Orchestrator, Service Map & Glue (:8081)
├── orchestrator/       # Runbook orchestrator (RBAC, approval gates, HMAC signatures, rollback)
├── service-map/        # Service map (blast radius, layered layout, health updates)
├── glue/               # Pipeline → orchestrator glue with CI metadata & idempotency
├── itsm/               # Vendor-neutral ITSM/COTS connectors (ServiceNow, Jira, webhook) + runner
└── frontend/           # React + Tailwind dashboard (Service Map, Alerts, Runbooks)
```

## Quick Start (Docker Compose)

Run the entire stack (`itom-pipeline`, `itom-orchestrator`, `itom-frontend`, `redis`, `kafka`, `zookeeper`):

```bash
docker compose up -d --build
docker compose ps
```

Exposed endpoints:
- **Web UI**: `http://localhost:3005` (override with `FRONTEND_HOST_PORT`)
- **Go Alert Pipeline API**: `http://localhost:8080`
- **TypeScript Orchestrator & Service Map API**: `http://localhost:8081`
- **Redis**: `localhost:16379` (override with `REDIS_HOST_PORT`)
- **Kafka**: `localhost:9092`

Stop the stack:

```bash
docker compose down
```

## Typical Usage

### 1. Check Service Readiness

```bash
curl http://localhost:8080/v1/ready
curl http://localhost:8081/v1/ready
```

### 2. Ingest an Alert Storm & Correlate Root Cause

Send a batch of Common Event Model (CEM) events to `POST /v1/events`. Repeats are collapsed by the deduper, and topology-related alerts are correlated into a single incident group with a ranked Root Cause Analysis (RCA) candidate:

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

Inspect the resulting correlation group and pipeline compression metrics:

```bash
curl -H "X-Tenant-ID: t1" http://localhost:8080/v1/groups
curl -H "X-Tenant-ID: t1" http://localhost:8080/v1/metrics
```

### 3. View Service Map & Blast Radius

When the pipeline identifies `db-orders` as the root cause, the webhook updates the service map and computes the downstream blast radius:

```bash
curl -H "X-Tenant-ID: t1" http://localhost:8081/v1/services/checkout
curl -H "X-Tenant-ID: t1" "http://localhost:8081/v1/services/checkout/blast-radius?ci_id=db-orders"
```

Or open **`http://localhost:3005`** in your browser to inspect the interactive **Service Map**, **Alerts** table, and **Runbooks** dashboard (select tenant `t1` in the top-right dropdown).

### 4. Approve & Audit Automated Remediation

High/critical runbooks and production targets pause in `pending_approval` until an authorized `sre_lead` (different from the requester) approves:

```bash
# List triggered runs (e.g. run-<group_id>-rb2)
curl -H "X-Tenant-ID: t1" http://localhost:8081/v1/runs

# Approve a pending run
curl -X POST http://localhost:8081/v1/runs/<run_id>/approve \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: t1" \
  -d '{"approver_id":"lead","approve":true,"comment":"Approved for production failover"}'

# Inspect the append-only audit trail
curl -H "X-Tenant-ID: t1" "http://localhost:8081/v1/audit?run_id=<run_id>"
```

### 5. Submit a Runbook Manually

```bash
curl -X POST http://localhost:8081/v1/runs \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: t1" \
  -d '{
    "runbook": {"id": "rb1"},
    "targetCi": {"id": "app-cart", "environment": "staging"},
    "params": {"namespace": "shop", "deployment": "cart"},
    "triggeredBy": {"id": "alice", "tenantId": "t1", "roles": ["runbook:execute"]}
  }'
```

### 6. Enterprise Features & Production Governance

- **Multi-Source Alert Ingestion**: Normalize webhooks natively via `POST /v1/ingest/alertmanager`, `POST /v1/ingest/datadog`, and `POST /v1/ingest/cloudwatch` (in addition to CEM `POST /v1/events`).
- **Unbound Alert Triage & Dynamic Maintenance**: Inspect unbound alerts at `GET /v1/unbound-alerts`, bind nodes to CIs at `POST /v1/unbound-alerts/:id/bind`, and manage maintenance windows via `/v1/maintenance`.
- **Resilience & Durable Storage**:
  - **PostgreSQL Persistence**: Set `POSTGRES_DSN=postgres://itom:itom@postgres:5432/itom` on both services (wired automatically in `docker-compose.yml`, schema in `migrations/001_init.sql`) using built-in PG v3 wire clients.
  - Go pipeline supports PostgreSQL, disk snapshots (`DATA_SNAPSHOT_PATH`), Redis (`USE_REDIS=true`), Kafka consumer group workers with DLQ (`USE_KAFKA=true`, `KAFKA_CONSUMER_ENABLED=true`), per-tenant token-bucket rate limiting (`RATE_LIMIT_RPS`, `RATE_LIMIT_BURST`), PII/secret redaction, circuit breakers, flapping detection, stale-group expiration, CMDB/topology sync (`CMDB_SYNC_URL`), and SRE RCA feedback.
  - TypeScript orchestrator supports PostgreSQL (`POSTGRES_DSN`), durable JSONL/snapshot storage (`DATA_DIR`) with crash-safe resumption of `pending_approval` workflows across restarts, SHA-256 hash-chained audit logs (`GET /v1/audit/verify`, `AUDIT_SINK_URL`), Ed25519 or HMAC runbook signatures, native Kubernetes collector (`KUBE_API_URL`/`KUBE_TOKEN` or in-cluster SA), ITSM/ChatOps adapters (`SERVICENOW_URL`, `SLACK_WEBHOOK_URL`, `PAGERDUTY_ROUTING_KEY`), and SSRF-guarded `http.webhook`.
- **Authentication, Key Rotation & Governance**: Enable fail-closed API key, HS256 JWT (with `kid` rotation via `JWT_SECRETS_JSON`), and RS256 OIDC JWKS (`OIDC_JWKS_URL` / `OIDC_JWKS_JSON`) authentication (`REQUIRE_AUTH=true`). Weak/default secrets are rejected at startup when auth is enabled. Granular RBAC scopes (`topology:write`, `maintenance:write`, `freeze:write`, `audit:read`, `runbooks:write`, `rca:feedback`) and optional two-person 4-eyes approval (`TWO_PERSON_CRITICAL_PROD=true`) govern critical production operations, alongside Postgres TLS (`sslmode`) / SCRAM-SHA-256 auth and Row-Level Security (`migrations/001_init.sql`).
- **Bi-directional ITSM Bridge, AIOps & Unified Observability**: Auto-creates and auto-resolves ITSM incidents (`ITSM_URL`), performs rolling Welford z-score anomaly scoring, correlates Loki error bursts (`LOKI_URL`) into Post-Incident Reviews (`GET /v1/groups/:id/pir`), verifies Prometheus SLOs (`slo.verify`, `PROMETHEUS_URL`), coordinates multi-replica runs via Postgres leases, exports OTLP/HTTP traces, and enforces Nginx CSP + distroless runtime + Trivy/Syft/Cosign CI checks.

## Local Development & Testing

### Go pipeline

```bash
go run ./go/cmd/pipeline
go test -v ./go/...
```

Pipeline environment variables: `PORT`, `TENANT_ID`, `REQUIRE_AUTH`, `API_KEYS`, `ORCHESTRATOR_WEBHOOK_URL`, `ORCHESTRATOR_WEBHOOK_KEY`, `USE_REDIS`, `REDIS_ADDR`, `USE_KAFKA`, `KAFKA_BROKERS`, `CMDB_URL`, `TOPOLOGY_URL`, `MAINTENANCE_URL`, `CHANGES_URL`, `CORS_ORIGIN`.

### TypeScript orchestrator & service map

```bash
cd ts
npm install
npm run build          # compile all TS
npm test               # run orchestrator, glue, service-map, and server tests
npm start              # start TS HTTP API (:8081)
```

### React frontend

```bash
cd ts/frontend
npm install
npm start              # local dev server
npm run build          # production build
```

## License

MIT
