# ITOM System

ITOM (IT Operations Management) system — alert pipeline, runbook orchestration, and service map.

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
  - Go pipeline supports disk snapshots (`DATA_SNAPSHOT_PATH`), distributed Redis group/dedup persistence (`USE_REDIS=true`), Kafka consumer group workers with DLQ (`USE_KAFKA=true`, `KAFKA_CONSUMER_ENABLED=true`), circuit breakers around external CMDB/Topology HTTP adapters, flapping detection, stale-group expiration, and SRE RCA feedback (`POST /v1/groups/:id/rca-feedback`).
  - TypeScript orchestrator supports durable JSONL/snapshot storage (`DATA_DIR`), SHA-256 hash-chained audit logs (`GET /v1/audit/verify`), Ed25519 asymmetric or HMAC runbook signatures (`RUNBOOK_ED25519_PUBLIC_KEY` / `RUNBOOK_SIGNING_SECRET`), SSRF-guarded `http.webhook` + collector execution (`COLLECTOR_URL`), and outbound notifications (`NOTIFICATION_WEBHOOK_URL`).
  - PostgreSQL schema migration available in `migrations/001_init.sql`.
- **Authentication & RBAC**: Enable fail-closed API key and HS256 JWT authentication (`REQUIRE_AUTH=true`, `API_KEYS=key-t1:t1`, `JWT_SECRET=...`). With JWT auth on the orchestrator, requester principals and roles are derived strictly from the verified JWT claims.
- **Observability & Live Streams**: Prometheus metrics at `GET /metrics` on both `:8080` and `:8081`, structured JSON logs with W3C `traceparent` / `X-Trace-ID`, and live SSE streams at `GET /v1/stream`.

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
