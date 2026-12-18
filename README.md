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

## Getting Started

### Go pipeline

```bash
# Run the pipeline server (:8080)
go run ./go/cmd/pipeline

# Or with Docker Compose (starts pipeline, orchestrator, Redis, Kafka)
docker compose up

# Run tests
go test -race -v ./go/...
```

Pipeline endpoints:
- `POST /v1/events` — ingest CEM event batches
- `GET /v1/groups?tenant_id=…` — list correlation groups (tenant-isolated)
- `GET /v1/groups/:id` — get a group (tenant-isolated)
- `GET /v1/health` — liveness check
- `GET /v1/ready` — readiness check
- `GET /v1/metrics` — pipeline metrics

Environment variables: `PORT`, `TENANT_ID`, `REQUIRE_AUTH`, `API_KEYS` (`key:tenant,...`), `ORCHESTRATOR_WEBHOOK_URL`, `USE_REDIS`, `REDIS_ADDR`, `USE_KAFKA`, `KAFKA_BROKERS`, `CMDB_URL`, `TOPOLOGY_URL`, `MAINTENANCE_URL`, `CHANGES_URL`, `CORS_ORIGIN`.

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
npm start              # start UI on :3000 (proxies /v1/* to :8080, connects to :8081)
npm run build          # production build
```

## License

MIT
