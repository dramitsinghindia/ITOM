# ITOM System

ITOM (IT Operations Management) system — alert pipeline, runbook orchestration, and service map.

## Architecture

```
Alert sources → pipeline (Go): ingest → fingerprint → dedup → correlate → RCA
                                              ↓
                                    correlated group + root cause CI
                                              ↓
                              orchestrator (TypeScript): approved runbook + rollback
                                              ↓
                              service map (TypeScript): blast radius, layout, health
```

## Repository Layout

```
go/pipeline/          # Go alert pipeline (ingestion, dedup, correlation, RCA)
├── pipeline.go       # core pipeline (Event, Gateway, Deduper, Correlator, etc.)
├── pipeline_test.go  # tests
├── mem_ports.go      # in-memory port implementations
├── demo.go           # RunDemo() end-to-end demo
├── gateway.go        # HTTP ingestion gateway
├── persistence.go    # in-memory persistence (groups, runs, audit)
├── server.go         # HTTP server with routes
└── main.go           # entry point

ts/orchestrator/      # TypeScript runbook orchestrator
├── orchestrator.ts   # core: runRunbook, RBAC, approval, rollback, audit
├── orchestrator.test.ts
├── runtime.ts        # in-memory Runtime for demos/tests
├── orchestrator-api.ts # HTTP API around orchestrator
└── index.ts

ts/service-map/       # TypeScript service map
├── topology-utils.ts # blast radius, layered layout, health updates
├── service-map.ts    # map business logic
├── service-map-api.ts # HTTP API handlers
└── index.ts

ts/glue/              # pipeline → orchestrator glue
├── pipeline-orchestrator-glue.ts
├── pipeline-orchestrator-glue.test.ts
└── index.ts

docker-compose.yml    # deploy the pipeline service
go.mod                # Go module
```

## Getting Started

### Go pipeline

```bash
# Run the pipeline server
go run ./go/pipeline

# Or with Docker Compose
docker compose up

# Run tests
go test ./go/pipeline
```

The pipeline exposes:
- `POST /v1/events` — ingest CEM event batches
- `GET /v1/groups?tenant_id=…` — list correlation groups
- `GET /v1/groups/:id` — get a group
- `GET /v1/health` — health check
- `GET /v1/metrics` — basic metrics

### TypeScript modules

```bash
cd ts
npm install
npm run build          # compile all TS
npm test               # run orchestrator + glue tests
```

### End-to-end flow

1. Source adapters POST events to `/v1/events`
2. The pipeline fingerprints, dedups, and correlates them into groups
3. Groups with a root cause CI can trigger runbook remediation via the glue layer
4. The orchestrator runs runbooks with RBAC, approval gates, and rollback
5. The service map visualizes blast radius and health

## License

MIT