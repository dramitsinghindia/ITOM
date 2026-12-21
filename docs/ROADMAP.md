# ITOM Enterprise & AI/NLP Roadmap

Prioritized roadmap to evolve the ITOM system into a resilient, observable, AI-assisted enterprise operations platform alongside the companion **ITSM** platform.

## Phase 1 — Quick Wins (1–2 Weeks)

- [x] **Persistent `ITSMBridge` ticket mapping** — Back `group_id -> ticket_id` references via a pluggable `ITSMTicketStore` interface (with schema in `migrations/001_init.sql`) so restarts never create duplicate ITSM incidents.
- [x] **Distributed trace propagation (`traceparent`)** — Propagate W3C `traceparent` headers on outbound `ITSMBridge` calls (and accept/pass through trace context) so ITOM↔ITSM workflows link in Tempo.
- [x] **Cross-repo E2E integration test** — Added `scripts/e2e-cross-repo.mjs` (supports both `--mock-smoke` contract verification and live URLs) covering: *alert storm → correlation → ITSM incident → change window/freeze → lift → auto-resolve*.
- [x] **Reproducible Docker dev targets / `devcontainer.json`** — Added `.devcontainer/devcontainer.json` and `Makefile` targets (`test-docker`, `test-e2e`).
- [x] **SLOs & error-budget alerts** — Added Prometheus multi-window burn-rate & SLO alerts in `deploy/observability/prometheus-alerts.yml`.

## Phase 2 — Medium Term (1–2 Months)

- [ ] **Log template mining & anomaly clustering** — Upgrade `LokiLogCorrelator` from regex matching to Drain3-style log template mining to surface novel error signatures and volume spikes.
- [ ] **Seasonal & multivariate anomaly detection** — Extend `AnomalyDetector` beyond stationary Welford z-score with daily/weekly seasonal baselines (STL/MAD or EWMA) and multi-metric scoring.
- [ ] **Grounded LLM Post-Incident Review (PIR) drafting** — Generate structured PIR drafts from correlated alerts, blast radius, recent changes, and Loki error excerpts, citing exact event/log IDs.
- [ ] **Embedding-based dynamic correlation & RCA feedback loop** — Group semantically similar alerts lacking CMDB edges and re-weight RCA scoring from SRE `rca-feedback`.
- [ ] **Runbook recommendation engine** — Rank historical runbooks by past resolution success rate and MTTR for a given root-cause CI and alert pattern.
- [ ] **AI evaluation harness & PII scrubbing checks** — Measure precision/recall, hallucination rate, and prompt-injection resilience offline before enabling autonomous remediation.

## Phase 3 — Strategic (Quarter+)

- [ ] **End-to-end mTLS & workload identity** (SPIFFE/SPIRE or service mesh) across pipeline, orchestrator, ITSM, Postgres, Redis, and Kafka.
- [ ] **Secrets management** — Integrate Vault / External Secrets Operator / cloud KMS with automated rotation for JWT and runbook signing keys.
- [ ] **Policy-as-code (OPA/Cedar)** — Externalize approval rules, maintenance/freeze exceptions, and RBAC/ABAC checks with dry-run simulation.
- [ ] **WORM audit archival** — Export hash-chained audit logs to immutable object storage (S3 Object Lock / Azure Immutable Blob) with scheduled tamper checks.
- [ ] **Chaos & DR drills** — Automated failover testing, Postgres PITR validation, canary auto-rollback tied to SLOs, and documented RTO/RPO targets.
- [ ] **Pre-deploy change risk scoring** — Predict change failure probability from blast radius, CI criticality, historical incidents, and rollback history.
- [ ] **Natural-language Ops Copilot** — Let SREs query correlated incidents, topology, changes, and logs in natural language with citations.
