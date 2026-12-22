# ITOM Enterprise & AI/NLP Roadmap

Prioritized roadmap to evolve the ITOM system into a resilient, observable, AI-assisted enterprise operations platform alongside the companion **ITSM** platform.

## Phase 1 — Quick Wins (1–2 Weeks)

- [x] **Persistent `ITSMBridge` ticket mapping** — Back `group_id -> ticket_id` references via a pluggable `ITSMTicketStore` interface (with schema in `migrations/001_init.sql`) so restarts never create duplicate ITSM incidents.
- [x] **Distributed trace propagation (`traceparent`)** — Propagate W3C `traceparent` headers on outbound `ITSMBridge` calls (and accept/pass through trace context) so ITOM↔ITSM workflows link in Tempo.
- [x] **Cross-repo E2E integration test** — Added `scripts/e2e-cross-repo.mjs` (supports both `--mock-smoke` contract verification and live URLs) covering: *alert storm → correlation → ITSM incident → change window/freeze → lift → auto-resolve*.
- [x] **Reproducible Docker dev targets / `devcontainer.json`** — Added `.devcontainer/devcontainer.json` and `Makefile` targets (`test-docker`, `test-e2e`).
- [x] **SLOs & error-budget alerts** — Added Prometheus multi-window burn-rate & SLO alerts in `deploy/observability/prometheus-alerts.yml`.

## Phase 2 — Medium Term (1–2 Months)

- [x] **Log template mining & anomaly clustering** — Added Drain-style variable-masking log template miner (`go/pipeline/adapters/log_miner.go`) to cluster Loki error excerpts into ranked templates with counts and impacted services.
- [x] **Seasonal & multivariate anomaly detection** — Added hour-of-week (168-bucket) `SeasonalAnomalyDetector` (`go/pipeline/anomaly_seasonal.go`) to prevent false positives across diurnal/weekly traffic cycles.
- [x] **Grounded LLM Post-Incident Review (PIR) drafting** — Added `GenerateGroundedPIR` (`go/pipeline/pir_draft.go`) producing PII-redacted PIR drafts citing exact alert, change, and log-cluster IDs.
- [x] **Embedding-based dynamic correlation & RCA feedback loop** — Added `ShouldGroupSemantically` and bounded `RCAFeedbackTuner` (`go/pipeline/ai_correlation.go`).
- [x] **Runbook recommendation engine** — Added `RunbookRecommender` (`go/pipeline/runbook_recommender.go`) ranking runbooks by Laplace-smoothed success rate and MTTR.
- [x] **AI evaluation harness & PII scrubbing checks** — Added `RunAIEval` and `DetectPromptInjection` (`go/pipeline/ai_eval.go`) with unit tests in `go/pipeline/phase2_ai_test.go`.

## Phase 3 — Strategic (Quarter+)

- [ ] **End-to-end mTLS & workload identity** (SPIFFE/SPIRE or service mesh) across pipeline, orchestrator, ITSM, Postgres, Redis, and Kafka.
- [ ] **Secrets management** — Integrate Vault / External Secrets Operator / cloud KMS with automated rotation for JWT and runbook signing keys.
- [ ] **Policy-as-code (OPA/Cedar)** — Externalize approval rules, maintenance/freeze exceptions, and RBAC/ABAC checks with dry-run simulation.
- [ ] **WORM audit archival** — Export hash-chained audit logs to immutable object storage (S3 Object Lock / Azure Immutable Blob) with scheduled tamper checks.
- [ ] **Chaos & DR drills** — Automated failover testing, Postgres PITR validation, canary auto-rollback tied to SLOs, and documented RTO/RPO targets.
- [ ] **Pre-deploy change risk scoring** — Predict change failure probability from blast radius, CI criticality, historical incidents, and rollback history.
- [ ] **Natural-language Ops Copilot** — Let SREs query correlated incidents, topology, changes, and logs in natural language with citations.
