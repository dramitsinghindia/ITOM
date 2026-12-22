# Using ITOM with Your Own ITSM (and Other COTS)

The ITOM system is deliberately **vendor-neutral**. Every integration is an
interface ("port"), so the same ITOM can run standalone, with the companion
ITSM, or with any COTS ITSM (ServiceNow, Jira Service Management, BMC Remedy,
Freshservice, Ivanti, Opsgenie, PagerDuty, or a custom service).

This guide covers the **`ts/itsm/`** module — the vendor-neutral COTS layer.
It complements the Go `adapters.ITSMBridge` (which targets the companion ITSM)
and the orchestrator's `ITSMNotifier` (Slack/PagerDuty notifications).

---

## 1. How the integration works

```
Go pipeline (/v1/groups)  ──►  PipelinePoller  ──►  ItsmBridge  ──►  ItsmConnector  ──►  Your ITSM
   correlated group +            (polls or          (incident            (vendor API:
   root cause CI)                webhook-fed)        lifecycle)           ServiceNow / Jira /
                                                                          generic webhook)
```

- **On group open** → create an incident (or update it if one already exists).
- **On group update** → update the incident (new root cause, priority, description).
- **On group resolve** → close the incident with a resolution note.
- **Idempotent** by `group_id` — one storm never creates duplicate tickets.

Priority mapping is derived from the worst alert severity and the root-cause
score:

| Condition | Priority |
|-----------|----------|
| any `critical` alert or root-cause score ≥ 0.85 | P1 |
| any `major` alert or score ≥ 0.60 | P2 |
| any alert | P3 |
| empty | P4 |

---

## 2. Pick a connector

| Connector | Class | Works with |
|-----------|-------|-----------|
| ServiceNow | `ServiceNowConnector` | ServiceNow Table API (incident/change/cmdb_ci) |
| Jira Service Management | `JiraConnector` | Jira Cloud REST API v3 |
| Generic webhook | `WebhookConnector` | Any system that accepts JSON POST (Remedy, Freshservice, Ivanti, PagerDuty, custom) |

Every connector implements the same `ItsmConnector` contract:

```ts
interface ItsmConnector {
  createIncident(input): Promise<ItsmIncident>;
  updateIncident(id, patch): Promise<ItsmIncident>;
  closeIncident(id, resolution): Promise<ItsmIncident>;
  findIncidentByCorrelation(groupId): Promise<ItsmIncident | null>;
  getChangeRequest(id): Promise<ChangeRequest | null>;
  createChangeRequest(input): Promise<ChangeRequest>;
  upsertCi(ci): Promise<void>;
}
```

---

## 3. Run the integration

```bash
cd ts
npm install

# ServiceNow
ITSM_TYPE=servicenow \
SERVICENOW_URL=https://myinstance.service-now.com \
SERVICENOW_USER=itom-integration \
SERVICENOW_PASSWORD=secret \
ASSIGNMENT_GROUP="SRE" \
npm run start:itsm

# Jira Service Management
ITSM_TYPE=jira \
JIRA_URL=https://your-domain.atlassian.net \
JIRA_EMAIL=ops@example.com \
JIRA_API_TOKEN=xxxx \
JIRA_PROJECT_KEY=OPS \
npm run start:itsm

# Any other COTS via generic webhook
ITSM_TYPE=webhook \
ITSM_WEBHOOK_URL=https://my-itsm.example.com/itom/events \
ITSM_WEBHOOK_HEADERS='{"Authorization":"Bearer abc"}' \
npm run start:itsm
```

The runner polls `PIPELINE_URL` (default `http://localhost:8080`) every
`POLL_INTERVAL_MS` (default 15s) for tenant `TENANT_ID` (default `t1`).

---

## 4. Configuration reference

| Env var | Default | Purpose |
|---------|---------|---------|
| `PIPELINE_URL` | `http://localhost:8080` | Go pipeline base URL |
| `PIPELINE_API_KEY` | — | Optional; sent as `X-API-Key` and `Authorization: Bearer` when the pipeline has `API_KEYS` / `REQUIRE_AUTH` enabled |
| `TENANT_ID` | `t1` | Tenant to sync (also sent as `X-Tenant-ID`) |
| `POLL_INTERVAL_MS` | `15000` | Poll interval |
| `ITSM_TYPE` | `webhook` | `servicenow` / `jira` / `webhook` |
| `MIN_ROOT_CAUSE_SCORE` | `0.4` | Skip low-confidence groups |
| `ASSIGNMENT_GROUP` | — | Queue/group for new incidents |
| `SERVICENOW_URL` / `SERVICENOW_USER` / `SERVICENOW_PASSWORD` / `SERVICENOW_TOKEN` | — | ServiceNow auth |
| `JIRA_URL` / `JIRA_EMAIL` / `JIRA_API_TOKEN` / `JIRA_PROJECT_KEY` | — | Jira auth |
| `JIRA_ISSUE_TYPE` | `Incident` | Jira incident issue type |
| `JIRA_CHANGE_ISSUE_TYPE` | `Change` | Jira change issue type |
| `JIRA_CLOSE_TRANSITION_ID` | — | Workflow transition to close |
| `JIRA_SEARCH_PATH` | `/rest/api/3/search/jql` | Override for older Jira Server/DC (`/rest/api/3/search`) |
| `ITSM_WEBHOOK_URL` | — | Generic webhook endpoint |
| `ITSM_WEBHOOK_HEADERS` | — | JSON object of extra headers |
| `ITSM_LOOKUP_URL` | — | Optional idempotency lookup endpoint |
| `ITSM_CHANGE_URL` | — | Optional change-request endpoint |

---

## 5. Use each module independently

The ITOM modules do not require each other. You can deploy any subset:

- **Pipeline only** — `go run ./go/cmd/pipeline`; consume `/v1/groups` yourself.
- **Orchestrator only** — `ts/orchestrator` runs runbooks via any `Runtime`.
- **Service map only** — `ts/service-map` renders topology/blast radius.
- **ITSM layer only** — `ts/itsm` syncs any source of `CorrelatedGroup` objects
  to any ITSM. The `ItsmBridge.processGroup()` method accepts a plain object,
  so you can feed it from your own event bus, webhook, or scheduler.

```ts
import { ItsmBridge, ServiceNowConnector } from './ts/itsm';

const bridge = new ItsmBridge(
  new ServiceNowConnector({ instanceUrl, username, password }),
  { assignmentGroup: 'SRE', minRootCauseScore: 0.5 },
);

// From your own event source:
await bridge.processGroup(group);
await bridge.resolveGroup(group.group_id);
```

---

## 6. Change-management gate (orchestrator)

The orchestrator can require an **approved change** before a risky runbook
executes. Use the connector's `getChangeRequest()` to look up the change in
your ITSM and pass its state into the runbook's approval logic. This is the
ITSM→ITOM direction: the ITSM owns the change process; ITOM enforces it.

---

## 7. CMDB sync (ITOM → ITSM)

Call `upsertCi()` whenever ITOM discovers or updates a CI so your ITSM's CMDB
stays the single source of truth. ServiceNow uses `cmdb_ci`; Jira requires
Jira Assets (the adapter throws `ItsmNotSupportedError` otherwise).

---

## 8. Extending: implement your own connector

```ts
import { ItsmConnector, requestJson } from './ts/itsm';

export class MyItsmConnector implements ItsmConnector {
  readonly name = 'my-itsm';
  async createIncident(input) { /* call your API */ }
  async updateIncident(id, patch) { /* ... */ }
  async closeIncident(id, resolution) { /* ... */ }
  async findIncidentByCorrelation(groupId) { /* ... */ }
  async getChangeRequest(id) { /* ... */ }
  async createChangeRequest(input) { /* ... */ }
  async upsertCi(ci) { /* ... */ }
}
```

Register it in `ts/itsm/runner.ts` (add a case to `buildConnector()`), or
instantiate `ItsmBridge` directly with it.

---

## 9. Why this is beneficial

- **Fewer, better tickets** — one incident per correlated storm, not per alert.
- **Root cause in the ticket** — engineers see the probable cause and blast radius immediately.
- **Closed-loop automation** — ITOM can open, update, and resolve incidents automatically.
- **Change safety** — risky runbooks can require an approved ITSM change.
- **Accurate CMDB** — discovery flows into the ITSM asset record.
- **Vendor freedom** — swap ServiceNow for Jira or a webhook without changing ITOM core.
