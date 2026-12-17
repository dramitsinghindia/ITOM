// ts/orchestrator/orchestrator-api.ts - HTTP API around the orchestrator core.
//
// Exposes:
//   POST   /v1/runbooks        - create/update a runbook
//   GET    /v1/runbooks/:id    - get a runbook
//   POST   /v1/runs            - submit a runbook run
//   GET    /v1/runs/:id        - get a run result
//   POST   /v1/runs/:id/approve - submit an approval decision
//   GET    /v1/runs            - list runs for a tenant
//   GET    /v1/audit           - audit log

import {
  runRunbook,
  Runbook,
  RunRequest,
  RunResult,
  Runtime,
  Principal,
  Decision,
  AuditEntry,
} from './orchestrator';
import { InMemoryRuntime } from './runtime';

interface RunbookStore {
  [id: string]: Runbook;
}

interface RunRecord {
  request: RunRequest;
  result?: RunResult;
  runtime: Runtime;
}

export class OrchestratorAPI {
  private runbooks: RunbookStore = {};
  private runs: Map<string, RunRecord> = new Map();
  private runtimes: Map<string, Runtime> = new Map();

  // Create or update a runbook. Returns the runbook.
  upsertRunbook(rb: Runbook): Runbook {
    this.runbooks[rb.id] = rb;
    return rb;
  }

  getRunbook(id: string): Runbook | null {
    return this.runbooks[id] ?? null;
  }

  // Submit a runbook run. Creates a fresh in-memory Runtime for the run.
  async submitRun(req: RunRequest): Promise<RunResult> {
    const rb = this.getRunbook(req.runbook.id);
    if (!rb) {
      throw new Error(`runbook '${req.runbook.id}' not found`);
    }
    const rt = new InMemoryRuntime();
    this.runtimes.set(req.runId, rt);
    const record: RunRecord = { request: req, runtime: rt };
    this.runs.set(req.runId, record);
    const result = await runRunbook(rt, req);
    record.result = result;
    return result;
  }

  getRun(runId: string): RunRecord | null {
    return this.runs.get(runId) ?? null;
  }

  getRunResult(runId: string): RunResult | null {
    const rec = this.runs.get(runId);
    return rec ? rec.result : null;
  }

  // Submit an approval decision for a pending run.
  async decide(runId: string, decision: Decision): Promise<boolean> {
    const rt = this.runtimes.get(runId);
    if (!rt) {
      return false;
    }
    // The InMemoryRuntime queues decisions via waitForDecision; here we
    // inject the decision into the runtime's queue so the next
    // waitForDecision call returns it.
    if (rt instanceof InMemoryRuntime) {
      rt.queueDecision(decision);
      return true;
    }
    return false;
  }

  listRuns(tenantId?: string): RunRecord[] {
    const out: RunRecord[] = [];
    for (const rec of this.runs.values()) {
      if (tenantId && rec.request.tenantId !== tenantId) continue;
      out.push(rec);
    }
    return out;
  }

  getAudit(runId: string): AuditEntry[] {
    const rt = this.runtimes.get(runId);
    if (!(rt instanceof InMemoryRuntime)) return [];
    return [...rt.log];
  }
}

// Express-compatible handler factory. If you use a different framework,
// adapt the req/res signature accordingly.
export function makeHandlers(api: OrchestratorAPI) {
  return {
    createRunbook: async (
      req: { body: unknown },
      res: { status: (c: number) => { json: (b: unknown) => void }; json: (b: unknown) => void },
    ) => {
      const rb = req.body as Runbook;
      try {
        api.upsertRunbook(rb);
        res.status(200).json(rb);
      } catch (e: any) {
        res.status(400).json({ error: e.message });
      }
    },
    submitRun: async (
      req: { body: unknown },
      res: { status: (c: number) => { json: (b: unknown) => void }; json: (b: unknown) => void },
    ) => {
      const r = req.body as RunRequest;
      try {
        const result = await api.submitRun(r);
        res.status(200).json(result);
      } catch (e: any) {
        res.status(400).json({ error: e.message });
      }
    },
    decideRun: async (
      req: { params: { runId: string }; body: unknown },
      res: { status: (c: number) => { json: (b: unknown) => void }; json: (b: unknown) => void },
    ) => {
      const decision = req.body as Decision;
      const ok = await api.decide(req.params.runId, decision);
      if (!ok) {
        res.status(404).json({ error: 'run not found' });
        return;
      }
      res.status(200).json({ accepted: true });
    },
    getRun: async (
      req: { params: { runId: string } },
      res: { status: (c: number) => { json: (b: unknown) => void }; json: (b: unknown) => void },
    ) => {
      const result = api.getRunResult(req.params.runId);
      if (!result) {
        res.status(404).json({ error: 'run not found' });
        return;
      }
      res.status(200).json(result);
    },
    getAudit: async (
      req: { params: { runId: string } },
      res: { status: (c: number) => { json: (b: unknown) => void }; json: (b: unknown) => void },
    ) => {
      const entries = api.getAudit(req.params.runId);
      res.status(200).json(entries);
    },
  };
}
