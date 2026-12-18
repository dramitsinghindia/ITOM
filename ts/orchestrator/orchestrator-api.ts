// ts/orchestrator/orchestrator-api.ts - HTTP API around the orchestrator core.
//
// Exposes:
//   POST   /v1/runbooks        - create/update a runbook
//   GET    /v1/runbooks        - list runbooks
//   GET    /v1/runbooks/:id    - get a runbook
//   POST   /v1/runs            - submit a runbook run
//   GET    /v1/runs/:id        - get a run result/status
//   POST   /v1/runs/:id/approve - submit an approval decision
//   GET    /v1/runs            - list runs for a tenant
//   GET    /v1/audit           - audit log (filterable by run_id, tenant_id, limit)

import {
  runRunbook,
  Runbook,
  RunRequest,
  RunResult,
  Principal,
  Decision,
  AuditEntry,
} from './orchestrator';
import { InMemoryRuntime, FakeRuntimeOptions } from './runtime';

interface RunbookStore {
  [id: string]: Runbook;
}

export type ActiveRunState = RunResult['state'] | 'pending_approval' | 'running';

export interface RunStatusView {
  runId: string;
  tenantId: string;
  runbookId: string;
  targetCi: { id: string; environment: string };
  state: ActiveRunState;
  reason?: string;
  approvedBy?: string;
  completedSteps: string[];
  rolledBackSteps: string[];
}

export interface RunRecord {
  request: RunRequest;
  state: ActiveRunState;
  result?: RunResult;
  promise?: Promise<RunResult>;
}

export class OrchestratorAPI {
  private runbooks: RunbookStore = {};
  private runs: Map<string, RunRecord> = new Map();
  public readonly runtime: InMemoryRuntime;

  constructor(opts: FakeRuntimeOptions = { asyncApprovals: true, useWallClock: true }) {
    this.runtime = new InMemoryRuntime(opts);
  }

  upsertRunbook(rb: Runbook): Runbook {
    if (!rb || !rb.id || !rb.name) {
      throw new Error('runbook id and name are required');
    }
    this.runbooks[rb.id] = rb;
    return rb;
  }

  listRunbooks(): Runbook[] {
    return Object.values(this.runbooks);
  }

  getRunbook(id: string): Runbook | null {
    return this.runbooks[id] ?? null;
  }

  registerPrincipal(p: Principal): void {
    this.runtime.registerPrincipal(p);
  }

  /**
   * Starts a runbook execution using the stored authoritative runbook definition
   * (ignoring client-supplied step/approval overrides). Resolves immediately with
   * pending_approval if awaiting human sign-off, or the final RunResult otherwise.
   */
  async startRun(req: RunRequest): Promise<RunStatusView> {
    const rb = this.getRunbook(req.runbook?.id);
    if (!rb) {
      throw new Error(`runbook '${req.runbook?.id ?? ''}' not found`);
    }
    if (this.runs.has(req.runId)) {
      throw new Error(`run '${req.runId}' already exists`);
    }
    const authoritativeReq: RunRequest = {
      ...req,
      runbook: rb,
    };
    const needsApproval =
      rb.approval.requiredForRisk.includes(rb.risk) ||
      rb.approval.requiredForEnvironments.includes(req.targetCi.environment);

    const record: RunRecord = {
      request: authoritativeReq,
      state: needsApproval ? 'pending_approval' : 'running',
    };
    this.runs.set(req.runId, record);

    const runPromise = runRunbook(this.runtime, authoritativeReq).then((result) => {
      record.result = result;
      record.state = result.state;
      if (result.state === 'succeeded' || result.state === 'failed' || result.state === 'rolled_back' || result.state === 'rollback_failed') {
        if (!needsApproval) {
          this.runtime.recordRunExecution(req.tenantId, rb.id, req.targetCi.id);
        }
      }
      return result;
    });
    record.promise = runPromise;

    if (needsApproval) {
      // Allow preflight checks to reject immediately if invalid/rate-limited/frozen
      const raced = await Promise.race([
        runPromise.then((res) => ({ done: true as const, res })),
        new Promise<{ done: false }>((resolve) => setTimeout(() => resolve({ done: false }), 25)),
      ]);
      if (raced.done) {
        return this.toStatusView(record);
      }
      return this.toStatusView(record);
    }

    await runPromise;
    return this.toStatusView(record);
  }

  /** Submits a run and waits until completion (used in synchronous tests/callers). */
  async submitRun(req: RunRequest): Promise<RunResult> {
    const view = await this.startRun(req);
    const rec = this.runs.get(view.runId);
    if (rec?.promise) {
      return rec.promise;
    }
    return rec!.result!;
  }

  getRun(runId: string): RunRecord | null {
    return this.runs.get(runId) ?? null;
  }

  getRunStatus(runId: string, tenantId?: string): RunStatusView | null {
    const rec = this.runs.get(runId);
    if (!rec) return null;
    if (tenantId && rec.request.tenantId !== tenantId) return null;
    return this.toStatusView(rec);
  }

  getRunResult(runId: string): RunResult | null {
    const rec = this.runs.get(runId);
    return rec?.result ?? null;
  }

  async decide(runId: string, decision: Decision, tenantId?: string): Promise<boolean> {
    const rec = this.runs.get(runId);
    if (!rec) return false;
    if (tenantId && rec.request.tenantId !== tenantId) return false;
    this.runtime.queueDecisionForRun(runId, decision);
    // Let approval loop process one tick
    await new Promise((r) => setTimeout(r, 15));
    return true;
  }

  listRuns(tenantId?: string): RunStatusView[] {
    const out: RunStatusView[] = [];
    for (const rec of this.runs.values()) {
      if (tenantId && rec.request.tenantId !== tenantId) continue;
      out.push(this.toStatusView(rec));
    }
    return out;
  }

  getAudit(runId?: string, tenantId?: string, limit?: number): AuditEntry[] {
    let entries = this.runtime.log.filter((e) => {
      if (tenantId && e.tenantId !== tenantId) return false;
      if (runId && e.runId !== runId) return false;
      return true;
    });
    if (limit && limit > 0 && entries.length > limit) {
      entries = entries.slice(-limit);
    }
    return entries.map((e) => ({ ...e }));
  }

  shutdown(): void {
    this.runtime.cancelPendingWaiters();
  }

  private toStatusView(rec: RunRecord): RunStatusView {
    if (rec.result) {
      return {
        runId: rec.result.runId,
        tenantId: rec.request.tenantId,
        runbookId: rec.request.runbook.id,
        targetCi: rec.request.targetCi,
        state: rec.result.state,
        reason: rec.result.reason,
        approvedBy: rec.result.approvedBy,
        completedSteps: rec.result.completedSteps,
        rolledBackSteps: rec.result.rolledBackSteps,
      };
    }
    return {
      runId: rec.request.runId,
      tenantId: rec.request.tenantId,
      runbookId: rec.request.runbook.id,
      targetCi: rec.request.targetCi,
      state: rec.state,
      completedSteps: [],
      rolledBackSteps: [],
    };
  }
}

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
      } catch (e: unknown) {
        res.status(400).json({ error: (e as Error).message });
      }
    },
    submitRun: async (
      req: { body: unknown },
      res: { status: (c: number) => { json: (b: unknown) => void }; json: (b: unknown) => void },
    ) => {
      const r = req.body as RunRequest;
      try {
        const result = await api.startRun(r);
        res.status(result.state === 'pending_approval' ? 202 : 200).json(result);
      } catch (e: unknown) {
        res.status(400).json({ error: (e as Error).message });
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
      const status = api.getRunStatus(req.params.runId);
      if (!status) {
        res.status(404).json({ error: 'run not found' });
        return;
      }
      res.status(200).json(status);
    },
    getAudit: async (
      req: { params: { runId?: string }; query?: { run_id?: string; tenant_id?: string; limit?: string } },
      res: { status: (c: number) => { json: (b: unknown) => void }; json: (b: unknown) => void },
    ) => {
      const runId = req.params?.runId ?? req.query?.run_id;
      const tenantId = req.query?.tenant_id;
      const limit = req.query?.limit ? Number(req.query.limit) : undefined;
      const entries = api.getAudit(runId, tenantId, limit);
      res.status(200).json(entries);
    },
  };
}
