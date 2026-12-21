// ts/orchestrator/orchestrator-api.ts - HTTP API around the orchestrator core
// with durable WAL/Postgres persistence, automatic resumption of in-flight
// approval workflows across restarts, audit chain verification, and live events.

import {
  runRunbook,
  Runbook,
  RunRequest,
  RunResult,
  Principal,
  Decision,
} from './orchestrator';
import { InMemoryRuntime, FakeRuntimeOptions } from './runtime';
import { ChainedAuditEntry, PersistedSnapshot } from './durable-store';
import { PostgresOrchestratorStore } from './postgres-store';
import { TopologyGraph } from '../service-map/topology-utils';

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
  deadlineMs?: number;
  result?: RunResult;
  promise?: Promise<RunResult>;
}

export type RunEventListener = (tenantId: string, event: string, payload: unknown) => void;

export interface OrchestratorAPIOptions extends FakeRuntimeOptions {
  postgresDsn?: string;
}

export class OrchestratorAPI {
  private runbooks: RunbookStore = {};
  private runs: Map<string, RunRecord> = new Map();
  private listeners: Set<RunEventListener> = new Set();
  private pgStore?: PostgresOrchestratorStore;
  private shuttingDown = false;
  private serviceGraphsProvider?: () => TopologyGraph[];
  private readonly replicaId = `orch-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  public readonly runtime: InMemoryRuntime;

  constructor(opts: OrchestratorAPIOptions = { asyncApprovals: true, useWallClock: true }) {
    this.runtime = new InMemoryRuntime(opts);
    if (opts.postgresDsn) {
      this.pgStore = new PostgresOrchestratorStore(opts.postgresDsn);
    }
    const snap = this.runtime.store.loadSnapshot();
    if (snap) {
      this.applySnapshot(snap);
    }
  }

  attachServiceGraphsProvider(provider: () => TopologyGraph[]): void {
    this.serviceGraphsProvider = provider;
  }

  getRestoredServiceGraphs(): TopologyGraph[] {
    return this.restoredServiceGraphs;
  }
  private restoredServiceGraphs: TopologyGraph[] = [];

  /** Initializes optional PostgreSQL store and resumes any pending workflows. */
  async init(): Promise<void> {
    if (!this.pgStore) return;
    await this.pgStore.migrate();
    const auditRows = await this.pgStore.loadAudit();
    if (auditRows.length > 0) {
      this.runtime.store.replaceAuditLog(auditRows);
    }
    const snap = await this.pgStore.loadSnapshot();
    if (snap) {
      this.applySnapshot(snap);
    }
  }

  private applySnapshot(snap: PersistedSnapshot): void {
    for (const rb of snap.runbooks ?? []) {
      this.runbooks[rb.id] = rb;
    }
    for (const p of snap.principals ?? []) {
      this.runtime.registerPrincipal(p);
    }
    this.runtime.importAllFreezes(snap.frozenCIs ?? []);
    this.runtime.importRunHistory(snap.runHistory ?? {});
    if (snap.serviceGraphs && snap.serviceGraphs.length > 0) {
      this.restoredServiceGraphs = snap.serviceGraphs;
    }
    for (const r of snap.runs ?? []) {
      const rb = this.runbooks[r.runbookId];
      if (!rb) continue;
      const req: RunRequest = {
        runId: r.runId,
        tenantId: r.tenantId,
        runbook: rb,
        targetCi: r.targetCi,
        params: r.params ?? {},
        triggeredBy: r.triggeredBy ?? 'auto',
        groupId: r.groupId,
      };
      if (r.state === 'pending_approval') {
        const deadline = r.deadlineMs ?? this.runtime.now() + rb.approval.timeoutMs;
        const rec: RunRecord = { request: req, state: 'pending_approval', deadlineMs: deadline };
        this.runs.set(r.runId, rec);
        rec.promise = runRunbook(this.runtime, req, { resumeApprovalDeadline: deadline }).then((result) => {
          if (this.shuttingDown) {
            return result;
          }
          rec.result = result;
          rec.state = result.state;
          this.persistSnapshot();
          this.emitEvent(req.tenantId, 'run.updated', this.toStatusView(rec));
          return result;
        });
      } else {
        const result: RunResult | undefined =
          r.state === 'running'
            ? undefined
            : {
                runId: r.runId,
                state: r.state as RunResult['state'],
                reason: r.reason,
                approvedBy: r.approvedBy,
                completedSteps: r.completedSteps ?? [],
                rolledBackSteps: r.rolledBackSteps ?? [],
              };
        this.runs.set(r.runId, {
          request: req,
          state: r.state as ActiveRunState,
          deadlineMs: r.deadlineMs,
          result,
        });
      }
    }
  }

  private buildSnapshot(): PersistedSnapshot {
    return {
      runbooks: Object.values(this.runbooks),
      principals: this.runtime.listPrincipals(),
      frozenCIs: this.runtime.exportAllFreezes(),
      runHistory: this.runtime.exportRunHistory(),
      serviceGraphs: this.serviceGraphsProvider ? this.serviceGraphsProvider() : this.restoredServiceGraphs,
      runs: Array.from(this.runs.values()).map((rec) => {
        const view = this.toStatusView(rec);
        return {
          runId: view.runId,
          tenantId: view.tenantId,
          runbookId: view.runbookId,
          targetCi: view.targetCi,
          params: rec.request.params,
          triggeredBy: rec.request.triggeredBy,
          groupId: rec.request.groupId,
          deadlineMs: rec.deadlineMs,
          state: view.state,
          reason: view.reason,
          approvedBy: view.approvedBy,
          completedSteps: view.completedSteps,
          rolledBackSteps: view.rolledBackSteps,
        };
      }),
    };
  }

  saveStateSnapshot(): void {
    this.persistSnapshot();
  }

  private persistSnapshot(): void {
    const snap = this.buildSnapshot();
    this.runtime.store.saveSnapshot(snap);
    if (this.pgStore) {
      this.pgStore.saveSnapshot(snap).catch((err) => {
        console.warn(`Postgres snapshot save failed: ${(err as Error).message}`);
      });
    }
  }

  subscribe(fn: RunEventListener): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  private emitEvent(tenantId: string, event: string, payload: unknown): void {
    for (const fn of this.listeners) {
      fn(tenantId, event, payload);
    }
  }

  upsertRunbook(rb: Runbook): Runbook {
    if (!rb || !rb.id || !rb.name) {
      throw new Error('runbook id and name are required');
    }
    this.runbooks[rb.id] = rb;
    this.persistSnapshot();
    if (this.pgStore) {
      this.pgStore.saveRunbook(rb).catch(() => {});
    }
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
    this.persistSnapshot();
  }

  listPrincipals(tenantId?: string): Principal[] {
    return this.runtime.listPrincipals(tenantId);
  }

  setChangeFreeze(tenantId: string, ciId: string, frozen: boolean): void {
    this.runtime.setChangeFreeze(tenantId, ciId, frozen);
    this.persistSnapshot();
  }

  listChangeFreezes(tenantId?: string): string[] {
    return this.runtime.listChangeFreezes(tenantId);
  }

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

    if (this.pgStore) {
      const acquired = await this.pgStore.tryAcquireLease(`run:${req.runId}`, this.replicaId, 60_000).catch(() => true);
      if (!acquired) {
        throw new Error(`run '${req.runId}' lease held by another orchestrator replica`);
      }
    }
    const deadlineMs = needsApproval ? this.runtime.now() + rb.approval.timeoutMs : undefined;
    const record: RunRecord = {
      request: authoritativeReq,
      state: needsApproval ? 'pending_approval' : 'running',
      deadlineMs,
    };
    this.runs.set(req.runId, record);

    const prevAuditLen = this.runtime.log.length;
    const flushNewAuditToPg = () => {
      if (!this.pgStore) return;
      for (const entry of this.runtime.log.slice(prevAuditLen)) {
        this.pgStore.appendAudit(entry).catch(() => {});
      }
    };

    const runPromise = runRunbook(this.runtime, authoritativeReq).then((result) => {
      if (this.shuttingDown) {
        return result;
      }
      record.result = result;
      record.state = result.state;
      if (result.state === 'succeeded' || result.state === 'failed' || result.state === 'rolled_back' || result.state === 'rollback_failed') {
        if (!needsApproval) {
          this.runtime.recordRunExecution(req.tenantId, rb.id, req.targetCi.id);
        }
      }
      this.persistSnapshot();
      flushNewAuditToPg();
      if (this.pgStore) {
        this.pgStore.releaseLease(`run:${req.runId}`, this.replicaId).catch(() => {});
      }
      this.emitEvent(req.tenantId, 'run.updated', this.toStatusView(record));
      return result;
    });
    record.promise = runPromise;

    if (needsApproval) {
      await Promise.race([
        runPromise.then((res) => ({ done: true as const, res })),
        new Promise<{ done: false }>((resolve) => setTimeout(() => resolve({ done: false }), 25)),
      ]);
      const view = this.toStatusView(record);
      this.persistSnapshot();
      this.emitEvent(req.tenantId, 'run.updated', view);
      return view;
    }

    await runPromise;
    return this.toStatusView(record);
  }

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
    if (this.pgStore) {
      const okLease = await this.pgStore.tryAcquireLease(`decide:${runId}:${decision.approverId}`, this.replicaId, 15_000).catch(() => true);
      if (!okLease) return false;
    }
    this.runtime.queueDecisionForRun(runId, decision);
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

  getAudit(runId?: string, tenantId?: string, limit?: number): ChainedAuditEntry[] {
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

  verifyAuditChain() {
    return this.runtime.verifyAuditChain();
  }

  shutdown(): void {
    this.shuttingDown = true;
    this.persistSnapshot();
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
