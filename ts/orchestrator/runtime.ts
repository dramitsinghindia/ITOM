// ts/orchestrator/runtime.ts - Runtime implementations for the orchestrator.
// Supports deterministic unit tests, asynchronous HTTP approvals, HMAC & Ed25519
// runbook signatures, hash-chained durable audit logs, pluggable action
// executors, and notifications.

import * as crypto from 'crypto';
import {
  Runtime,
  Runbook,
  RunRequest,
  Principal,
  Decision,
  StepResult,
  ActionCall,
  AuditEntry,
} from './orchestrator';
import { DurableStore, ChainedAuditEntry } from './durable-store';
import { ActionExecutorRegistry, ExecutorConfig } from './executors';

export interface FakeRuntimeOptions {
  decisions?: Decision[];
  fail?: string[];
  recent?: number;
  clock?: number;
  people?: Record<string, Principal>;
  allowListedActions?: string[];
  signatureValid?: boolean;
  signingSecret?: string;
  ed25519PublicKey?: string;
  changeFreeze?: boolean;
  asyncApprovals?: boolean;
  useWallClock?: boolean;
  dataDir?: string;
  auditSinkUrl?: string;
  executorConfig?: ExecutorConfig;
}

function canonicalRunbookPayload(rb: Omit<Runbook, 'signature'>): string {
  return JSON.stringify({
    id: rb.id,
    name: rb.name,
    version: rb.version,
    risk: rb.risk,
    parameters: rb.parameters,
    approval: rb.approval,
    maxRunsPerCiPerHour: rb.maxRunsPerCiPerHour,
    steps: rb.steps,
  });
}

export function signRunbook(rb: Omit<Runbook, 'signature'>, secret: string): string {
  return crypto.createHmac('sha256', secret).update(canonicalRunbookPayload(rb)).digest('hex');
}

export function signRunbookEd25519(rb: Omit<Runbook, 'signature'>, privateKeyPem: string): string {
  const sig = crypto.sign(null, Buffer.from(canonicalRunbookPayload(rb)), privateKeyPem);
  return 'ed25519:' + sig.toString('base64');
}

export function verifyRunbookEd25519(rb: Runbook, publicKeyPem: string): boolean {
  if (!rb.signature.startsWith('ed25519:')) return false;
  try {
    const sig = Buffer.from(rb.signature.slice('ed25519:'.length), 'base64');
    return crypto.verify(null, Buffer.from(canonicalRunbookPayload(rb)), publicKeyPem, sig);
  } catch {
    return false;
  }
}

export class InMemoryRuntime implements Runtime {
  private clock: number;
  private readonly useWallClock: boolean;
  private readonly asyncApprovals: boolean;
  private decisions: Decision[];
  private runDecisions: Map<string, Decision[]> = new Map();
  private pendingWaiters: Map<string, { resolve: (d: Decision | null) => void; timer: NodeJS.Timeout }> = new Map();
  private people: Map<string, Principal>;
  private allowListedByTenant: Map<string, Set<string>> = new Map();
  private defaultAllowListed: Set<string>;
  private signatureValid: boolean;
  private signingSecret?: string;
  private ed25519PublicKey?: string;
  private changeFreeze: boolean;
  private frozenCIs: Set<string> = new Set();
  private recentCountOverride?: number;
  private runHistory: Map<string, number[]> = new Map();
  private failKeys: string[] = [];
  public readonly store: DurableStore;
  public readonly executors: ActionExecutorRegistry;
  public readonly calls: { key: string; call: ActionCall }[] = [];

  constructor(opts: FakeRuntimeOptions = {}) {
    this.useWallClock = opts.useWallClock ?? false;
    this.asyncApprovals = opts.asyncApprovals ?? false;
    this.clock = opts.clock ?? (this.useWallClock ? Date.now() : 1_000_000);
    this.decisions = [...(opts.decisions ?? [])];
    const peopleList: Principal[] = opts.people
      ? Object.values(opts.people)
      : [
          { id: 'alice', tenantId: 't1', roles: ['runbook:execute'] },
          { id: 'alice-default', tenantId: 'default', roles: ['runbook:execute'] },
          { id: 'operator', tenantId: 'default', roles: ['runbook:execute', 'sre_lead'] },
          { id: 'lead', tenantId: 't1', roles: ['sre_lead'] },
          { id: 'lead-default', tenantId: 'default', roles: ['sre_lead'] },
          { id: 'mallory', tenantId: 't2', roles: ['sre_lead'] },
        ];
    this.people = new Map(peopleList.map((p) => [`${p.tenantId}:${p.id}`, p]));
    this.defaultAllowListed = new Set(opts.allowListedActions ?? [
      'k8s.rollout_restart',
      'k8s.rollout_undo',
      'alert.wait_clear',
      'slo.verify',
      'service.drain',
      'service.undrain',
      'cache.flush',
      'db.failover_verify',
      'catalog.fulfill',
      'http.webhook',
    ]);
    this.signatureValid = opts.signatureValid ?? true;
    this.signingSecret = opts.signingSecret;
    this.ed25519PublicKey = opts.ed25519PublicKey;
    this.changeFreeze = opts.changeFreeze ?? false;
    this.recentCountOverride = opts.recent;
    this.failKeys = opts.fail ?? [];
    this.store = new DurableStore(opts.dataDir, opts.auditSinkUrl);
    this.executors = new ActionExecutorRegistry(opts.executorConfig);
  }

  get log(): ChainedAuditEntry[] {
    return this.store.auditLog;
  }

  now(): number {
    return this.useWallClock ? Date.now() : this.clock;
  }

  async verifySignature(rb: Runbook): Promise<boolean> {
    if (this.ed25519PublicKey && rb.signature.startsWith('ed25519:')) {
      return verifyRunbookEd25519(rb, this.ed25519PublicKey);
    }
    if (this.signingSecret) {
      const expected = signRunbook(rb, this.signingSecret);
      if (rb.signature.length !== expected.length) return false;
      return crypto.timingSafeEqual(Buffer.from(rb.signature), Buffer.from(expected));
    }
    if (this.ed25519PublicKey) {
      return verifyRunbookEd25519(rb, this.ed25519PublicKey);
    }
    return this.signatureValid && rb.signature.trim().length > 0;
  }

  async allowedActions(tenantId: string): Promise<Set<string>> {
    const tenantSet = this.allowListedByTenant.get(tenantId);
    return new Set(tenantSet ?? this.defaultAllowListed);
  }

  setAllowedActions(tenantId: string, actions: string[]): void {
    this.allowListedByTenant.set(tenantId, new Set(actions));
  }

  async recentRunCount(
    tenantId: string,
    runbookId: string,
    ciId: string,
    sinceMs: number,
  ): Promise<number> {
    if (this.recentCountOverride !== undefined) {
      return this.recentCountOverride;
    }
    const key = `${tenantId}:${runbookId}:${ciId}`;
    const timestamps = this.runHistory.get(key) ?? [];
    const active = timestamps.filter((t) => t >= sinceMs);
    this.runHistory.set(key, active);
    return active.length;
  }

  recordRunExecution(tenantId: string, runbookId: string, ciId: string): void {
    const key = `${tenantId}:${runbookId}:${ciId}`;
    const list = this.runHistory.get(key) ?? [];
    list.push(this.now());
    this.runHistory.set(key, list);
  }

  exportRunHistory(): Record<string, number[]> {
    const out: Record<string, number[]> = {};
    for (const [k, v] of this.runHistory.entries()) {
      out[k] = [...v];
    }
    return out;
  }

  importRunHistory(hist: Record<string, number[]>): void {
    for (const [k, v] of Object.entries(hist ?? {})) {
      this.runHistory.set(k, [...v]);
    }
  }

  async inChangeFreeze(tenantId: string, ciId: string): Promise<boolean> {
    return this.changeFreeze || this.frozenCIs.has(`${tenantId}:${ciId}`);
  }

  setChangeFreeze(tenantId: string, ciId: string, frozen: boolean): void {
    const key = `${tenantId}:${ciId}`;
    if (frozen) this.frozenCIs.add(key);
    else this.frozenCIs.delete(key);
  }

  listChangeFreezes(tenantId?: string): string[] {
    const out: string[] = [];
    for (const key of this.frozenCIs) {
      const idx = key.indexOf(':');
      const t = key.slice(0, idx);
      const ci = key.slice(idx + 1);
      if (!tenantId || t === tenantId) {
        out.push(ci);
      }
    }
    return out;
  }

  exportAllFreezes(): string[] {
    return Array.from(this.frozenCIs);
  }

  importAllFreezes(keys: string[]): void {
    for (const k of keys ?? []) {
      this.frozenCIs.add(k);
    }
  }

  registerPrincipal(p: Principal): void {
    this.people.set(`${p.tenantId}:${p.id}`, p);
  }

  listPrincipals(tenantId?: string): Principal[] {
    const out: Principal[] = [];
    for (const p of this.people.values()) {
      if (!tenantId || p.tenantId === tenantId) {
        out.push({ ...p, roles: [...p.roles] });
      }
    }
    return out;
  }

  async lookupPrincipal(tenantId: string, id: string): Promise<Principal | null> {
    const exact = this.people.get(`${tenantId}:${id}`);
    if (exact) return exact;
    for (const p of this.people.values()) {
      if (p.id === id) return p;
    }
    return null;
  }

  async requestApproval(req: RunRequest, approverRoles: string[], deadline: number): Promise<void> {
    this.recordRunExecution(req.tenantId, req.runbook.id, req.targetCi.id);
    await this.executors.notify('approval.requested', {
      tenantId: req.tenantId,
      runId: req.runId,
      runbookId: req.runbook.id,
      targetCi: req.targetCi,
      approverRoles,
      deadline,
    });
  }

  async waitForDecision(runId: string, timeoutMs: number): Promise<Decision | null> {
    const perRun = this.runDecisions.get(runId);
    if (perRun && perRun.length > 0) {
      const d = perRun.shift()!;
      if (!this.useWallClock) this.clock += 1000;
      return d;
    }
    const global = this.decisions.shift();
    if (global) {
      if (!this.useWallClock) this.clock += 1000;
      return global;
    }
    if (!this.asyncApprovals) {
      if (!this.useWallClock) this.clock += timeoutMs;
      return null;
    }
    return new Promise<Decision | null>((resolve) => {
      const timer = setTimeout(() => {
        this.pendingWaiters.delete(runId);
        resolve(null);
      }, Math.max(1, timeoutMs));
      this.pendingWaiters.set(runId, { resolve, timer });
    });
  }

  async executeStep(
    tenantId: string,
    runId: string,
    key: string,
    call: ActionCall,
    timeoutMs: number,
  ): Promise<StepResult> {
    this.calls.push({ key, call });
    if (this.failKeys.includes(key)) {
      return { ok: false, error: 'boom' };
    }
    return this.executors.execute(tenantId, runId, key, call, timeoutMs);
  }

  async audit(entry: AuditEntry): Promise<void> {
    this.store.appendAudit(entry);
    if (entry.event === 'run.failed' || entry.event === 'run.rollback_failed') {
      await this.executors.notify(entry.event, {
        tenantId: entry.tenantId,
        runId: entry.runId,
        actor: entry.actor,
        detail: entry.detail,
      });
    }
  }

  verifyAuditChain() {
    return this.store.verifyAudit();
  }

  setClock(t: number) { this.clock = t; }
  advance(ms: number) { this.clock += ms; }
  queueDecision(d: Decision) { this.decisions.push(d); }
  queueDecisionForRun(runId: string, d: Decision) {
    const waiter = this.pendingWaiters.get(runId);
    if (waiter) {
      clearTimeout(waiter.timer);
      this.pendingWaiters.delete(runId);
      waiter.resolve(d);
      return;
    }
    const list = this.runDecisions.get(runId) ?? [];
    list.push(d);
    this.runDecisions.set(runId, list);
  }
  cancelPendingWaiters() {
    for (const [runId, waiter] of this.pendingWaiters.entries()) {
      clearTimeout(waiter.timer);
      waiter.resolve(null);
      this.pendingWaiters.delete(runId);
    }
  }
  setFail(keys: string[]) { this.failKeys = keys; }
}
