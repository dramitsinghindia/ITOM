// ts/orchestrator/runtime.ts - in-memory Runtime implementation for the
// orchestrator. Suitable for local demos and tests; swap in Temporal or another
// durable execution engine for production.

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

export interface FakeRuntimeOptions {
  decisions?: Decision[];
  fail?: string[];
  recent?: number;
  clock?: number;
  people?: Record<string, Principal>;
  allowListedActions?: string[];
  signatureValid?: boolean;
  changeFreeze?: boolean;
}

export class InMemoryRuntime implements Runtime {
  private clock: number;
  private decisions: Decision[];
  private people: Map<string, Principal>;
  private allowListed: Set<string>;
  private signatureValid: boolean;
  private changeFreeze: boolean;
  private recentCount: number;
  public readonly log: AuditEntry[];
  public readonly calls: { key: string; call: ActionCall }[];

  constructor(opts: FakeRuntimeOptions = {}) {
    this.clock = opts.clock ?? 1_000_000;
    this.decisions = [...(opts.decisions ?? [])];
    const peopleList = opts.people
      ? Object.values(opts.people)
      : [
          { id: 'alice', tenantId: 't1', roles: ['runbook:execute'] },
          { id: 'lead', tenantId: 't1', roles: ['sre_lead'] },
          { id: 'mallory', tenantId: 't2', roles: ['sre_lead'] },
        ];
    this.people = new Map(peopleList.map((p) => [p.id, p]));
    this.allowListed = new Set(opts.allowListedActions ?? [
      'k8s.rollout_restart',
      'k8s.rollout_undo',
      'alert.wait_clear',
    ]);
    this.signatureValid = opts.signatureValid ?? true;
    this.changeFreeze = opts.changeFreeze ?? false;
    this.recentCount = opts.recent ?? 0;
    this.failKeys = opts.fail ?? [];
    this.log = [];
    this.calls = [];
  }

  now(): number {
    return this.clock;
  }

  async verifySignature(_rb: Runbook): Promise<boolean> {
    return this.signatureValid;
  }

  async allowedActions(_tenantId: string): Promise<Set<string>> {
    return new Set(this.allowListed);
  }

  async recentRunCount(
    _tenantId: string,
    _runbookId: string,
    _ciId: string,
    _sinceMs: number,
  ): Promise<number> {
    return this.recentCount;
  }

  async inChangeFreeze(_tenantId: string, _ciId: string): Promise<boolean> {
    return this.changeFreeze;
  }

  async lookupPrincipal(_tenantId: string, id: string): Promise<Principal | null> {
    return this.people.get(id) ?? null;
  }

  async requestApproval(_req: RunRequest, _approverRoles: string[], _deadline: number): Promise<void> {
    // no-op in fake
  }

  async waitForDecision(_runId: string, timeoutMs: number): Promise<Decision | null> {
    const d = this.decisions.shift();
    if (!d) {
      this.clock += timeoutMs;
      return null;
    }
    this.clock += 1000;
    return d;
  }

  async executeStep(
    _tenantId: string,
    _runId: string,
    key: string,
    call: ActionCall,
    _timeoutMs: number,
  ): Promise<StepResult> {
    this.calls.push({ key, call });
    if (this.failKeys.includes(key)) {
      return { ok: false, error: 'boom' };
    }
    return { ok: true };
  }

  async audit(entry: AuditEntry): Promise<void> {
    this.log.push(entry);
  }

  // Test-only helpers
  setClock(t: number) { this.clock = t; }
  advance(ms: number) { this.clock += ms; }
  queueDecision(d: Decision) { this.decisions.push(d); }
  setFail(keys: string[]) { this.failKeys = keys; }
  private failKeys: string[] = [];
}
