import { runRunbook, Runtime, Runbook, RunRequest, Principal, Decision, AuditEntry, StepResult, ActionCall } from './orchestrator';

function check(cond: boolean, msg: string) { if (!cond) throw new Error('FAIL: ' + msg); }

const alice: Principal = { id: 'alice', tenantId: 't1', roles: ['runbook:execute'] };
const lead: Principal = { id: 'lead', tenantId: 't1', roles: ['sre_lead'] };
const outsider: Principal = { id: 'mallory', tenantId: 't2', roles: ['sre_lead'] };

const rb: Runbook = {
  id: 'rb1', name: 'restart-deployment', version: 7, risk: 'medium', enabled: true, signature: 'sig',
  parameters: [{ name: 'namespace', type: 'k8s_name' }, { name: 'deployment', type: 'k8s_name' }],
  approval: { requiredForRisk: ['high', 'critical'], requiredForEnvironments: ['prod'], approverRoles: ['sre_lead'], timeoutMs: 900_000 },
  maxRunsPerCiPerHour: 2,
  steps: [
    { id: 'restart', action: 'k8s.rollout_restart', args: { ns: '{{namespace}}', name: '{{deployment}}' }, timeoutMs: 300_000,
      rollback: { action: 'k8s.rollout_undo', args: { ns: '{{namespace}}', name: '{{deployment}}' } } },
    { id: 'verify', action: 'alert.wait_clear', args: {}, timeoutMs: 600_000 },
  ],
};

interface Fake extends Runtime { log: AuditEntry[]; calls: { key: string; call: ActionCall }[] }

function fake(opts: { decisions?: Decision[]; fail?: string[]; recent?: number } = {}): Fake {
  let clock = 1_000_000;
  const decisions = [...(opts.decisions ?? [])];
  const people = new Map([alice, lead, outsider].map((p) => [p.id, p]));
  const f: Fake = {
    log: [], calls: [],
    now: () => clock,
    verifySignature: async (r) => r.signature === 'sig',
    allowedActions: async () => new Set(['k8s.rollout_restart', 'k8s.rollout_undo', 'alert.wait_clear']),
    recentRunCount: async () => opts.recent ?? 0,
    inChangeFreeze: async () => false,
    lookupPrincipal: async (_t, id) => people.get(id) ?? null,
    requestApproval: async () => {},
    waitForDecision: async (_id, timeoutMs) => {
      const d = decisions.shift();
      if (!d) { clock += timeoutMs; return null; }
      clock += 1000;
      return d;
    },
    executeStep: async (_t, _r, key, call): Promise<StepResult> => {
      f.calls.push({ key, call });
      return opts.fail?.includes(key) ? { ok: false, error: 'boom' } : { ok: true };
    },
    audit: async (e) => { f.log.push(e); },
  };
  return f;
}

const req = (over: Partial<RunRequest> = {}): RunRequest => ({
  runId: 'run1', tenantId: 't1', runbook: rb, targetCi: { id: 'ci1', environment: 'staging' },
  params: { namespace: 'shop', deployment: 'cart' }, triggeredBy: alice, ...over,
});
const events = (f: Fake) => f.log.map((e) => e.event);

async function main() {
  // Happy path, no approval needed in staging.
  let f = fake();
  let r = await runRunbook(f, req());
  check(r.state === 'succeeded' && r.completedSteps.length === 2, 'happy path');
  check(f.calls[0].call.args.ns === 'shop', 'params rendered');

  // Injection attempt is rejected before anything runs.
  f = fake();
  r = await runRunbook(f, req({ params: { namespace: 'shop; rm -rf /', deployment: 'cart' } }));
  check(r.state === 'rejected' && f.calls.length === 0, 'bad param rejected');

  // RBAC: requester without the execute role.
  f = fake();
  r = await runRunbook(f, req({ triggeredBy: { ...alice, roles: [] } }));
  check(r.state === 'rejected' && f.calls.length === 0, 'rbac');

  // Tampered runbook.
  f = fake();
  r = await runRunbook(f, req({ runbook: { ...rb, signature: 'forged' } }));
  check(r.state === 'rejected', 'signature');

  // Rate limit.
  f = fake({ recent: 2 });
  r = await runRunbook(f, req());
  check(r.state === 'rejected' && /rate limit/.test(r.reason!), 'rate limit');

  // Prod needs approval: self-approval and cross-tenant approval are ignored, the lead's counts.
  f = fake({ decisions: [
    { approverId: 'alice', approve: true }, { approverId: 'mallory', approve: true }, { approverId: 'lead', approve: true },
  ] });
  r = await runRunbook(f, req({ targetCi: { id: 'ci1', environment: 'prod' } }));
  check(r.state === 'succeeded' && r.approvedBy === 'lead', 'approval by lead');
  check(events(f).filter((e) => e === 'approval.invalid').length === 2, 'two invalid approvals audited');

  // Approval timeout aborts with nothing executed.
  f = fake();
  r = await runRunbook(f, req({ targetCi: { id: 'ci1', environment: 'prod' } }));
  check(r.state === 'aborted' && f.calls.length === 0, 'timeout aborts');

  // Denied.
  f = fake({ decisions: [{ approverId: 'lead', approve: false }] });
  r = await runRunbook(f, req({ targetCi: { id: 'ci1', environment: 'prod' } }));
  check(r.state === 'aborted' && f.calls.length === 0, 'denied aborts');

  // Verify fails -> restart is rolled back.
  f = fake({ fail: ['verify'] });
  r = await runRunbook(f, req());
  check(r.state === 'rolled_back' && r.rolledBackSteps[0] === 'restart', 'rollback');
  check(f.calls.map((c) => c.key).join(',') === 'restart,verify,restart:rollback', 'rollback order');

  // Rollback itself fails -> stop and hand to a human.
  f = fake({ fail: ['verify', 'restart:rollback'] });
  r = await runRunbook(f, req());
  check(r.state === 'rollback_failed', 'rollback failure surfaces');

  // Every run starts and ends with an audit entry.
  check(events(f)[0] === 'run.requested' && events(f).at(-1) === 'run.rollback_failed', 'audit bookends');
  console.log('all orchestrator checks passed');
}
main().catch((e) => { console.error(e.message); throw e; });
