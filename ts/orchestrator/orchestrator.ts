// orchestrator.ts - safe runbook execution with RBAC, approval gates and rollback.
//
// The orchestration logic is a pure async function over a Runtime port. In
// production the Runtime is implemented inside a Temporal workflow (activities
// for side effects, a signal for approval decisions), which makes every step
// durable and retryable. In tests it is an in-memory fake.

export type Risk = 'low' | 'medium' | 'high' | 'critical';
export type RunState =
  | 'rejected' | 'aborted' | 'succeeded' | 'failed' | 'rolled_back' | 'rollback_failed';
export type ParamType = 'k8s_name' | 'hostname' | 'integer' | 'identifier';

export interface Principal { id: string; tenantId: string; roles: string[] }

export interface ActionCall { action: string; args: Record<string, string> }

export interface Step extends ActionCall {
  id: string;
  timeoutMs: number;
  rollback?: ActionCall;
  /** What to do when this step fails. Default: rollback_all. */
  onFailure?: 'rollback_all' | 'abort' | 'continue';
}

export interface Runbook {
  id: string;
  name: string;
  version: number;
  risk: Risk;
  enabled: boolean;
  signature: string;
  parameters: { name: string; type: ParamType }[];
  approval: {
    requiredForRisk: Risk[];
    requiredForEnvironments: string[];
    approverRoles: string[];
    timeoutMs: number;
    /** Minimum distinct approvers required (defaults to 2 when twoPersonCritical is true on prod critical runs, else 1). */
    requiredApprovals?: number;
    /** Enforce 4-eyes / two-person approval for critical risk runbooks in prod. */
    twoPersonCritical?: boolean;
  };
  maxRunsPerCiPerHour: number;
  steps: Step[];
}

export interface RunRequest {
  runId: string;
  tenantId: string;
  runbook: Runbook;
  targetCi: { id: string; environment: string };
  params: Record<string, string>;
  /** A user, or 'auto' when the correlation engine triggered the run. */
  triggeredBy: Principal | 'auto';
  groupId?: string;
}

export interface Decision { approverId: string; approve: boolean; comment?: string }
export interface StepResult { ok: boolean; outputRef?: string; error?: string }

export interface AuditEntry {
  at: number; tenantId: string; runId: string; actor: string;
  event: string; detail?: Record<string, unknown>;
}

export interface Runtime {
  now(): number;
  verifySignature(rb: Runbook): Promise<boolean>;
  /** Actions this tenant has allow-listed, e.g. 'k8s.rollout_restart'. */
  allowedActions(tenantId: string): Promise<Set<string>>;
  recentRunCount(tenantId: string, runbookId: string, ciId: string, sinceMs: number): Promise<number>;
  inChangeFreeze(tenantId: string, ciId: string): Promise<boolean>;
  lookupPrincipal(tenantId: string, id: string): Promise<Principal | null>;
  requestApproval(req: RunRequest, approverRoles: string[], deadline: number): Promise<void>;
  /** Resolves with the next decision, or null when timeoutMs elapses. */
  waitForDecision(runId: string, timeoutMs: number): Promise<Decision | null>;
  /** Dispatches one action to the tenant's collector. Must be idempotent per (runId, stepKey). */
  executeStep(tenantId: string, runId: string, stepKey: string, call: ActionCall, timeoutMs: number): Promise<StepResult>;
  /** Append-only. A failed audit write fails the run: no record, no action. */
  audit(entry: AuditEntry): Promise<void>;
}

export interface RunResult {
  runId: string;
  state: RunState;
  reason?: string;
  approvedBy?: string;
  approvers?: string[];
  completedSteps: string[];
  rolledBackSteps: string[];
}

const PARAM_PATTERNS: Record<ParamType, RegExp> = {
  k8s_name: /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/,
  hostname: /^(?=.{1,253}$)([a-zA-Z0-9]([-a-zA-Z0-9]{0,61}[a-zA-Z0-9])?)(\.[a-zA-Z0-9]([-a-zA-Z0-9]{0,61}[a-zA-Z0-9])?)*$/,
  integer: /^-?\d{1,12}$/,
  identifier: /^[A-Za-z0-9_.:\/-]{1,128}$/,
};

const EXECUTE_ROLE = 'runbook:execute';

/** Validates parameters against the runbook's declared types. Unknown and missing names are errors. */
export function validateParams(rb: Runbook, params: Record<string, string>): string | null {
  const declared = new Map(rb.parameters.map((p) => [p.name, p.type]));
  for (const name of Object.keys(params)) {
    if (!declared.has(name)) return `unknown parameter '${name}'`;
  }
  for (const [name, type] of declared) {
    const value = params[name];
    if (value === undefined) return `missing parameter '${name}'`;
    if (!PARAM_PATTERNS[type].test(value)) return `parameter '${name}' is not a valid ${type}`;
  }
  return null;
}

/**
 * Substitutes {{name}} placeholders with validated parameter values. Values are
 * passed to the collector as structured arguments, never concatenated into a
 * shell command, so a validated value cannot change the command's shape.
 */
export function renderArgs(args: Record<string, string>, params: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [key, template] of Object.entries(args)) {
    out[key] = template.replace(/\{\{\s*([A-Za-z0-9_]+)\s*\}\}/g, (_m, name: string) => {
      const value = params[name];
      if (value === undefined) throw new Error(`step argument '${key}' references undeclared parameter '${name}'`);
      return value;
    });
  }
  return out;
}

export interface RunOptions {
  /** Resume a persisted pending_approval run from its stored approval deadline. */
  resumeApprovalDeadline?: number;
}

export async function runRunbook(rt: Runtime, req: RunRequest, opts: RunOptions = {}): Promise<RunResult> {
  const { runbook: rb, tenantId, runId } = req;
  const actor = req.triggeredBy === 'auto' ? 'auto' : req.triggeredBy.id;
  const result: RunResult = { runId, state: 'rejected', completedSteps: [], rolledBackSteps: [] };
  const audit = (event: string, detail?: Record<string, unknown>, who: string = actor) =>
    rt.audit({ at: rt.now(), tenantId, runId, actor: who, event, detail });
  const finish = async (state: RunState, reason?: string): Promise<RunResult> => {
    result.state = state;
    result.reason = reason;
    await audit(`run.${state}`, { reason, completed: result.completedSteps, rolledBack: result.rolledBackSteps });
    return result;
  };

  if (opts.resumeApprovalDeadline === undefined) {
    await audit('run.requested', {
      runbook: rb.name, version: rb.version, risk: rb.risk, ci: req.targetCi.id, params: req.params, groupId: req.groupId,
    });
  } else {
    await audit('run.resumed', { deadline: opts.resumeApprovalDeadline });
  }

  // ---- 1. Preflight: every check fails closed ----
  if (!runId || !tenantId || !req.targetCi?.id || !req.targetCi?.environment) {
    return finish('rejected', 'missing required run identifiers or target CI');
  }
  if (!rb.enabled) return finish('rejected', 'runbook is disabled');
  if (!Array.isArray(rb.steps) || rb.steps.length === 0) {
    return finish('rejected', 'runbook has no steps');
  }
  if (rb.maxRunsPerCiPerHour <= 0) {
    return finish('rejected', 'runbook maxRunsPerCiPerHour must be positive');
  }
  if (!(await rt.verifySignature(rb))) return finish('rejected', 'runbook signature is invalid');

  if (req.triggeredBy !== 'auto') {
    const p = req.triggeredBy;
    if (p.tenantId !== tenantId) return finish('rejected', 'requester belongs to another tenant');
    if (!p.roles.includes(EXECUTE_ROLE)) return finish('rejected', `requester lacks role ${EXECUTE_ROLE}`);
  }

  const allowed = await rt.allowedActions(tenantId);
  for (const step of rb.steps) {
    for (const call of [step, step.rollback]) {
      if (call && !allowed.has(call.action)) return finish('rejected', `action '${call.action}' is not allow-listed`);
    }
  }

  const paramError = validateParams(rb, req.params);
  if (paramError) return finish('rejected', paramError);

  let rendered: { step: Step; call: ActionCall; rollback?: ActionCall }[];
  try {
    rendered = rb.steps.map((step) => ({
      step,
      call: { action: step.action, args: renderArgs(step.args, req.params) },
      rollback: step.rollback && { action: step.rollback.action, args: renderArgs(step.rollback.args, req.params) },
    }));
  } catch (e) {
    return finish('rejected', (e as Error).message);
  }

  const recent = await rt.recentRunCount(tenantId, rb.id, req.targetCi.id, rt.now() - 3_600_000);
  if (recent >= rb.maxRunsPerCiPerHour) return finish('rejected', 'rate limit: too many runs on this CI in the last hour');

  if (await rt.inChangeFreeze(tenantId, req.targetCi.id)) return finish('rejected', 'CI is under a change freeze');

  // ---- 2. Approval gate ----
  const needsApproval =
    rb.approval.requiredForRisk.includes(rb.risk) ||
    rb.approval.requiredForEnvironments.includes(req.targetCi.environment);

  if (needsApproval) {
    const deadline = opts.resumeApprovalDeadline ?? rt.now() + rb.approval.timeoutMs;
    if (opts.resumeApprovalDeadline === undefined) {
      await audit('approval.requested', { approverRoles: rb.approval.approverRoles, deadline });
      await rt.requestApproval(req, rb.approval.approverRoles, deadline);
    }

    const requiredApprovals = Math.max(
      1,
      rb.approval.requiredApprovals ??
        (rb.approval.twoPersonCritical && rb.risk === 'critical' && req.targetCi.environment === 'prod' ? 2 : 1),
    );
    const approvers: string[] = [];
    while (approvers.length < requiredApprovals) {
      const remaining = deadline - rt.now();
      const decision = remaining > 0 ? await rt.waitForDecision(runId, remaining) : null;
      if (decision === null) return finish('aborted', 'approval timed out');

      // Re-check the approver at decision time; roles may have changed since the request.
      const approver = await rt.lookupPrincipal(tenantId, decision.approverId);
      const problem =
        approver === null ? 'unknown approver'
        : approver.tenantId !== tenantId ? 'approver belongs to another tenant'
        : approver.id === actor ? 'requester cannot approve their own run'
        : approvers.includes(approver.id) ? 'approver already approved this run (two-person rule requires distinct approvers)'
        : !approver.roles.some((r) => rb.approval.approverRoles.includes(r)) ? 'approver lacks an approver role'
        : null;
      if (problem) {
        await audit('approval.invalid', { problem }, decision.approverId);
        continue; // ignore and keep waiting until the deadline
      }
      if (!decision.approve) {
        await audit('approval.denied', { comment: decision.comment }, decision.approverId);
        return finish('aborted', 'approval denied');
      }
      approvers.push(decision.approverId);
      await audit('approval.granted', { comment: decision.comment, approvals: approvers.length, required: requiredApprovals }, decision.approverId);
    }
    result.approvers = approvers;
    result.approvedBy = approvers.join(',');
  }

  // ---- 3. Execute, keeping a stack of rollback actions ----
  const undo: { stepId: string; call: ActionCall; timeoutMs: number }[] = [];
  for (const { step, call, rollback } of rendered) {
    await audit('step.started', { step: step.id, action: call.action, args: call.args });
    let res: StepResult;
    try {
      res = await rt.executeStep(tenantId, runId, step.id, call, step.timeoutMs);
    } catch (e) {
      res = { ok: false, error: (e as Error).message };
    }
    await audit(res.ok ? 'step.succeeded' : 'step.failed', { step: step.id, outputRef: res.outputRef, error: res.error });

    if (res.ok) {
      result.completedSteps.push(step.id);
      if (rollback) undo.push({ stepId: step.id, call: rollback, timeoutMs: step.timeoutMs });
      continue;
    }

    const policy = step.onFailure ?? 'rollback_all';
    if (policy === 'continue') continue;
    if (policy === 'abort') return finish('failed', `step '${step.id}' failed: ${res.error ?? 'unknown error'}`);

    // ---- 4. Roll back completed steps, newest first ----
    for (const u of [...undo].reverse()) {
      await audit('rollback.started', { step: u.stepId, action: u.call.action });
      let r: StepResult;
      try {
        r = await rt.executeStep(tenantId, runId, `${u.stepId}:rollback`, u.call, u.timeoutMs);
      } catch (e) {
        r = { ok: false, error: (e as Error).message };
      }
      await audit(r.ok ? 'rollback.succeeded' : 'rollback.failed', { step: u.stepId, error: r.error });
      if (!r.ok) {
        // Stop here: continuing past a failed rollback could make things worse. A human takes over.
        return finish('rollback_failed', `rollback of '${u.stepId}' failed after step '${step.id}' failed`);
      }
      result.rolledBackSteps.push(u.stepId);
    }
    return finish('rolled_back', `step '${step.id}' failed: ${res.error ?? 'unknown error'}`);
  }

  return finish('succeeded');
}
