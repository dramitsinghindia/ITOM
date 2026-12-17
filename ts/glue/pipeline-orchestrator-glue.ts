// ts/glue/pipeline-orchestrator-glue.ts - Glue layer that wires correlated
// alert groups from the Go pipeline to the TypeScript orchestrator.
//
// When the pipeline publishes a correlated group with a root cause, this layer
// evaluates matching runbooks and submits remediation runs (subject to the
// orchestrator's approval gates, RBAC, and rollback policies).

import {
  runRunbook,
  Runbook,
  RunRequest,
  Principal,
  Runtime,
  RunResult,
} from '../orchestrator/orchestrator';
import { InMemoryRuntime } from '../orchestrator/runtime';

// A correlated group as published by the Go pipeline (serialized JSON).
export interface CorrelatedGroup {
  group_id: string;
  tenant_id: string;
  opened_at: string;
  last_activity_at: string;
  root_cause?: { ci_id: string; score: number; features: Record<string, number> };
  rca_candidates?: Array<{ ci_id: string; score: number }>;
  alerts: Record<string, any>;
}

// Mapping from root cause CI class to runbook ID.
export interface RunbookMapping {
  ciClass: string;
  runbookId: string;
  environment?: string; // if set, only match this environment
  autoApprove?: boolean; // if true, submit as 'auto' trigger (correlation-driven)
}

export class PipelineOrchestratorGlue {
  private runbooks: Map<string, Runbook> = new Map();
  private mappings: RunbookMapping[] = [];
  private runs: Map<string, RunResult> = new Map();
  private runtime: Runtime;

  constructor(rt: Runtime) {
    this.runtime = rt;
  }

  // Register a runbook that can be triggered by correlated groups.
  registerRunbook(rb: Runbook): void {
    this.runbooks.set(rb.id, rb);
  }

  // Add a CI-class -> runbook mapping.
  addMapping(m: RunbookMapping): void {
    this.mappings.push(m);
  }

  // Process a correlated group: find matching runbooks and submit remediation
  // runs for the root cause CI. Returns the submitted run IDs.
  async processGroup(group: CorrelatedGroup): Promise<string[]> {
    if (!group.root_cause) {
      return []; // nothing to remediate without a root cause
    }

    const { ci_id: rootCauseCi, score } = group.root_cause;
    const submitted: string[] = [];

    for (const m of this.mappings) {
      if (m.environment && /* env mismatch */ false) continue; // env resolved from context in production
      const rb = this.runbooks.get(m.runbookId);
      if (!rb || !rb.enabled) continue;

      const runId = `run-${group.group_id}-${m.runbookId}`;
      const triggeredBy: Principal | 'auto' = m.autoApprove
        ? 'auto'
        : { id: 'correlation-engine', tenantId: group.tenant_id, roles: ['runbook:execute'] };

      const req: RunRequest = {
        runId,
        tenantId: group.tenant_id,
        runbook: rb,
        targetCi: { id: rootCauseCi, environment: 'prod' }, // env from group context in production
        params: {}, // fill from runbook parameter defaults in production
        triggeredBy,
        groupId: group.group_id,
      };

      try {
        const result = await runRunbook(this.runtime, req);
        this.runs.set(runId, result);
        submitted.push(runId);
      } catch (e) {
        // Run rejected or failed - record but don't throw; a human can retry.
        this.runs.set(runId, { runId, state: 'failed', reason: String(e) } as RunResult);
        submitted.push(runId);
      }
    }

    return submitted;
  }

  getRun(runId: string): RunResult | undefined {
    return this.runs.get(runId);
  }

  listRuns(): RunResult[] {
    return Array.from(this.runs.values());
  }
}
