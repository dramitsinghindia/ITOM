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
import { OrchestratorAPI, RunStatusView } from '../orchestrator/orchestrator-api';

// A correlated group as published by the Go pipeline (serialized JSON).
export interface CorrelatedGroup {
  group_id: string;
  tenant_id: string;
  status?: string;
  opened_at: string;
  last_activity_at: string;
  root_cause?: { ci_id: string; score: number; features: Record<string, number> };
  rca_candidates?: Array<{ ci_id: string; score: number }>;
  alerts: Record<string, any>;
}

export interface CiMetadata {
  ciClass: string;
  environment: string;
  defaultParams?: Record<string, string>;
}

// Mapping from root cause CI class to runbook ID.
export interface RunbookMapping {
  ciClass: string;
  runbookId: string;
  environment?: string; // if set, only match this environment
  minScore?: number; // minimum RCA score required (default 0.5)
  autoApprove?: boolean; // if true, submit as 'auto' trigger (correlation-driven)
  defaultParams?: Record<string, string>;
}

export class PipelineOrchestratorGlue {
  private runbooks: Map<string, Runbook> = new Map();
  private mappings: RunbookMapping[] = [];
  private ciRegistry: Map<string, CiMetadata> = new Map();
  private runs: Map<string, RunResult | RunStatusView> = new Map();
  private runtime?: Runtime;
  private api?: OrchestratorAPI;

  constructor(rtOrApi: Runtime | OrchestratorAPI) {
    if (rtOrApi instanceof OrchestratorAPI) {
      this.api = rtOrApi;
    } else {
      this.runtime = rtOrApi;
    }
  }

  registerRunbook(rb: Runbook): void {
    this.runbooks.set(rb.id, rb);
    if (this.api && !this.api.getRunbook(rb.id)) {
      this.api.upsertRunbook(rb);
    }
  }

  registerCi(ciId: string, meta: CiMetadata): void {
    this.ciRegistry.set(ciId, meta);
  }

  addMapping(m: RunbookMapping): void {
    this.mappings.push(m);
  }

  listMappings(): RunbookMapping[] {
    return this.mappings.map((m) => ({ ...m }));
  }

  listCis(): Record<string, CiMetadata> {
    return Object.fromEntries(this.ciRegistry.entries());
  }

  /**
   * Process a correlated group: find matching runbooks and submit remediation
   * runs for the root cause CI. Idempotent per (group_id, runbookId).
   */
  async processGroup(group: CorrelatedGroup): Promise<string[]> {
    if (!group.root_cause || group.status === 'resolved') {
      return [];
    }

    const { ci_id: rootCauseCi, score } = group.root_cause;
    const ciMeta = this.resolveCiMetadata(group, rootCauseCi);
    const submitted: string[] = [];

    for (const m of this.mappings) {
      const minScore = m.minScore ?? 0.5;
      if (score < minScore) continue;
      if (m.ciClass && (!ciMeta || ciMeta.ciClass !== m.ciClass)) continue;
      if (m.environment && ciMeta?.environment !== m.environment) continue;

      const rb = this.runbooks.get(m.runbookId);
      if (!rb || !rb.enabled) continue;

      const runId = `run-${group.group_id}-${m.runbookId}`;
      if (this.runs.has(runId)) {
        continue; // idempotent: already evaluated/triggered for this group + runbook
      }

      const triggeredBy: Principal | 'auto' = m.autoApprove
        ? 'auto'
        : { id: 'correlation-engine', tenantId: group.tenant_id, roles: ['runbook:execute'] };

      const mergedParams = this.buildParams(rb, m, ciMeta, group, rootCauseCi);

      const req: RunRequest = {
        runId,
        tenantId: group.tenant_id,
        runbook: rb,
        targetCi: { id: rootCauseCi, environment: ciMeta?.environment ?? 'prod' },
        params: mergedParams,
        triggeredBy,
        groupId: group.group_id,
      };

      try {
        if (this.api) {
          const statusView = await this.api.startRun(req);
          this.runs.set(runId, statusView);
        } else if (this.runtime) {
          const result = await runRunbook(this.runtime, req);
          this.runs.set(runId, result);
        }
        submitted.push(runId);
      } catch (e) {
        this.runs.set(runId, {
          runId,
          state: 'failed',
          reason: String(e),
          completedSteps: [],
          rolledBackSteps: [],
        });
        submitted.push(runId);
      }
    }

    return submitted;
  }

  private resolveCiMetadata(group: CorrelatedGroup, ciId: string): CiMetadata | undefined {
    const registered = this.ciRegistry.get(ciId);
    if (registered) return registered;

    for (const alert of Object.values(group.alerts ?? {})) {
      if (alert && alert.ci_id === ciId) {
        const labels = (alert.labels ?? {}) as Record<string, string>;
        const ciClass = labels.ci_class || alert.ci_class;
        const environment = labels.environment || alert.environment || 'prod';
        if (ciClass) {
          return { ciClass, environment, defaultParams: labels };
        }
      }
    }
    return undefined;
  }

  private buildParams(
    rb: Runbook,
    mapping: RunbookMapping,
    ciMeta: CiMetadata | undefined,
    group: CorrelatedGroup,
    rootCauseCi: string,
  ): Record<string, string> {
    const candidate: Record<string, string> = {
      ...(mapping.defaultParams ?? {}),
      ...(ciMeta?.defaultParams ?? {}),
    };
    for (const alert of Object.values(group.alerts ?? {})) {
      if (alert && alert.ci_id === rootCauseCi && alert.labels) {
        Object.assign(candidate, alert.labels);
      }
    }
    const filtered: Record<string, string> = {};
    for (const p of rb.parameters) {
      if (candidate[p.name] !== undefined) {
        filtered[p.name] = candidate[p.name];
      }
    }
    return filtered;
  }

  getRun(runId: string): RunResult | RunStatusView | undefined {
    if (this.api) {
      return this.api.getRunStatus(runId) ?? this.runs.get(runId);
    }
    return this.runs.get(runId);
  }

  listRuns(): Array<RunResult | RunStatusView> {
    return Array.from(this.runs.values());
  }
}
