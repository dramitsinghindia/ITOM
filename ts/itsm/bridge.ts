// ts/itsm/bridge.ts - maps ITOM correlation groups to ITSM incident lifecycle.
//
// Responsibilities:
//   - When a group opens (or its root cause changes), create/update an incident.
//   - When a group resolves, resolve the matching incident.
//   - Idempotent by group_id: no duplicate tickets for one storm.
//
// This layer is vendor-neutral: it only depends on ItsmConnector.

import {
  ItsmConnector,
  ItsmIncident,
  IncidentPriority,
} from './connector';

// Shape of a correlated group from the Go pipeline (JSON over the wire).
export interface CorrelatedGroup {
  group_id: string;
  tenant_id: string;
  /** "open" | "merged" | "resolved" (set by the Go pipeline). */
  status?: string;
  opened_at: string;
  last_activity_at: string;
  root_cause?: { ci_id: string; score: number; features?: Record<string, number> };
  rca_candidates?: Array<{ ci_id: string; score: number }>;
  alerts?: Record<string, { severity?: string; state?: string; ci_id?: string; check_name?: string; summary?: string }>;
  alert_count?: number;
  raw_event_count?: number;
}

export interface ItsmBridgeOptions {
  /** Assignment group/queue for created incidents. */
  assignmentGroup?: string;
  /** Map tenant -> assignment group override. */
  tenantAssignmentGroups?: Record<string, string>;
  /** Only open incidents for groups whose root-cause score meets this bar. */
  minRootCauseScore?: number;
  /** Optional label prefix. */
  labelPrefix?: string;
  /** Optional logger (defaults to no-op). */
  log?: (level: 'info' | 'warn' | 'error', msg: string, meta?: unknown) => void;
}

export interface GroupOutcome {
  groupId: string;
  action: 'created' | 'updated' | 'closed' | 'skipped';
  incident?: ItsmIncident;
  reason?: string;
}

export function derivePriority(group: CorrelatedGroup): IncidentPriority {
  const severities = Object.values(group.alerts ?? {}).map((a) => a?.severity ?? '');
  const score = group.root_cause?.score ?? 0;
  if (severities.includes('critical') || score >= 0.85) return 'P1';
  if (severities.includes('major') || score >= 0.6) return 'P2';
  if (severities.length > 0) return 'P3';
  return 'P4';
}

export function buildDescription(group: CorrelatedGroup): string {
  const lines: string[] = [];
  const root = group.root_cause;
  lines.push(`ITOM correlation group ${group.group_id} (tenant ${group.tenant_id}).`);
  lines.push('');
  if (root) {
    lines.push(`Probable root cause: ${root.ci_id} (score ${root.score.toFixed(3)}).`);
  } else {
    lines.push('No root cause identified yet.');
  }
  const candidates = group.rca_candidates ?? [];
  if (candidates.length > 1) {
    lines.push('');
    lines.push('Top candidates:');
    for (const c of candidates) {
      lines.push(`  - ${c.ci_id} (${c.score.toFixed(3)})`);
    }
  }
  const alerts = Object.values(group.alerts ?? {});
  lines.push('');
  lines.push(`Alerts in group: ${alerts.length} (raw events: ${group.raw_event_count ?? '?'}).`);
  const byCi = new Map<string, number>();
  for (const a of alerts) {
    const ci = a?.ci_id ?? 'unbound';
    byCi.set(ci, (byCi.get(ci) ?? 0) + 1);
  }
  if (byCi.size > 0) {
    lines.push('Affected CIs:');
    for (const [ci, n] of byCi) lines.push(`  - ${ci}: ${n} alert(s)`);
  }
  lines.push('');
  lines.push(`Opened: ${group.opened_at}`);
  lines.push(`Last activity: ${group.last_activity_at}`);
  return lines.join('\n');
}

export class ItsmBridge {
  private readonly log: NonNullable<ItsmBridgeOptions['log']>;
  private readonly minScore: number;
  private readonly openIncidents = new Map<string, ItsmIncident>(); // groupId -> incident
  private readonly closedGroups = new Set<string>(); // groups already resolved/skipped

  constructor(
    private readonly connector: ItsmConnector,
    private readonly opts: ItsmBridgeOptions = {},
  ) {
    this.log = opts.log ?? (() => {});
    this.minScore = opts.minRootCauseScore ?? 0;
  }

  /**
   * Process one correlated group. Idempotent: calling twice with the same
   * group id updates rather than duplicates. A group whose status is
   * "resolved" is closed instead.
   */
  async processGroup(group: CorrelatedGroup): Promise<GroupOutcome> {
    if (group.status === 'resolved') {
      if (this.closedGroups.has(group.group_id)) {
        return { groupId: group.group_id, action: 'skipped', reason: 'already resolved' };
      }
      return this.resolveGroup(group.group_id);
    }
    this.closedGroups.delete(group.group_id); // group reopened

    const hasAlerts = Object.keys(group.alerts ?? {}).length > 0;
    if (!hasAlerts && !group.root_cause) {
      return { groupId: group.group_id, action: 'skipped', reason: 'empty group' };
    }
    const score = group.root_cause?.score ?? 0;
    if (group.root_cause && score < this.minScore) {
      return { groupId: group.group_id, action: 'skipped', reason: `root-cause score ${score.toFixed(2)} below threshold` };
    }

    const priority = derivePriority(group);
    const description = buildDescription(group);
    const shortDescription = this.shortDescription(group);

    let incident = this.openIncidents.get(group.group_id) ?? null;
    if (!incident) {
      incident = await this.connector.findIncidentByCorrelation(group.group_id);
    }

    if (incident) {
      const updated = await this.connector.updateIncident(incident.id, {
        shortDescription,
        description,
        priority,
      });
      this.openIncidents.set(group.group_id, updated);
      this.log('info', 'itsm.incident.updated', { group: group.group_id, incident: updated.number });
      return { groupId: group.group_id, action: 'updated', incident: updated };
    }

    const created = await this.connector.createIncident({
      shortDescription,
      description,
      priority,
      cmdbCi: group.root_cause?.ci_id,
      correlationId: group.group_id,
      assignmentGroup: this.opts.tenantAssignmentGroups?.[group.tenant_id] ?? this.opts.assignmentGroup,
      labels: { source: 'itom', group: group.group_id, ...(this.opts.labelPrefix ? { prefix: this.opts.labelPrefix } : {}) },
    });
    this.openIncidents.set(group.group_id, created);
    this.log('info', 'itsm.incident.created', { group: group.group_id, incident: created.number });
    return { groupId: group.group_id, action: 'created', incident: created };
  }

  /** Close the incident for a group that has fully resolved. */
  async resolveGroup(groupId: string, resolution = 'All alerts cleared; group resolved by ITOM.'): Promise<GroupOutcome> {
    if (this.closedGroups.has(groupId)) {
      return { groupId, action: 'skipped', reason: 'already resolved' };
    }
    let incident = this.openIncidents.get(groupId) ?? null;
    if (!incident) incident = await this.connector.findIncidentByCorrelation(groupId);
    if (!incident) {
      this.closedGroups.add(groupId);
      return { groupId, action: 'skipped', reason: 'no incident found' };
    }
    if (incident.state === 'closed' || incident.state === 'resolved') {
      this.openIncidents.delete(groupId);
      this.closedGroups.add(groupId);
      return { groupId, action: 'skipped', reason: 'incident already closed' };
    }
    const closed = await this.connector.closeIncident(incident.id, resolution);
    this.openIncidents.delete(groupId);
    this.closedGroups.add(groupId);
    this.log('info', 'itsm.incident.closed', { group: groupId, incident: closed.number });
    return { groupId, action: 'closed', incident: closed };
  }

  /** Batch helper for a poller or webhook payload. */
  async processGroups(groups: CorrelatedGroup[]): Promise<GroupOutcome[]> {
    const out: GroupOutcome[] = [];
    for (const g of groups) {
      try {
        out.push(await this.processGroup(g));
      } catch (e) {
        this.log('error', 'itsm.process.failed', { group: g.group_id, error: String(e) });
        out.push({ groupId: g.group_id, action: 'skipped', reason: String(e) });
      }
    }
    return out;
  }

  private shortDescription(group: CorrelatedGroup): string {
    const root = group.root_cause?.ci_id;
    const n = Object.keys(group.alerts ?? {}).length;
    return root
      ? `[ITOM] Probable root cause: ${root} (${n} alert${n === 1 ? '' : 's'})`
      : `[ITOM] Correlated alert storm (${n} alert${n === 1 ? '' : 's'})`;
  }
}

// ---------------------------------------------------------------------------
// Pipeline poller: pull groups from the Go pipeline's HTTP API and process them.
// Use this when you don't consume the Kafka topic directly.
// ---------------------------------------------------------------------------

export interface PipelinePollerOptions {
  /** Base URL of the Go pipeline, e.g. http://localhost:8080 */
  baseUrl: string;
  tenantId: string;
  /** Sent as X-API-Key (and Bearer) for pipelines with API_KEYS configured. */
  apiKey?: string;
  /** Extra headers merged into every poll request. */
  headers?: Record<string, string>;
  /** Poll interval in ms. */
  intervalMs?: number;
  log?: (level: 'info' | 'warn' | 'error', msg: string, meta?: unknown) => void;
}

export class PipelinePoller {
  private timer: ReturnType<typeof setInterval> | null = null;
  private activeGroups = new Set<string>();
  private readonly interval: number;
  private readonly log: NonNullable<PipelinePollerOptions['log']>;

  constructor(
    private readonly bridge: ItsmBridge,
    private readonly opts: PipelinePollerOptions,
  ) {
    this.interval = opts.intervalMs ?? 15_000;
    this.log = opts.log ?? (() => {});
  }

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => void this.tick(), this.interval);
    void this.tick();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  async tick(): Promise<void> {
    try {
      const url = `${this.opts.baseUrl.replace(/\/$/, '')}/v1/groups?tenant_id=${encodeURIComponent(this.opts.tenantId)}`;
      const headers: Record<string, string> = {
        Accept: 'application/json',
        'X-Tenant-ID': this.opts.tenantId,
        ...(this.opts.headers ?? {}),
      };
      if (this.opts.apiKey) {
        headers['X-API-Key'] = this.opts.apiKey;
        headers['Authorization'] = `Bearer ${this.opts.apiKey}`;
      }
      const res = await fetch(url, { headers });
      if (!res.ok) {
        this.log('warn', 'pipeline.poll.failed', { status: res.status });
        return;
      }
      const groups = (await res.json()) as CorrelatedGroup[];
      const active = new Set(groups.map((g) => g.group_id));
      await this.bridge.processGroups(groups);
      // Resolve incidents for groups that disappeared from the active list.
      for (const id of this.activeGroups) {
        if (!active.has(id)) {
          try {
            await this.bridge.resolveGroup(id);
          } catch (e) {
            this.log('error', 'itsm.resolve.failed', { group: id, error: String(e) });
          }
        }
      }
      this.activeGroups = active;
    } catch (e) {
      this.log('error', 'pipeline.poll.error', { error: String(e) });
    }
  }
}
