// ts/itsm/servicenow.ts - ServiceNow adapter using the Table REST API.
//
// Incidents:      /api/now/table/incident
// Change requests: /api/now/table/change_request
// CMDB CIs:        /api/now/table/cmdb_ci
//
// Auth: Basic (user + password) or an OAuth bearer token. This adapter uses
// Basic by default; pass `token` to use an OAuth access token instead.

import {
  ItsmConnector,
  ItsmIncident,
  CreateIncidentInput,
  UpdateIncidentInput,
  IncidentPriority,
  ChangeRequest,
  CreateChangeRequestInput,
  CiRecord,
  basicAuthHeader,
  requestJson,
} from './connector';

export interface ServiceNowConfig {
  /** e.g. https://myinstance.service-now.com */
  instanceUrl: string;
  username?: string;
  password?: string;
  /** OAuth access token; when set, overrides username/password. */
  token?: string;
  defaultAssignmentGroup?: string;
}

// ServiceNow priority: 1=Critical 2=High 3=Moderate 4=Low
const SN_PRIORITY: Record<IncidentPriority, string> = { P1: '1', P2: '2', P3: '3', P4: '4' };
const SN_STATE: Record<string, string> = {
  new: '1', in_progress: '2', on_hold: '3', resolved: '6', closed: '7', canceled: '8',
};

interface SnRecord {
  sys_id: string;
  number: string;
  state: string;
  priority: string;
  short_description: string;
  correlation_id?: string;
  sys_updated_on?: string;
}

interface SnListResponse {
  result: SnRecord[];
}

export class ServiceNowConnector implements ItsmConnector {
  readonly name = 'servicenow';
  private readonly base: string;
  private readonly headers: Record<string, string>;

  constructor(private readonly cfg: ServiceNowConfig) {
    this.base = cfg.instanceUrl.replace(/\/$/, '');
    this.headers = {
      Authorization: cfg.token ? `Bearer ${cfg.token}` : basicAuthHeader(cfg.username ?? '', cfg.password ?? ''),
      Accept: 'application/json',
    };
  }

  private toIncident(r: SnRecord): ItsmIncident {
    const prio = (Object.keys(SN_PRIORITY) as IncidentPriority[]).find((k) => SN_PRIORITY[k] === r.priority) ?? 'P3';
    return {
      id: r.sys_id,
      number: r.number,
      state: r.state,
      priority: prio,
      shortDescription: r.short_description,
      correlationId: r.correlation_id,
      url: `${this.base}/incident.do?sys_id=${r.sys_id}`,
    };
  }

  async createIncident(input: CreateIncidentInput): Promise<ItsmIncident> {
    const body = {
      short_description: input.shortDescription,
      description: input.description,
      priority: SN_PRIORITY[input.priority],
      cmdb_ci: input.cmdbCi,
      correlation_id: input.correlationId,
      assignment_group: input.assignmentGroup ?? this.cfg.defaultAssignmentGroup,
    };
    const res = await requestJson<{ result: SnRecord }>(`${this.base}/api/now/table/incident`, {
      method: 'POST',
      headers: this.headers,
      body: JSON.stringify(body),
    });
    return this.toIncident(res.result);
  }

  async updateIncident(id: string, patch: UpdateIncidentInput): Promise<ItsmIncident> {
    const body: Record<string, unknown> = {};
    if (patch.shortDescription) body.short_description = patch.shortDescription;
    if (patch.description) body.description = patch.description;
    if (patch.priority) body.priority = SN_PRIORITY[patch.priority];
    if (patch.state && SN_STATE[patch.state]) body.state = SN_STATE[patch.state];
    const res = await requestJson<{ result: SnRecord }>(
      `${this.base}/api/now/table/incident/${id}`,
      { method: 'PATCH', headers: this.headers, body: JSON.stringify(body) },
    );
    return this.toIncident(res.result);
  }

  async closeIncident(id: string, resolution: string): Promise<ItsmIncident> {
    const res = await requestJson<{ result: SnRecord }>(
      `${this.base}/api/now/table/incident/${id}`,
      {
        method: 'PATCH',
        headers: this.headers,
        body: JSON.stringify({ state: SN_STATE.closed, close_notes: resolution, close_code: 'Resolved by ITOM' }),
      },
    );
    return this.toIncident(res.result);
  }

  async findIncidentByCorrelation(correlationId: string): Promise<ItsmIncident | null> {
    const q = `correlation_id=${encodeURIComponent(correlationId)}`;
    const res = await requestJson<SnListResponse>(
      `${this.base}/api/now/table/incident?sysparm_query=${q}&sysparm_limit=1`,
      { method: 'GET', headers: this.headers },
    );
    const first = res.result[0];
    return first ? this.toIncident(first) : null;
  }

  async getChangeRequest(id: string): Promise<ChangeRequest | null> {
    try {
      const res = await requestJson<{ result: any }>(
        `${this.base}/api/now/table/change_request/${id}`,
        { method: 'GET', headers: this.headers },
      );
      const r = res.result;
      return {
        id: r.sys_id,
        number: r.number,
        state: this.mapChangeState(r.state),
        ci: r.cmdb_ci,
        plannedStart: r.start_date,
        plannedEnd: r.end_date,
        url: `${this.base}/change_request.do?sys_id=${r.sys_id}`,
      };
    } catch {
      return null;
    }
  }

  async createChangeRequest(input: CreateChangeRequestInput): Promise<ChangeRequest> {
    const body = {
      short_description: input.shortDescription,
      description: input.description,
      cmdb_ci: input.ci,
      start_date: input.plannedStart,
      end_date: input.plannedEnd,
      risk: input.risk,
      type: 'normal',
    };
    const res = await requestJson<{ result: any }>(`${this.base}/api/now/table/change_request`, {
      method: 'POST',
      headers: this.headers,
      body: JSON.stringify(body),
    });
    const r = res.result;
    return {
      id: r.sys_id,
      number: r.number,
      state: this.mapChangeState(r.state),
      ci: r.cmdb_ci,
      url: `${this.base}/change_request.do?sys_id=${r.sys_id}`,
    };
  }

  async upsertCi(ci: CiRecord): Promise<void> {
    // Best-effort: look up by name, then PATCH or POST.
    const q = `name=${encodeURIComponent(ci.name)}`;
    const existing = await requestJson<SnListResponse>(
      `${this.base}/api/now/table/cmdb_ci?sysparm_query=${q}&sysparm_limit=1`,
      { method: 'GET', headers: this.headers },
    );
    const body = { name: ci.name, sys_class_name: ci.ciClass, environment: ci.environment };
    if (existing.result[0]) {
      await requestJson(`${this.base}/api/now/table/cmdb_ci/${existing.result[0].sys_id}`, {
        method: 'PATCH',
        headers: this.headers,
        body: JSON.stringify(body),
      });
    } else {
      await requestJson(`${this.base}/api/now/table/cmdb_ci`, {
        method: 'POST',
        headers: this.headers,
        body: JSON.stringify(body),
      });
    }
  }

  private mapChangeState(s: string): ChangeRequest['state'] {
    // ServiceNow change states: -5 draft, -4 requested, 0 approved, 3 rejected, 4 implemented...
    if (s === '-5') return 'draft';
    if (s === '-4') return 'requested';
    if (s === '0') return 'approved';
    if (s === '3') return 'rejected';
    if (s === '4' || s === '7') return 'implemented';
    return 'requested';
  }
}
