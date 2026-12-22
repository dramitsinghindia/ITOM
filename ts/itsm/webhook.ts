// ts/itsm/webhook.ts - generic ITSM connector for any COTS that accepts HTTP.
//
// Works with any system that can receive a JSON POST (BMC Remedy, Freshservice,
// Ivanti, Opsgenie, PagerDuty, a custom service, etc.). The receiver is
// responsible for creating the ticket; this adapter sends a normalized event
// and returns a deterministic id.
//
// Idempotency: pass the ITOM group id as `correlationId`; the receiver should
// upsert on that key. If your receiver exposes a lookup endpoint, set
// `lookupUrl` to enable findIncidentByCorrelation.

import {
  ItsmConnector,
  ItsmIncident,
  CreateIncidentInput,
  UpdateIncidentInput,
  IncidentPriority,
  ChangeRequest,
  CreateChangeRequestInput,
  CiRecord,
  requestJson,
  ItsmNotSupportedError,
} from './connector';

export interface WebhookConfig {
  /** Endpoint that receives incident events. */
  url: string;
  /** Optional extra headers (auth, routing keys). */
  headers?: Record<string, string>;
  /** Optional lookup endpoint for idempotency: GET ?correlation_id=... */
  lookupUrl?: string;
  /** Optional endpoint for change requests. */
  changeUrl?: string;
}

export class WebhookConnector implements ItsmConnector {
  readonly name = 'webhook';

  constructor(private readonly cfg: WebhookConfig) {}

  private static idFor(correlationId?: string): string {
    return correlationId ? `wh-${correlationId}` : `wh-${Date.now()}`;
  }

  private static toIncident(input: CreateIncidentInput): ItsmIncident {
    const id = WebhookConnector.idFor(input.correlationId);
    return {
      id,
      number: id,
      state: 'new',
      priority: input.priority,
      shortDescription: input.shortDescription,
      correlationId: input.correlationId,
    };
  }

  async createIncident(input: CreateIncidentInput): Promise<ItsmIncident> {
    await requestJson(this.cfg.url, {
      method: 'POST',
      headers: this.cfg.headers,
      body: JSON.stringify({ event: 'incident.create', payload: input }),
    });
    return WebhookConnector.toIncident(input);
  }

  async updateIncident(id: string, patch: UpdateIncidentInput): Promise<ItsmIncident> {
    await requestJson(this.cfg.url, {
      method: 'POST',
      headers: this.cfg.headers,
      body: JSON.stringify({ event: 'incident.update', id, payload: patch }),
    });
    return {
      id,
      number: id,
      state: patch.state ?? 'updated',
      priority: patch.priority ?? 'P3',
      shortDescription: patch.shortDescription ?? '',
    };
  }

  async closeIncident(id: string, resolution: string): Promise<ItsmIncident> {
    await requestJson(this.cfg.url, {
      method: 'POST',
      headers: this.cfg.headers,
      body: JSON.stringify({ event: 'incident.close', id, resolution }),
    });
    return {
      id,
      number: id,
      state: 'closed',
      priority: 'P4',
      shortDescription: 'closed',
    };
  }

  async findIncidentByCorrelation(correlationId: string): Promise<ItsmIncident | null> {
    if (!this.cfg.lookupUrl) return null; // stateless webhook: rely on receiver dedupe
    const url = `${this.cfg.lookupUrl}${this.cfg.lookupUrl.includes('?') ? '&' : '?'}correlation_id=${encodeURIComponent(correlationId)}`;
    try {
      const res = await requestJson<ItsmIncident | null>(url, {
        method: 'GET',
        headers: this.cfg.headers,
      });
      return res ?? null;
    } catch {
      return null;
    }
  }

  async getChangeRequest(id: string): Promise<ChangeRequest | null> {
    if (!this.cfg.changeUrl) return null;
    try {
      const url = `${this.cfg.changeUrl}${this.cfg.changeUrl.includes('?') ? '&' : '?'}id=${encodeURIComponent(id)}`;
      return await requestJson<ChangeRequest>(url, { method: 'GET', headers: this.cfg.headers });
    } catch {
      return null;
    }
  }

  async createChangeRequest(input: CreateChangeRequestInput): Promise<ChangeRequest> {
    if (!this.cfg.changeUrl) throw new ItsmNotSupportedError('createChangeRequest (set changeUrl)');
    const res = await requestJson<{ id?: string; number?: string }>(this.cfg.changeUrl, {
      method: 'POST',
      headers: this.cfg.headers,
      body: JSON.stringify({ event: 'change.create', payload: input }),
    });
    const id = res.id ?? res.number ?? `chg-${Date.now()}`;
    return { id, number: res.number ?? id, state: 'requested', ci: input.ci };
  }

  async upsertCi(ci: CiRecord): Promise<void> {
    await requestJson(this.cfg.url, {
      method: 'POST',
      headers: this.cfg.headers,
      body: JSON.stringify({ event: 'ci.upsert', payload: ci }),
    });
  }
}
