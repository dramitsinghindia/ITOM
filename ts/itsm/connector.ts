// ts/itsm/connector.ts - the single contract every ITSM must satisfy.
//
// The ITOM system never depends on a specific vendor. It talks to an
// ItsmConnector, and adapters (ServiceNow, Jira, webhook, custom) implement it.
// This is what lets the same ITOM run against any COTS ITSM.

export type IncidentPriority = 'P1' | 'P2' | 'P3' | 'P4';

export interface CreateIncidentInput {
  /** One-line summary shown in the ticket list. */
  shortDescription: string;
  /** Full markdown/plain description including root cause and blast radius. */
  description: string;
  priority: IncidentPriority;
  /** CI id the incident is bound to (maps to CMDB ci in the ITSM). */
  cmdbCi?: string;
  /** ITOM correlation group id; used for idempotency. */
  correlationId?: string;
  assignmentGroup?: string;
  labels?: Record<string, string>;
}

export interface ItsmIncident {
  /** Vendor-side id (sys_id for ServiceNow, issue key for Jira, etc.). */
  id: string;
  /** Human-readable number (INC0012345, OPS-42, ...). */
  number: string;
  state: string;
  priority: IncidentPriority;
  shortDescription: string;
  url?: string;
  correlationId?: string;
}

export interface UpdateIncidentInput {
  shortDescription?: string;
  description?: string;
  priority?: IncidentPriority;
  state?: string;
}

export type ChangeState = 'draft' | 'requested' | 'approved' | 'rejected' | 'implemented';

export interface ChangeRequest {
  id: string;
  number: string;
  state: ChangeState;
  ci?: string;
  plannedStart?: string;
  plannedEnd?: string;
  url?: string;
}

export interface CreateChangeRequestInput {
  shortDescription: string;
  description: string;
  ci?: string;
  plannedStart?: string;
  plannedEnd?: string;
  risk?: 'low' | 'medium' | 'high' | 'critical';
}

export interface CiRecord {
  id: string;
  name: string;
  ciClass: string;
  environment?: string;
}

/**
 * The contract. Implement this for any ITSM. Optional methods (find*, change*)
 * may throw `ItsmNotSupportedError` when the target system lacks the feature.
 */
export interface ItsmConnector {
  readonly name: string;

  createIncident(input: CreateIncidentInput): Promise<ItsmIncident>;
  updateIncident(id: string, patch: UpdateIncidentInput): Promise<ItsmIncident>;
  closeIncident(id: string, resolution: string): Promise<ItsmIncident>;

  /** Idempotency lookup: return the existing incident for a group, or null. */
  findIncidentByCorrelation(correlationId: string): Promise<ItsmIncident | null>;

  /** Change-management gate used by the orchestrator before a risky run. */
  getChangeRequest(id: string): Promise<ChangeRequest | null>;
  createChangeRequest(input: CreateChangeRequestInput): Promise<ChangeRequest>;

  /** CMDB sync: keep the ITSM's asset record in step with ITOM discovery. */
  upsertCi(ci: CiRecord): Promise<void>;
}

export class ItsmNotSupportedError extends Error {
  constructor(feature: string) {
    super(`${feature} is not supported by this ITSM connector`);
    this.name = 'ItsmNotSupportedError';
  }
}

export class ItsmHttpError extends Error {
  constructor(
    readonly status: number,
    readonly body: string,
    message: string,
  ) {
    super(message);
    this.name = 'ItsmHttpError';
  }
}

/** Small helper so adapters share one place for auth headers. */
export function basicAuthHeader(user: string, secret: string): string {
  return 'Basic ' + Buffer.from(`${user}:${secret}`).toString('base64');
}

/** Minimal request shape; avoids depending on DOM lib types. */
export interface JsonRequest {
  method?: string;
  headers?: Record<string, string>;
  body?: string;
}

/** POST/PATCH JSON with a uniform error shape across adapters. */
export async function requestJson<T>(url: string, init: JsonRequest): Promise<T> {
  const res = await fetch(url, {
    method: init.method,
    headers: {
      'Content-Type': 'application/json',
      Accept: 'application/json',
      ...(init.headers ?? {}),
    },
    body: init.body,
  });
  const text = await res.text();
  if (!res.ok) {
    throw new ItsmHttpError(res.status, text, `${init.method ?? 'GET'} ${url} -> ${res.status}`);
  }
  return (text ? JSON.parse(text) : {}) as T;
}
