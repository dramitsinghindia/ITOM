export interface ServiceNode {
  id: string;
  name: string;
  ciClass: string;
  environment?: string;
  health: string;
  openAlerts: number;
  x: number;
  y: number;
  rootCause?: { groupId: string; score: number };
}

export interface ServiceEdge {
  id: string;
  source: string;
  target: string;
  relType: string;
}

export interface ServiceViewResponse {
  serviceId: string;
  nodes: ServiceNode[];
  edges: ServiceEdge[];
  blastRadius?: string[];
}

export interface AlertDetail {
  alert_id: string;
  ci_id: string;
  check_name: string;
  severity: string;
  state: string;
  summary: string;
  flapping?: boolean;
  flap_count?: number;
}

export interface AlertGroup {
  group_id: string;
  tenant_id: string;
  status?: string;
  root_cause?: { ci_id: string; score: number; features?: Record<string, number> };
  rca_candidates?: Array<{ ci_id: string; score: number; alert_count: number }>;
  alert_count: number;
  raw_event_count?: number;
  opened_at: string;
  last_activity_at?: string;
  alerts?: Record<string, AlertDetail>;
}

export interface UnboundAlert {
  alert_id: string;
  tenant_id: string;
  node?: string;
  check_name: string;
  severity: string;
  summary: string;
  first_seen_at: string;
}

export interface MaintenanceWindowInfo {
  window_id: string;
  tenant_id: string;
  ci_id: string;
  reason?: string;
  starts_at: string;
  ends_at: string;
}

export interface RunbookInfo {
  id: string;
  name: string;
  version: number;
  risk: string;
  enabled: boolean;
  parameters: Array<{ name: string; type: string }>;
}

export interface RunStatusInfo {
  run_id?: string;
  runId?: string;
  tenant_id?: string;
  tenantId?: string;
  runbook_id?: string;
  runbookId?: string;
  target_ci?: { id: string; environment: string };
  targetCi?: { id: string; environment: string };
  state: string;
  reason?: string;
  approved_by?: string;
  approvedBy?: string;
  completed_steps?: string[];
  completedSteps?: string[];
}

export interface AuditEntryInfo {
  at: number;
  tenant_id: string;
  run_id: string;
  actor: string;
  event: string;
  detail?: Record<string, unknown>;
  prev_hash?: string;
  hash?: string;
}

export interface AuditVerifyResult {
  valid: boolean;
  checked: number;
  brokenAt?: number;
}

class ApiService {
  public readonly pipelineUrl = process.env.REACT_APP_PIPELINE_URL ?? '';
  public readonly orchestratorUrl = process.env.REACT_APP_ORCHESTRATOR_URL ?? 'http://localhost:8081';

  private headers(tenantId: string): Record<string, string> {
    return {
      'Content-Type': 'application/json',
      'X-Tenant-ID': tenantId,
    };
  }

  async checkHealth(): Promise<{ pipeline: boolean; orchestrator: boolean }> {
    const check = async (url: string) => {
      try {
        const res = await fetch(url);
        return res.ok;
      } catch {
        return false;
      }
    };
    const [pipeline, orchestrator] = await Promise.all([
      check(`${this.pipelineUrl}/v1/health`),
      check(`${this.orchestratorUrl}/v1/health`),
    ]);
    return { pipeline, orchestrator };
  }

  async listServices(tenantId = 'default'): Promise<string[]> {
    try {
      const res = await fetch(`${this.orchestratorUrl}/v1/services`, { headers: this.headers(tenantId) });
      if (!res.ok) throw new Error();
      const data = (await res.json()) as { services?: string[] };
      return data.services && data.services.length > 0 ? data.services : ['checkout'];
    } catch {
      return ['checkout'];
    }
  }

  async getView(serviceId: string, tenantId = 'default'): Promise<ServiceViewResponse> {
    try {
      const res = await fetch(`${this.orchestratorUrl}/v1/services/${encodeURIComponent(serviceId)}`, {
        headers: this.headers(tenantId),
      });
      if (!res.ok) throw new Error('failed to fetch service view');
      return (await res.json()) as ServiceViewResponse;
    } catch {
      return {
        serviceId: 'checkout',
        nodes: [
          { id: 'svc-checkout', name: 'Checkout', ciClass: 'service', environment: 'prod', health: 'healthy', openAlerts: 0, x: 0, y: 0 },
          { id: 'app-cart', name: 'Cart', ciClass: 'service', environment: 'prod', health: 'warning', openAlerts: 3, x: -150, y: 140 },
          { id: 'app-pay', name: 'Payments', ciClass: 'service', environment: 'prod', health: 'warning', openAlerts: 2, x: 0, y: 140 },
          { id: 'app-catalog', name: 'Catalog', ciClass: 'service', environment: 'prod', health: 'healthy', openAlerts: 0, x: 150, y: 140 },
          { id: 'db-orders', name: 'Orders DB', ciClass: 'database', environment: 'prod', health: 'critical', openAlerts: 12, x: 0, y: 280, rootCause: { groupId: 'g-1092', score: 0.92 } },
          { id: 'host-db1', name: 'db1.host', ciClass: 'host', environment: 'prod', health: 'critical', openAlerts: 1, x: 0, y: 420 },
        ],
        edges: [
          { id: 'e1', source: 'svc-checkout', target: 'app-cart', relType: 'depends_on' },
          { id: 'e2', source: 'svc-checkout', target: 'app-pay', relType: 'depends_on' },
          { id: 'e3', source: 'svc-checkout', target: 'app-catalog', relType: 'depends_on' },
          { id: 'e4', source: 'app-cart', target: 'db-orders', relType: 'depends_on' },
          { id: 'e5', source: 'app-pay', target: 'db-orders', relType: 'depends_on' },
          { id: 'e6', source: 'app-catalog', target: 'db-orders', relType: 'depends_on' },
          { id: 'e7', source: 'db-orders', target: 'host-db1', relType: 'runs_on' },
        ],
      };
    }
  }

  async getBlastRadius(serviceId: string, ciId: string, tenantId = 'default'): Promise<string[]> {
    try {
      const res = await fetch(
        `${this.orchestratorUrl}/v1/services/${encodeURIComponent(serviceId)}/blast-radius?ci_id=${encodeURIComponent(ciId)}`,
        { headers: this.headers(tenantId) },
      );
      if (!res.ok) throw new Error('failed to fetch blast radius');
      const data = (await res.json()) as { blast_radius?: string[]; blastRadius?: string[] };
      return data.blast_radius ?? data.blastRadius ?? [];
    } catch {
      if (ciId === 'db-orders' || ciId === 'host-db1') {
        return ['app-cart', 'app-pay', 'app-catalog', 'svc-checkout'];
      }
      return [];
    }
  }

  async putServiceGraph(
    tenantId: string,
    serviceId: string,
    nodes: Array<{ id: string; name: string; ciClass: string; environment?: string; health?: string; openAlerts?: number }>,
    edges: ServiceEdge[],
  ): Promise<ServiceViewResponse> {
    const res = await fetch(`${this.orchestratorUrl}/v1/services/${encodeURIComponent(serviceId)}`, {
      method: 'PUT',
      headers: this.headers(tenantId),
      body: JSON.stringify({ nodes, edges }),
    });
    if (!res.ok) throw new Error('failed to save service graph');
    return (await res.json()) as ServiceViewResponse;
  }

  async upsertServiceNode(
    tenantId: string,
    serviceId: string,
    node: { id: string; name: string; ciClass: string; environment?: string; health?: string },
  ): Promise<ServiceViewResponse> {
    const res = await fetch(`${this.orchestratorUrl}/v1/services/${encodeURIComponent(serviceId)}/nodes`, {
      method: 'POST',
      headers: this.headers(tenantId),
      body: JSON.stringify(node),
    });
    if (!res.ok) throw new Error('failed to upsert node');
    return (await res.json()) as ServiceViewResponse;
  }

  async deleteServiceNode(tenantId: string, serviceId: string, ciId: string): Promise<ServiceViewResponse> {
    const res = await fetch(
      `${this.orchestratorUrl}/v1/services/${encodeURIComponent(serviceId)}/nodes/${encodeURIComponent(ciId)}`,
      { method: 'DELETE', headers: this.headers(tenantId) },
    );
    if (!res.ok) throw new Error('failed to delete node');
    return (await res.json()) as ServiceViewResponse;
  }

  async addServiceEdge(
    tenantId: string,
    serviceId: string,
    edge: { source: string; target: string; relType: string },
  ): Promise<ServiceViewResponse> {
    const res = await fetch(`${this.orchestratorUrl}/v1/services/${encodeURIComponent(serviceId)}/edges`, {
      method: 'POST',
      headers: this.headers(tenantId),
      body: JSON.stringify(edge),
    });
    if (!res.ok) throw new Error('failed to add edge');
    return (await res.json()) as ServiceViewResponse;
  }

  async deleteServiceEdge(tenantId: string, serviceId: string, edgeId: string): Promise<ServiceViewResponse> {
    const res = await fetch(
      `${this.orchestratorUrl}/v1/services/${encodeURIComponent(serviceId)}/edges/${encodeURIComponent(edgeId)}`,
      { method: 'DELETE', headers: this.headers(tenantId) },
    );
    if (!res.ok) throw new Error('failed to delete edge');
    return (await res.json()) as ServiceViewResponse;
  }

  async getGroups(tenantId = 'default'): Promise<AlertGroup[]> {
    try {
      const res = await fetch(`${this.pipelineUrl}/v1/groups?tenant_id=${encodeURIComponent(tenantId)}`, {
        headers: this.headers(tenantId),
      });
      if (!res.ok) throw new Error('failed to fetch groups');
      const data = (await res.json()) as AlertGroup[] | null;
      return data ?? [];
    } catch {
      return [];
    }
  }

  async submitRCAFeedback(
    tenantId: string,
    groupId: string,
    actualCi: string,
    accurate: boolean,
    actor = 'sre-ui',
  ): Promise<void> {
    const res = await fetch(`${this.pipelineUrl}/v1/groups/${encodeURIComponent(groupId)}/rca-feedback`, {
      method: 'POST',
      headers: this.headers(tenantId),
      body: JSON.stringify({ actual_ci: actualCi, accurate, actor }),
    });
    if (!res.ok) throw new Error('failed to submit RCA feedback');
  }

  async getUnboundAlerts(tenantId = 'default'): Promise<UnboundAlert[]> {
    try {
      const res = await fetch(`${this.pipelineUrl}/v1/unbound-alerts`, { headers: this.headers(tenantId) });
      if (!res.ok) return [];
      return (await res.json()) as UnboundAlert[];
    } catch {
      return [];
    }
  }

  async bindUnboundAlert(tenantId: string, alertId: string, ciId: string): Promise<void> {
    const res = await fetch(`${this.pipelineUrl}/v1/unbound-alerts/${encodeURIComponent(alertId)}/bind`, {
      method: 'POST',
      headers: this.headers(tenantId),
      body: JSON.stringify({ ci_id: ciId }),
    });
    if (!res.ok) throw new Error('failed to bind alert');
  }

  async getMaintenanceWindows(tenantId = 'default'): Promise<MaintenanceWindowInfo[]> {
    try {
      const res = await fetch(`${this.pipelineUrl}/v1/maintenance`, { headers: this.headers(tenantId) });
      if (!res.ok) return [];
      return (await res.json()) as MaintenanceWindowInfo[];
    } catch {
      return [];
    }
  }

  async createMaintenanceWindow(tenantId: string, ciId: string, reason: string): Promise<void> {
    const res = await fetch(`${this.pipelineUrl}/v1/maintenance`, {
      method: 'POST',
      headers: this.headers(tenantId),
      body: JSON.stringify({ ci_id: ciId, reason }),
    });
    if (!res.ok) throw new Error('failed to create maintenance window');
  }

  async deleteMaintenanceWindow(tenantId: string, windowId: string): Promise<void> {
    const res = await fetch(`${this.pipelineUrl}/v1/maintenance/${encodeURIComponent(windowId)}`, {
      method: 'DELETE',
      headers: this.headers(tenantId),
    });
    if (!res.ok) throw new Error('failed to delete maintenance window');
  }

  async getChangeFreezes(tenantId = 'default'): Promise<string[]> {
    try {
      const res = await fetch(`${this.orchestratorUrl}/v1/change-freezes`, { headers: this.headers(tenantId) });
      if (!res.ok) return [];
      const data = (await res.json()) as { frozen_cis?: string[] };
      return data.frozen_cis ?? [];
    } catch {
      return [];
    }
  }

  async setChangeFreeze(tenantId: string, ciId: string, frozen: boolean): Promise<void> {
    const res = await fetch(`${this.orchestratorUrl}/v1/change-freezes`, {
      method: 'POST',
      headers: this.headers(tenantId),
      body: JSON.stringify({ ci_id: ciId, frozen }),
    });
    if (!res.ok) throw new Error('failed to update change freeze');
  }

  async ingestSourcePayload(
    tenantId: string,
    source: 'events' | 'alertmanager' | 'datadog' | 'cloudwatch',
    payload: unknown,
  ): Promise<void> {
    const path = source === 'events' ? '/v1/events' : `/v1/ingest/${source}`;
    const res = await fetch(`${this.pipelineUrl}${path}`, {
      method: 'POST',
      headers: this.headers(tenantId),
      body: JSON.stringify(payload),
    });
    if (!res.ok) {
      const text = await res.text();
      throw new Error(text || 'ingest failed');
    }
  }

  async getRunbooks(tenantId = 'default'): Promise<RunbookInfo[]> {
    try {
      const res = await fetch(`${this.orchestratorUrl}/v1/runbooks`, {
        headers: this.headers(tenantId),
      });
      if (!res.ok) throw new Error('failed to fetch runbooks');
      return (await res.json()) as RunbookInfo[];
    } catch {
      return [];
    }
  }

  async getRuns(tenantId = 'default'): Promise<RunStatusInfo[]> {
    try {
      const res = await fetch(`${this.orchestratorUrl}/v1/runs`, {
        headers: this.headers(tenantId),
      });
      if (!res.ok) throw new Error('failed to fetch runs');
      return (await res.json()) as RunStatusInfo[];
    } catch {
      return [];
    }
  }

  async submitRun(
    tenantId: string,
    payload: {
      runbook: { id: string };
      targetCi: { id: string; environment: string };
      params: Record<string, string>;
      triggeredBy: { id: string; tenantId: string; roles: string[] };
    },
  ): Promise<RunStatusInfo> {
    const res = await fetch(`${this.orchestratorUrl}/v1/runs`, {
      method: 'POST',
      headers: this.headers(tenantId),
      body: JSON.stringify(payload),
    });
    const data = (await res.json()) as RunStatusInfo & { error?: string };
    if (!res.ok) {
      throw new Error(data.error ?? 'failed to submit run');
    }
    return data;
  }

  async approveRun(
    tenantId: string,
    runId: string,
    approverId: string,
    approve: boolean,
    comment?: string,
  ): Promise<void> {
    const res = await fetch(`${this.orchestratorUrl}/v1/runs/${encodeURIComponent(runId)}/approve`, {
      method: 'POST',
      headers: this.headers(tenantId),
      body: JSON.stringify({ approver_id: approverId, approve, comment }),
    });
    if (!res.ok) {
      const err = (await res.json().catch(() => ({}))) as { error?: string };
      throw new Error(err.error ?? 'approval request failed');
    }
  }

  async getAudit(tenantId: string, runId: string): Promise<AuditEntryInfo[]> {
    const res = await fetch(`${this.orchestratorUrl}/v1/audit?run_id=${encodeURIComponent(runId)}`, {
      headers: this.headers(tenantId),
    });
    if (!res.ok) return [];
    return (await res.json()) as AuditEntryInfo[];
  }

  async verifyAuditChain(tenantId = 'default'): Promise<AuditVerifyResult | null> {
    try {
      const res = await fetch(`${this.orchestratorUrl}/v1/audit/verify`, { headers: this.headers(tenantId) });
      if (!res.ok) return null;
      return (await res.json()) as AuditVerifyResult;
    } catch {
      return null;
    }
  }
}

const apiService = new ApiService();
export default apiService;
