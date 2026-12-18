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
  alerts?: Record<string, { alert_id: string; ci_id: string; check_name: string; severity: string; state: string; summary: string }>;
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
}

class ApiService {
  private pipelineUrl = process.env.REACT_APP_PIPELINE_URL ?? '';
  private orchestratorUrl = process.env.REACT_APP_ORCHESTRATOR_URL ?? 'http://localhost:8081';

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

  async getGroups(tenantId = 'default'): Promise<AlertGroup[]> {
    try {
      const res = await fetch(`${this.pipelineUrl}/v1/groups?tenant_id=${encodeURIComponent(tenantId)}`, {
        headers: this.headers(tenantId),
      });
      if (!res.ok) throw new Error('failed to fetch groups');
      const data = (await res.json()) as AlertGroup[] | null;
      return data ?? [];
    } catch {
      return [
        {
          group_id: 'g-1092',
          tenant_id: tenantId,
          status: 'open',
          root_cause: { ci_id: 'db-orders', score: 0.92 },
          alert_count: 5,
          raw_event_count: 42,
          opened_at: new Date(Date.now() - 300_000).toISOString(),
        },
        {
          group_id: 'g-1093',
          tenant_id: tenantId,
          status: 'open',
          root_cause: { ci_id: 'host-batch9', score: 0.65 },
          alert_count: 1,
          raw_event_count: 3,
          opened_at: new Date(Date.now() - 60_000).toISOString(),
        },
      ];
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
      return [
        { id: 'rb1', name: 'restart-deployment', version: 7, risk: 'medium', enabled: true, parameters: [{ name: 'namespace', type: 'k8s_name' }, { name: 'deployment', type: 'k8s_name' }] },
        { id: 'rb2', name: 'db-failover', version: 3, risk: 'critical', enabled: true, parameters: [{ name: 'cluster', type: 'k8s_name' }] },
        { id: 'rb3', name: 'flush-cache', version: 2, risk: 'low', enabled: true, parameters: [{ name: 'cache', type: 'k8s_name' }] },
      ];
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
}

const apiService = new ApiService();
export default apiService;
