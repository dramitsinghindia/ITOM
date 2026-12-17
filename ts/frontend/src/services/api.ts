class ApiService {
  private baseUrl = '';

  async getView(serviceId: string) {
    try {
      const res = await fetch(`${this.baseUrl}/api/services/${serviceId}`);
      if (!res.ok) throw new Error('failed to fetch service view');
      return await res.json();
    } catch {
      // Fallback mock data when backend is not running
      return {
        serviceId: 'checkout',
        nodes: [
          { id: 'svc-checkout', name: 'Checkout', ciClass: 'service', environment: 'prod', health: 'healthy', openAlerts: 0, x: 0, y: 0 },
          { id: 'app-cart', name: 'Cart', ciClass: 'service', environment: 'prod', health: 'warning', openAlerts: 3, x: -150, y: 140 },
          { id: 'app-pay', name: 'Payments', ciClass: 'service', environment: 'prod', health: 'warning', openAlerts: 2, x: 0, y: 140 },
          { id: 'app-catalog', name: 'Catalog', ciClass: 'service', environment: 'prod', health: 'healthy', openAlerts: 0, x: 150, y: 140 },
          { id: 'db-orders', name: 'Orders DB', ciClass: 'database', environment: 'prod', health: 'critical', openAlerts: 12, x: 0, y: 280 },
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

  async getBlastRadius(serviceId: string, ciId: string): Promise<string[]> {
    try {
      const res = await fetch(`${this.baseUrl}/api/services/${serviceId}/blast-radius?ci_id=${ciId}`);
      if (!res.ok) throw new Error();
      const data = await res.json();
      return data.blastRadius;
    } catch {
      // Mock blast radius logic
      if (ciId === 'db-orders' || ciId === 'host-db1') {
        return ['app-cart', 'app-pay', 'app-catalog', 'svc-checkout'];
      }
      return [];
    }
  }

  async getGroups(tenantId: string) {
    try {
      const res = await fetch(`${this.baseUrl}/v1/groups?tenant_id=${tenantId}`);
      if (!res.ok) throw new Error();
      return await res.json();
    } catch {
      // Fallback mock groups
      return [
        {
          group_id: 'g-1092',
          tenant_id: 't1',
          root_cause: { ci_id: 'db-orders', score: 0.92 },
          alert_count: 5,
          opened_at: new Date(Date.now() - 300_000).toISOString(),
        },
        {
          group_id: 'g-1093',
          tenant_id: 't1',
          root_cause: { ci_id: 'host-batch9', score: 0.65 },
          alert_count: 1,
          opened_at: new Date(Date.now() - 60_000).toISOString(),
        },
      ];
    }
  }
}

export default new ApiService();
