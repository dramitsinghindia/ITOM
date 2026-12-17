// ts/service-map/service-map.ts - service map business logic on top of
// topology-utils. Computes blast radius, layouts, and health summaries for
// visualization.

import {
  Health,
  CiSummary,
  CiEdge,
  TopologyGraph,
  HealthUpdate,
  blastRadius,
  layeredLayout,
  applyHealthUpdate,
} from './topology-utils';

export interface NodePosition {
  id: string;
  x: number;
  y: number;
  health: Health;
  openAlerts: number;
  rootCause?: { groupId: string; score: number };
}

export interface ServiceMapView {
  serviceId: string;
  nodes: NodePosition[];
  edges: CiEdge[];
  blastRadius: string[]; // CI IDs impacted if the root cause fails
}

export class ServiceMap {
  private graph: TopologyGraph;

  constructor(graph: TopologyGraph) {
    this.graph = graph;
  }

  // Get the full topology with layout positions applied.
  getView(): ServiceMapView {
    const positions = layeredLayout(
      this.graph.nodes.map((n) => ({ id: n.id })),
      this.graph.edges,
    );
    const nodes: NodePosition[] = this.graph.nodes.map((n) => {
      const pos = positions.get(n.id) ?? { x: 0, y: 0 };
      return {
        id: n.id,
        x: pos.x,
        y: pos.y,
        health: n.health,
        openAlerts: n.openAlerts,
        rootCause: n.rootCause,
      };
    });
    return {
      serviceId: this.graph.serviceId,
      nodes,
      edges: this.graph.edges,
      blastRadius: [],
    };
  }

  // Compute blast radius for a failing CI: every CI that transitively depends
  // on it would break.
  getBlastRadius(ciId: string): string[] {
    const affected = blastRadius(this.graph.edges, ciId);
    return Array.from(affected).sort();
  }

  // Apply a health update (from the correlation engine or monitoring) and
  // return the updated view.
  applyHealthUpdate(u: HealthUpdate): ServiceMapView {
    this.graph.nodes = applyHealthUpdate(this.graph.nodes, u) as CiSummary[];
    return this.getView();
  }

  // Mark a CI as root cause of a group.
  setRootCause(ciId: string, groupId: string, score: number): void {
    for (const n of this.graph.nodes) {
      if (n.id === ciId) {
        n.rootCause = { groupId, score };
        break;
      }
    }
  }

  // Clear root cause markings.
  clearRootCauses(): void {
    for (const n of this.graph.nodes) {
      delete n.rootCause;
    }
  }

  // Get nodes sorted by health severity (worst first) for alert triage.
  nodesByHealth(): CiSummary[] {
    const order: Record<Health, number> = {
      critical: 0,
      major: 1,
      warning: 2,
      maintenance: 3,
      healthy: 4,
      unknown: 5,
    };
    return [...this.graph.nodes].sort((a, b) => order[a.health] - order[b.health]);
  }
}

// Build a sample service map graph for demos.
export function demoGraph(): TopologyGraph {
  const nodes: CiSummary[] = [
    { id: 'svc-checkout', name: 'Checkout Service', ciClass: 'service', environment: 'prod', health: 'healthy', openAlerts: 0 },
    { id: 'app-cart', name: 'Cart Service', ciClass: 'service', environment: 'prod', health: 'warning', openAlerts: 3 },
    { id: 'app-pay', name: 'Payments Service', ciClass: 'service', environment: 'prod', health: 'warning', openAlerts: 2 },
    { id: 'app-catalog', name: 'Catalog Service', ciClass: 'service', environment: 'prod', health: 'healthy', openAlerts: 0 },
    { id: 'db-orders', name: 'Orders DB', ciClass: 'database', environment: 'prod', health: 'critical', openAlerts: 12 },
    { id: 'host-db1', name: 'db1.host.internal', ciClass: 'host', environment: 'prod', health: 'critical', openAlerts: 1 },
  ];
  const edges: CiEdge[] = [
    { id: 'e1', source: 'svc-checkout', target: 'app-cart', relType: 'depends_on' },
    { id: 'e2', source: 'svc-checkout', target: 'app-pay', relType: 'depends_on' },
    { id: 'e3', source: 'svc-checkout', target: 'app-catalog', relType: 'depends_on' },
    { id: 'e4', source: 'app-cart', target: 'db-orders', relType: 'depends_on' },
    { id: 'e5', source: 'app-pay', target: 'db-orders', relType: 'depends_on' },
    { id: 'e6', source: 'app-catalog', target: 'db-orders', relType: 'depends_on' },
    { id: 'e7', source: 'db-orders', target: 'host-db1', relType: 'runs_on' },
  ];
  return { serviceId: 'checkout', nodes, edges };
}
