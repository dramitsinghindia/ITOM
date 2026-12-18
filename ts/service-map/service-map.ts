// ts/service-map/service-map.ts - service map business logic on top of
// topology-utils. Computes blast radius, layouts, health summaries, and supports
// dynamic topology mutations (node/edge CRUD).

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
  name: string;
  ciClass: string;
  environment?: string;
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
    this.graph = {
      serviceId: graph.serviceId,
      nodes: graph.nodes.map((n) => ({ ...n })),
      edges: graph.edges.map((e) => ({ ...e })),
    };
  }

  getGraph(): TopologyGraph {
    return {
      serviceId: this.graph.serviceId,
      nodes: this.graph.nodes.map((n) => ({ ...n, rootCause: n.rootCause ? { ...n.rootCause } : undefined })),
      edges: this.graph.edges.map((e) => ({ ...e })),
    };
  }

  upsertNode(node: CiSummary): ServiceMapView {
    const idx = this.graph.nodes.findIndex((n) => n.id === node.id);
    if (idx >= 0) {
      this.graph.nodes[idx] = { ...this.graph.nodes[idx], ...node };
    } else {
      this.graph.nodes.push({ ...node });
    }
    return this.getView();
  }

  removeNode(ciId: string): boolean {
    const before = this.graph.nodes.length;
    this.graph.nodes = this.graph.nodes.filter((n) => n.id !== ciId);
    this.graph.edges = this.graph.edges.filter((e) => e.source !== ciId && e.target !== ciId);
    return this.graph.nodes.length !== before;
  }

  addEdge(edge: CiEdge): ServiceMapView {
    if (edge.source === edge.target) {
      throw new Error('self-referential dependency edge is not allowed');
    }
    const ensureNode = (id: string) => {
      if (!this.graph.nodes.some((n) => n.id === id)) {
        this.graph.nodes.push({
          id,
          name: id,
          ciClass: 'service',
          environment: 'prod',
          health: 'unknown',
          openAlerts: 0,
        });
      }
    };
    ensureNode(edge.source);
    ensureNode(edge.target);

    const idx = this.graph.edges.findIndex(
      (e) => e.id === edge.id || (e.source === edge.source && e.target === edge.target && e.relType === edge.relType),
    );
    if (idx >= 0) {
      this.graph.edges[idx] = { ...edge };
    } else {
      this.graph.edges.push({ ...edge });
    }
    return this.getView();
  }

  removeEdge(edgeId: string): boolean {
    const before = this.graph.edges.length;
    this.graph.edges = this.graph.edges.filter((e) => e.id !== edgeId);
    return this.graph.edges.length !== before;
  }

  hasNode(ciId: string): boolean {
    return this.graph.nodes.some((n) => n.id === ciId);
  }

  getView(): ServiceMapView {
    const positions = layeredLayout(
      this.graph.nodes.map((n) => ({ id: n.id })),
      this.graph.edges,
    );
    const nodes: NodePosition[] = this.graph.nodes.map((n) => {
      const pos = positions.get(n.id) ?? { x: 0, y: 0 };
      return {
        id: n.id,
        name: n.name,
        ciClass: n.ciClass,
        environment: n.environment,
        x: pos.x,
        y: pos.y,
        health: n.health,
        openAlerts: n.openAlerts,
        rootCause: n.rootCause,
      };
    });

    const impacted = new Set<string>();
    for (const n of this.graph.nodes) {
      if (n.rootCause) {
        for (const id of blastRadius(this.graph.edges, n.id)) {
          impacted.add(id);
        }
      }
    }

    return {
      serviceId: this.graph.serviceId,
      nodes,
      edges: this.graph.edges,
      blastRadius: Array.from(impacted).sort(),
    };
  }

  getBlastRadius(ciId: string): string[] {
    const affected = blastRadius(this.graph.edges, ciId);
    return Array.from(affected).sort();
  }

  applyHealthUpdate(u: HealthUpdate): ServiceMapView {
    this.graph.nodes = applyHealthUpdate(this.graph.nodes, u);
    return this.getView();
  }

  setRootCause(ciId: string, groupId: string, score: number): void {
    for (const n of this.graph.nodes) {
      if (n.id === ciId) {
        n.rootCause = { groupId, score };
        break;
      }
    }
  }

  clearRootCauses(): void {
    for (const n of this.graph.nodes) {
      delete n.rootCause;
    }
  }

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

export function demoGraph(): TopologyGraph {
  const nodes: CiSummary[] = [
    { id: 'svc-checkout', name: 'Checkout Service', ciClass: 'service', environment: 'prod', health: 'healthy', openAlerts: 0 },
    { id: 'app-cart', name: 'Cart Service', ciClass: 'service', environment: 'prod', health: 'warning', openAlerts: 3 },
    { id: 'app-pay', name: 'Payments Service', ciClass: 'service', environment: 'prod', health: 'warning', openAlerts: 2 },
    { id: 'app-catalog', name: 'Catalog Service', ciClass: 'service', environment: 'prod', health: 'healthy', openAlerts: 0 },
    { id: 'db-orders', name: 'Orders DB', ciClass: 'database', environment: 'prod', health: 'critical', openAlerts: 12, rootCause: { groupId: 'demo-group', score: 0.92 } },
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
