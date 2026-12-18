// ts/service-map/service-map-api.ts - HTTP/API manager for dynamic service maps.

import { ServiceMap, ServiceMapView, demoGraph } from './service-map';
import { CiEdge, CiSummary, TopologyGraph, HealthUpdate } from './topology-utils';

export class ServiceMapAPI {
  private maps: Map<string, ServiceMap> = new Map();
  private changeListeners: Set<() => void> = new Set();

  onChange(fn: () => void): () => void {
    this.changeListeners.add(fn);
    return () => this.changeListeners.delete(fn);
  }

  private notifyChange(): void {
    for (const fn of this.changeListeners) {
      fn();
    }
  }

  getOrCreate(serviceId: string, graph?: TopologyGraph): ServiceMap {
    let sm = this.maps.get(serviceId);
    if (!sm) {
      sm = new ServiceMap(graph ?? { ...demoGraph(), serviceId });
      this.maps.set(serviceId, sm);
      this.notifyChange();
    }
    return sm;
  }

  putGraph(serviceId: string, graph: TopologyGraph): ServiceMapView {
    const sm = new ServiceMap({ ...graph, serviceId });
    this.maps.set(serviceId, sm);
    this.notifyChange();
    return sm.getView();
  }

  upsertNode(serviceId: string, node: CiSummary): ServiceMapView {
    let sm = this.maps.get(serviceId);
    if (!sm) {
      sm = new ServiceMap({ serviceId, nodes: [], edges: [] });
      this.maps.set(serviceId, sm);
    }
    const view = sm.upsertNode(node);
    this.notifyChange();
    return view;
  }

  removeNode(serviceId: string, ciId: string): ServiceMapView | null {
    const sm = this.maps.get(serviceId);
    if (!sm) return null;
    if (!sm.removeNode(ciId)) return null;
    this.notifyChange();
    return sm.getView();
  }

  addEdge(serviceId: string, edge: CiEdge): ServiceMapView {
    let sm = this.maps.get(serviceId);
    if (!sm) {
      sm = new ServiceMap({ serviceId, nodes: [], edges: [] });
      this.maps.set(serviceId, sm);
    }
    const view = sm.addEdge(edge);
    this.notifyChange();
    return view;
  }

  removeEdge(serviceId: string, edgeId: string): ServiceMapView | null {
    const sm = this.maps.get(serviceId);
    if (!sm) return null;
    if (!sm.removeEdge(edgeId)) return null;
    this.notifyChange();
    return sm.getView();
  }

  hasNode(serviceId: string, ciId: string): boolean {
    return this.maps.get(serviceId)?.hasNode(ciId) ?? false;
  }

  getView(serviceId: string): ServiceMapView | null {
    const sm = this.maps.get(serviceId);
    if (!sm) return null;
    return sm.getView();
  }

  getBlastRadius(serviceId: string, ciId: string): string[] | null {
    const sm = this.maps.get(serviceId);
    if (!sm) return null;
    return sm.getBlastRadius(ciId);
  }

  applyHealthUpdate(serviceId: string, u: HealthUpdate): ServiceMapView | null {
    const sm = this.maps.get(serviceId);
    if (!sm) return null;
    const view = sm.applyHealthUpdate(u);
    this.notifyChange();
    return view;
  }

  setRootCause(serviceId: string, ciId: string, groupId: string, score: number): boolean {
    const sm = this.maps.get(serviceId);
    if (!sm) return false;
    sm.setRootCause(ciId, groupId, score);
    this.notifyChange();
    return true;
  }

  clearRootCauses(serviceId: string): boolean {
    const sm = this.maps.get(serviceId);
    if (!sm) return false;
    sm.clearRootCauses();
    return true;
  }

  listServices(): string[] {
    return Array.from(this.maps.keys());
  }

  exportGraphs(): TopologyGraph[] {
    return Array.from(this.maps.values()).map((sm) => sm.getGraph());
  }

  importGraphs(graphs: TopologyGraph[]): void {
    for (const g of graphs) {
      if (g && g.serviceId) {
        this.maps.set(g.serviceId, new ServiceMap(g));
      }
    }
  }
}
