// ts/service-map/service-map-api.ts - HTTP API handlers for the service map.

import { ServiceMap, demoGraph } from './service-map';
import { TopologyGraph, HealthUpdate } from './topology-utils';

export class ServiceMapAPI {
  private maps: Map<string, ServiceMap> = new Map();

  getOrCreate(serviceId: string, graph?: TopologyGraph): ServiceMap {
    let sm = this.maps.get(serviceId);
    if (!sm) {
      sm = new ServiceMap(graph ?? demoGraph());
      this.maps.set(serviceId, sm);
    }
    return sm;
  }

  getView(serviceId: string): { nodes: any[]; edges: any[]; serviceId: string; blastRadius: string[] } | null {
    const sm = this.maps.get(serviceId);
    if (!sm) return null;
    return sm.getView();
  }

  getBlastRadius(serviceId: string, ciId: string): string[] | null {
    const sm = this.maps.get(serviceId);
    if (!sm) return null;
    return sm.getBlastRadius(ciId);
  }

  applyHealthUpdate(serviceId: string, u: HealthUpdate): any | null {
    const sm = this.maps.get(serviceId);
    if (!sm) return null;
    return sm.applyHealthUpdate(u);
  }

  setRootCause(serviceId: string, ciId: string, groupId: string, score: number): boolean {
    const sm = this.maps.get(serviceId);
    if (!sm) return false;
    sm.setRootCause(ciId, groupId, score);
    return true;
  }

  listServices(): string[] {
    return Array.from(this.maps.keys());
  }
}
