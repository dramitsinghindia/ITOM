// ts/service-map/index.ts - public exports for the service-map module.

export {
  ServiceMap,
  demoGraph,
  type NodePosition,
  type ServiceMapView,
} from './service-map';
export { ServiceMapAPI } from './service-map-api';
export type { Health, CiSummary, CiEdge, TopologyGraph, HealthUpdate } from './topology-utils';
