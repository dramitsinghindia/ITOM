// ts/service-map/service-map.test.ts - tests for topology-utils and ServiceMap.

import { blastRadius, layeredLayout, applyHealthUpdate } from './topology-utils';
import { ServiceMap, demoGraph } from './service-map';
import { ServiceMapAPI } from './service-map-api';

function check(cond: boolean, msg: string) {
  if (!cond) throw new Error('FAIL: ' + msg);
}

function main() {
  const graph = demoGraph();
  const sm = new ServiceMap(graph);

  const blast = sm.getBlastRadius('db-orders');
  check(
    blast.join(',') === 'app-cart,app-catalog,app-pay,svc-checkout',
    `unexpected blast radius: ${blast.join(',')}`,
  );

  const view = sm.getView();
  check(view.nodes.length === 6, '6 nodes in view');
  check(view.blastRadius.join(',') === 'app-cart,app-catalog,app-pay,svc-checkout', 'view computes root cause blast radius');
  const dbNode = view.nodes.find((n) => n.id === 'db-orders')!;
  const svcNode = view.nodes.find((n) => n.id === 'svc-checkout')!;
  check(dbNode.name === 'Orders DB' && dbNode.ciClass === 'database', 'node metadata included in view');
  check(svcNode.y < dbNode.y, 'top-down layered layout places services above databases');

  // Cycle tolerance in layeredLayout
  const cyclic = layeredLayout(
    [{ id: 'a' }, { id: 'b' }],
    [
      { id: 'c1', source: 'a', target: 'b', relType: 'depends_on' },
      { id: 'c2', source: 'b', target: 'a', relType: 'depends_on' },
    ],
  );
  check(cyclic.size === 2, 'cyclic layout terminates');

  // Health update
  const updatedNodes = applyHealthUpdate(graph.nodes, {
    ciId: 'db-orders',
    health: 'healthy',
    openAlerts: 0,
    rootCause: null,
  });
  check(updatedNodes.find((n) => n.id === 'db-orders')!.health === 'healthy', 'health update applied');

  // ServiceMapAPI dynamic CRUD
  const api = new ServiceMapAPI();
  api.getOrCreate('checkout');
  check(api.listServices().includes('checkout'), 'service registered');
  check(api.getBlastRadius('missing', 'db-orders') === null, 'missing service returns null');
  check(blastRadius(graph.edges, 'svc-checkout').size === 0, 'top-level service has empty blast radius');

  // Dynamic service creation, node upsert, edge add, and deletion
  const billingView = api.putGraph('billing', {
    serviceId: 'billing',
    nodes: [{ id: 'svc-billing', name: 'Billing API', ciClass: 'service', health: 'healthy', openAlerts: 0 }],
    edges: [],
  });
  check(billingView.nodes.length === 1, 'created dynamic billing service');
  api.upsertNode('billing', { id: 'db-billing', name: 'Billing DB', ciClass: 'database', health: 'critical', openAlerts: 2 });
  const afterEdge = api.addEdge('billing', { id: 'be1', source: 'svc-billing', target: 'db-billing', relType: 'depends_on' });
  check(afterEdge.edges.length === 1, 'added dependency edge');
  check(api.getBlastRadius('billing', 'db-billing')!.join(',') === 'svc-billing', 'dynamic blast radius computed');
  api.removeEdge('billing', 'be1');
  check(api.getView('billing')!.edges.length === 0, 'removed edge');
  api.removeNode('billing', 'db-billing');
  check(api.getView('billing')!.nodes.length === 1, 'removed node');

  console.log('all service-map checks passed');
}

main();
