// lib/topology-utils.ts - pure graph helpers shared by the map and its tests.

export type Health = 'healthy' | 'warning' | 'major' | 'critical' | 'maintenance' | 'unknown';

export interface CiSummary {
  id: string;
  name: string;
  ciClass: string;
  environment?: string;
  health: Health;
  openAlerts: number;
  /** Set when the correlation engine ranks this CI as a group's probable root cause. */
  rootCause?: { groupId: string; score: number };
}

/** source depends on target: a failure travels from target to source. */
export interface CiEdge { id: string; source: string; target: string; relType: string }

export interface TopologyGraph { serviceId: string; nodes: CiSummary[]; edges: CiEdge[] }

export interface HealthUpdate {
  ciId: string;
  health: Health;
  openAlerts: number;
  rootCause?: { groupId: string; score: number } | null;
}

/** Every CI that transitively depends on `ciId`: what breaks if it fails. */
export function blastRadius(edges: CiEdge[], ciId: string): Set<string> {
  const dependents = new Map<string, string[]>();
  for (const e of edges) {
    const list = dependents.get(e.target);
    if (list) list.push(e.source);
    else dependents.set(e.target, [e.source]);
  }
  const seen = new Set<string>();
  const queue = [ciId];
  while (queue.length > 0) {
    const current = queue.shift()!;
    for (const d of dependents.get(current) ?? []) {
      if (!seen.has(d) && d !== ciId) {
        seen.add(d);
        queue.push(d);
      }
    }
  }
  return seen;
}

/**
 * Layered top-down layout: a node sits one row below the deepest node that
 * depends on it, so business services are at the top and infrastructure at
 * the bottom. Cycles are tolerated: depth stops growing at the node count.
 */
export function layeredLayout(
  nodes: { id: string }[],
  edges: CiEdge[],
  spacing = { x: 240, y: 140 },
): Map<string, { x: number; y: number }> {
  const depth = new Map<string, number>(nodes.map((n) => [n.id, 0]));
  for (let pass = 0; pass < nodes.length; pass++) {
    let changed = false;
    for (const e of edges) {
      const d = (depth.get(e.source) ?? 0) + 1;
      if (depth.has(e.target) && d > depth.get(e.target)! && d < nodes.length) {
        depth.set(e.target, d);
        changed = true;
      }
    }
    if (!changed) break;
  }
  const rows = new Map<number, string[]>();
  for (const n of nodes) {
    const d = depth.get(n.id)!;
    rows.set(d, [...(rows.get(d) ?? []), n.id]);
  }
  const positions = new Map<string, { x: number; y: number }>();
  for (const [d, ids] of rows) {
    ids.sort();
    const offset = ((ids.length - 1) * spacing.x) / 2;
    ids.forEach((id, i) => positions.set(id, { x: i * spacing.x - offset, y: d * spacing.y }));
  }
  return positions;
}

export function applyHealthUpdate(nodes: CiSummary[], u: HealthUpdate): CiSummary[] {
  return nodes.map((n) =>
    n.id === u.ciId
      ? { ...n, health: u.health, openAlerts: u.openAlerts, rootCause: u.rootCause ?? undefined }
      : n,
  );
}
