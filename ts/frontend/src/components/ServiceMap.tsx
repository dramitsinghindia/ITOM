import { useState, useEffect, useCallback } from 'react';
import { Database, Server, Cpu, Wifi, AlertCircle, Plus, Pencil, Trash2 } from 'lucide-react';
import api, { ServiceNode, ServiceEdge } from '../services/api';

const ICONS: Record<string, React.ElementType> = {
  service: Server,
  database: Database,
  host: Cpu,
  default: Wifi,
};

interface ServiceMapProps {
  tenantId?: string;
  refreshTick?: number;
  focusCi?: string | null;
  onRemediateCi?: (ciId: string) => void;
  onScheduleMaintenance?: () => void;
}

function ServiceMap({
  tenantId = 'default',
  refreshTick = 0,
  focusCi = null,
  onRemediateCi,
  onScheduleMaintenance,
}: ServiceMapProps) {
  const [services, setServices] = useState<string[]>(['checkout']);
  const [serviceId, setServiceId] = useState<string>('checkout');
  const [nodes, setNodes] = useState<ServiceNode[]>([]);
  const [edges, setEdges] = useState<ServiceEdge[]>([]);
  const [blast, setBlast] = useState<string[]>([]);
  const [selectedCi, setSelectedCi] = useState<string | null>(null);
  const [editMode, setEditMode] = useState<boolean>(false);
  const [newServiceId, setNewServiceId] = useState<string>('');
  const [nodeId, setNodeId] = useState<string>('');
  const [nodeName, setNodeName] = useState<string>('');
  const [nodeClass, setNodeClass] = useState<string>('service');
  const [edgeSource, setEdgeSource] = useState<string>('');
  const [edgeTarget, setEdgeTarget] = useState<string>('');
  const [edgeRel, setEdgeRel] = useState<string>('depends_on');
  const [statusMsg, setStatusMsg] = useState<string | null>(null);

  const loadServices = useCallback(async () => {
    const list = await api.listServices(tenantId);
    setServices(list);
    return list;
  }, [tenantId]);

  useEffect(() => {
    loadServices().then((list) => {
      if (list.length > 0 && !list.includes(serviceId)) {
        setServiceId(list[0]);
      }
    });
  }, [loadServices, serviceId]);

  useEffect(() => {
    if (refreshTick < 0) return;
    api.getView(serviceId, tenantId).then((data) => {
      setNodes(data.nodes);
      setEdges(data.edges);
      setBlast(data.blastRadius && data.blastRadius.length > 0 ? data.blastRadius : []);
      if (focusCi && data.nodes.some((n) => n.id === focusCi)) {
        setSelectedCi(focusCi);
        api.getBlastRadius(serviceId, focusCi, tenantId).then((ids) => setBlast(ids));
      }
    });
  }, [serviceId, tenantId, refreshTick, focusCi]);

  const applyView = (data: { nodes: ServiceNode[]; edges: ServiceEdge[]; blastRadius?: string[] }) => {
    setNodes(data.nodes);
    setEdges(data.edges);
    setBlast(data.blastRadius ?? []);
  };

  const handleBlastRadius = (ciId: string) => {
    api.getBlastRadius(serviceId, ciId, tenantId).then((ids) => setBlast(ids));
    setSelectedCi(ciId);
  };

  const handleCreateService = async () => {
    const id = newServiceId.trim().toLowerCase().replace(/[^a-z0-9-_]/g, '-');
    if (!id) return;
    try {
      const view = await api.putServiceGraph(
        tenantId,
        id,
        [{ id: `svc-${id}`, name: `${id} Service`, ciClass: 'service', environment: 'prod', health: 'healthy', openAlerts: 0 }],
        [],
      );
      await loadServices();
      setServiceId(id);
      applyView(view);
      setNewServiceId('');
      setSelectedCi(null);
      setStatusMsg(`Created service map '${id}'`);
    } catch (e) {
      setStatusMsg(`Create failed: ${(e as Error).message}`);
    }
  };

  const handleAddNode = async () => {
    if (!nodeId.trim()) return;
    try {
      const view = await api.upsertServiceNode(tenantId, serviceId, {
        id: nodeId.trim(),
        name: nodeName.trim() || nodeId.trim(),
        ciClass: nodeClass,
        environment: 'prod',
        health: 'healthy',
      });
      applyView(view);
      setNodeId('');
      setNodeName('');
      setStatusMsg(`Saved CI '${nodeId.trim()}' on '${serviceId}'`);
    } catch (e) {
      setStatusMsg(`Save node failed: ${(e as Error).message}`);
    }
  };

  const handleAddEdge = async () => {
    if (!edgeSource.trim() || !edgeTarget.trim()) return;
    try {
      const view = await api.addServiceEdge(tenantId, serviceId, {
        source: edgeSource.trim(),
        target: edgeTarget.trim(),
        relType: edgeRel,
      });
      applyView(view);
      setEdgeSource('');
      setEdgeTarget('');
      setStatusMsg(`Added edge ${edgeSource.trim()} → ${edgeTarget.trim()}`);
    } catch (e) {
      setStatusMsg(`Add edge failed: ${(e as Error).message}`);
    }
  };

  const handleDeleteSelectedNode = async () => {
    if (!selectedCi) return;
    try {
      const view = await api.deleteServiceNode(tenantId, serviceId, selectedCi);
      applyView(view);
      setStatusMsg(`Removed CI '${selectedCi}'`);
      setSelectedCi(null);
    } catch (e) {
      setStatusMsg(`Delete failed: ${(e as Error).message}`);
    }
  };

  const handleDeleteEdge = async (edgeId: string) => {
    try {
      const view = await api.deleteServiceEdge(tenantId, serviceId, edgeId);
      applyView(view);
    } catch (e) {
      setStatusMsg(`Delete edge failed: ${(e as Error).message}`);
    }
  };

  const healthColor = (health: string) => {
    switch (health) {
      case 'critical': return 'bg-red-500';
      case 'major': return 'bg-orange-500';
      case 'warning': return 'bg-amber-500';
      case 'maintenance': return 'bg-gray-500';
      case 'healthy': return 'bg-green-500';
      default: return 'bg-gray-400';
    }
  };

  const minX = nodes.length > 0 ? Math.min(...nodes.map((n) => n.x)) : 0;
  const maxX = nodes.length > 0 ? Math.max(...nodes.map((n) => n.x)) : 0;
  const offsetX = Math.max(80, 420 - (minX + maxX) / 2);
  const offsetY = 50;

  return (
    <div className="bg-white rounded-xl shadow border border-slate-200 p-6">
      <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
        <div className="flex items-center gap-3">
          <h2 className="text-lg font-semibold">Service Map</h2>
          <select
            value={serviceId}
            onChange={(e) => {
              setServiceId(e.target.value);
              setSelectedCi(null);
            }}
            className="border border-slate-300 rounded px-2.5 py-1 text-xs font-medium text-slate-700 bg-white"
          >
            {services.map((s) => (
              <option key={s} value={s}>{s}</option>
            ))}
          </select>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <button
            onClick={() => setEditMode(!editMode)}
            className={`flex items-center gap-1 px-3 py-1 text-xs rounded border ${
              editMode ? 'bg-blue-600 text-white border-blue-600' : 'border-slate-300 hover:bg-slate-50'
            }`}
          >
            <Pencil className="h-3.5 w-3.5" /> {editMode ? 'Close Editor' : 'Edit Topology'}
          </button>
          <button
            onClick={() => { setBlast([]); setSelectedCi(null); }}
            className="px-3 py-1 text-xs border border-slate-300 rounded hover:bg-slate-50"
          >
            Clear
          </button>
        </div>
      </div>

      {statusMsg && (
        <div className="mb-4 p-2.5 rounded bg-slate-100 text-xs font-mono text-slate-800">{statusMsg}</div>
      )}

      {editMode && (
        <div className="mb-4 p-4 bg-slate-50 border border-slate-200 rounded-lg space-y-3">
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-xs font-semibold text-slate-700 w-24">New Service:</span>
            <input
              value={newServiceId}
              onChange={(e) => setNewServiceId(e.target.value)}
              placeholder="e.g. billing"
              className="border border-slate-300 rounded px-2 py-1 text-xs w-40 bg-white"
            />
            <button
              onClick={handleCreateService}
              className="flex items-center gap-1 px-2.5 py-1 bg-slate-900 text-white text-xs rounded hover:bg-slate-800"
            >
              <Plus className="h-3 w-3" /> Create Service
            </button>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <span className="text-xs font-semibold text-slate-700 w-24">Upsert CI:</span>
            <input
              value={nodeId}
              onChange={(e) => setNodeId(e.target.value)}
              placeholder="CI id (e.g. db-billing)"
              className="border border-slate-300 rounded px-2 py-1 text-xs w-40 bg-white"
            />
            <input
              value={nodeName}
              onChange={(e) => setNodeName(e.target.value)}
              placeholder="Display name"
              className="border border-slate-300 rounded px-2 py-1 text-xs w-40 bg-white"
            />
            <select
              value={nodeClass}
              onChange={(e) => setNodeClass(e.target.value)}
              className="border border-slate-300 rounded px-2 py-1 text-xs bg-white"
            >
              <option value="service">service</option>
              <option value="database">database</option>
              <option value="host">host</option>
            </select>
            <button
              onClick={handleAddNode}
              className="flex items-center gap-1 px-2.5 py-1 bg-blue-600 text-white text-xs rounded hover:bg-blue-700"
            >
              <Plus className="h-3 w-3" /> Save Node
            </button>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <span className="text-xs font-semibold text-slate-700 w-24">Add Edge:</span>
            <input
              value={edgeSource}
              onChange={(e) => setEdgeSource(e.target.value)}
              placeholder="source CI"
              className="border border-slate-300 rounded px-2 py-1 text-xs w-36 bg-white"
            />
            <span className="text-xs text-slate-400">→</span>
            <input
              value={edgeTarget}
              onChange={(e) => setEdgeTarget(e.target.value)}
              placeholder="target dependency"
              className="border border-slate-300 rounded px-2 py-1 text-xs w-36 bg-white"
            />
            <select
              value={edgeRel}
              onChange={(e) => setEdgeRel(e.target.value)}
              className="border border-slate-300 rounded px-2 py-1 text-xs bg-white"
            >
              <option value="depends_on">depends_on</option>
              <option value="runs_on">runs_on</option>
              <option value="connects_to">connects_to</option>
            </select>
            <button
              onClick={handleAddEdge}
              className="flex items-center gap-1 px-2.5 py-1 bg-indigo-600 text-white text-xs rounded hover:bg-indigo-700"
            >
              <Plus className="h-3 w-3" /> Add Edge
            </button>
          </div>

          {edges.length > 0 && (
            <div className="pt-2 border-t border-slate-200 flex flex-wrap gap-2">
              {edges.map((e) => (
                <span key={e.id} className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded bg-white border border-slate-200 text-[11px] font-mono">
                  {e.source} → {e.target}
                  <button onClick={() => handleDeleteEdge(e.id)} className="text-red-500 hover:text-red-700" title="Remove edge">
                    <Trash2 className="h-3 w-3" />
                  </button>
                </span>
              ))}
            </div>
          )}
        </div>
      )}

      <div className="flex flex-wrap items-center gap-3 text-[11px] text-slate-600 mb-3">
        <span className="font-medium text-slate-700">Legend:</span>
        <span className="inline-flex items-center gap-1"><span className="w-2.5 h-2.5 rounded-full bg-green-500" /> Healthy</span>
        <span className="inline-flex items-center gap-1"><span className="w-2.5 h-2.5 rounded-full bg-amber-500" /> Warning</span>
        <span className="inline-flex items-center gap-1"><span className="w-2.5 h-2.5 rounded-full bg-red-500" /> Critical</span>
        <span className="inline-flex items-center gap-1"><span className="w-2.5 h-2.5 rounded-full ring-2 ring-red-500 bg-red-100" /> RCA / Blast Radius</span>
        <span className="ml-auto text-slate-400">Click any CI node to trace downstream blast radius</span>
      </div>

      <div className="relative h-[560px] bg-slate-50 rounded-lg border border-slate-200 overflow-auto">
        <svg className="absolute w-full h-full pointer-events-none" style={{ top: 0, left: 0 }}>
          <defs>
            <marker id="arrow" markerWidth="10" markerHeight="10" refX="9" refY="3" orient="auto">
              <polygon points="0,0 10,3 0,6" fill="#94a3b8" />
            </marker>
          </defs>
          {edges.map((e) => {
            const s = nodes.find((n) => n.id === e.source);
            const t = nodes.find((n) => n.id === e.target);
            if (!s || !t) return null;
            const isBlast = blast.includes(e.source) && (blast.includes(e.target) || e.target === selectedCi);
            return (
              <line
                key={e.id}
                x1={s.x + offsetX + 24}
                y1={s.y + offsetY + 24}
                x2={t.x + offsetX + 24}
                y2={t.y + offsetY + 24}
                stroke={isBlast ? '#ef4444' : '#cbd5e1'}
                strokeWidth={isBlast ? 3 : 1.5}
                markerEnd="url(#arrow)"
              />
            );
          })}
        </svg>

        {nodes.map((n) => {
          const isBlast = blast.includes(n.id);
          const isRoot = Boolean(n.rootCause);
          const Icon = ICONS[n.ciClass] || ICONS.default;
          return (
            <div
              key={n.id}
              className="absolute flex flex-col items-center gap-1 cursor-pointer transition-all"
              style={{
                left: Math.max(0, n.x + offsetX),
                top: Math.max(0, n.y + offsetY),
              }}
              onClick={() => handleBlastRadius(n.id)}
            >
              <div
                className={`w-12 h-12 rounded-full flex items-center justify-center text-white shadow border-2 ${
                  isRoot
                    ? 'border-red-600 ring-4 ring-red-200 scale-110'
                    : isBlast
                      ? 'border-red-500 scale-105'
                      : 'border-white'
                } ${healthColor(n.health)}`}
                title={`${n.name || n.id} — ${n.health} (${n.openAlerts} alerts)${isRoot ? ` | Root Cause score ${n.rootCause!.score}` : ''}`}
              >
                <Icon className="h-5 w-5" />
              </div>
              <div className="text-xs font-medium text-slate-700 text-center w-24 truncate">
                {n.name || n.id}
              </div>
              <div className="text-[10px] text-slate-500">
                {n.openAlerts} alerts{isRoot ? ' • RCA' : ''}
              </div>
            </div>
          );
        })}
      </div>

      {selectedCi && (
        <div className="mt-4 p-4 bg-amber-50 border border-amber-200 rounded-lg flex flex-wrap items-center justify-between gap-4">
          <div>
            <h3 className="text-sm font-semibold text-amber-800 flex items-center gap-2">
              <AlertCircle className="h-4 w-4" /> Blast radius from {selectedCi}
            </h3>
            <p className="text-sm text-amber-700 mt-1">
              {blast.length === 0
                ? 'No downstream dependents.'
                : `${blast.length} CI(s) would be affected: ${blast.join(', ')}`}
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            {onRemediateCi && (
              <button
                onClick={() => onRemediateCi(selectedCi)}
                className="px-3 py-1.5 bg-blue-600 text-white text-xs font-medium rounded hover:bg-blue-700"
              >
                Remediate {selectedCi}
              </button>
            )}
            {onScheduleMaintenance && (
              <button
                onClick={onScheduleMaintenance}
                className="px-3 py-1.5 bg-white border border-amber-300 text-amber-900 text-xs font-medium rounded hover:bg-amber-100"
              >
                Schedule Maintenance
              </button>
            )}
            {editMode && (
              <button
                onClick={handleDeleteSelectedNode}
                className="flex items-center gap-1 px-3 py-1.5 bg-red-600 text-white text-xs rounded hover:bg-red-700"
              >
                <Trash2 className="h-3.5 w-3.5" /> Delete {selectedCi}
              </button>
            )}
          </div>
        </div>
      )}
    </div>
  );
}

export default ServiceMap;
