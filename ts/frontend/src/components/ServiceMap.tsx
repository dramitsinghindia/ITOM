import { useState, useEffect } from 'react';
import { Database, Server, Cpu, Wifi, AlertCircle } from 'lucide-react';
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
}

function ServiceMap({ tenantId = 'default', refreshTick = 0 }: ServiceMapProps) {
  const [services, setServices] = useState<string[]>(['checkout']);
  const [serviceId, setServiceId] = useState<string>('checkout');
  const [nodes, setNodes] = useState<ServiceNode[]>([]);
  const [edges, setEdges] = useState<ServiceEdge[]>([]);
  const [blast, setBlast] = useState<string[]>([]);
  const [selectedCi, setSelectedCi] = useState<string | null>(null);

  useEffect(() => {
    api.listServices(tenantId).then((list) => {
      setServices(list);
      if (list.length > 0 && !list.includes(serviceId)) {
        setServiceId(list[0]);
      }
    });
  }, [tenantId, serviceId]);

  useEffect(() => {
    if (refreshTick < 0) return;
    api.getView(serviceId, tenantId).then((data) => {
      setNodes(data.nodes);
      setEdges(data.edges);
      if (data.blastRadius && data.blastRadius.length > 0) {
        setBlast(data.blastRadius);
      } else {
        setBlast([]);
      }
    });
  }, [serviceId, tenantId, refreshTick]);

  const handleBlastRadius = (ciId: string) => {
    api.getBlastRadius(serviceId, ciId, tenantId).then((ids) => setBlast(ids));
    setSelectedCi(ciId);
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

  const offsetX = 320;
  const offsetY = 60;

  return (
    <div className="bg-white rounded-xl shadow border border-slate-200 p-6">
      <div className="flex items-center justify-between mb-6">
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
        <div className="flex gap-2">
          <button
            onClick={() => { setBlast([]); setSelectedCi(null); }}
            className="px-3 py-1 text-xs border border-slate-300 rounded hover:bg-slate-50"
          >
            Clear
          </button>
        </div>
      </div>

      <div className="relative h-[600px] bg-slate-50 rounded-lg border border-slate-200 overflow-hidden">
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
        <div className="mt-4 p-4 bg-amber-50 border border-amber-200 rounded-lg">
          <h3 className="text-sm font-semibold text-amber-800 flex items-center gap-2">
            <AlertCircle className="h-4 w-4" /> Blast radius from {selectedCi}
          </h3>
          <p className="text-sm text-amber-700 mt-1">
            {blast.length === 0
              ? 'No downstream dependents.'
              : `${blast.length} CI(s) would be affected: ${blast.join(', ')}`}
          </p>
        </div>
      )}
    </div>
  );
}

export default ServiceMap;
