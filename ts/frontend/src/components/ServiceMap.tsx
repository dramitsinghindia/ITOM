import { useState, useEffect } from 'react';
import { database, server, cpu, wifi, alertCircle, checkCircle } from 'lucide-react';
import api from '../services/api';

interface Node {
  id: string;
  name: string;
  ciClass: string;
  environment: string;
  health: string;
  openAlerts: number;
  x: number;
  y: number;
}

interface Edge {
  id: string;
  source: string;
  target: string;
  relType: string;
}

const ICONS: Record<string, React.ElementType> = {
  service: server,
  database: database,
  host: cpu,
  default: wifi,
};

function ServiceMap() {
  const [nodes, setNodes] = useState<Node[]>([]);
  const [edges, setEdges] = useState<Edge[]>([]);
  const [blast, setBlast] = useState<string[]>([]);
  const [selectedCi, setSelectedCi] = useState<string | null>(null);

  useEffect(() => {
    api.getView('checkout').then((data) => {
      setNodes(data.nodes as Node[]);
      setEdges(data.edges as Edge[]);
    });
  }, []);

  const handleBlastRadius = (ciId: string) => {
    api.getBlastRadius('checkout', ciId).then((ids) => setBlast(ids));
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

  return (
    <div className="bg-white rounded-xl shadow border border-slate-200 p-6">
      <div className="flex items-center justify-between mb-6">
        <h2 className="text-lg font-semibold">Service Map — Checkout</h2>
        <div className="flex gap-2">
          <button
            onClick={() => { setBlast([]); setSelectedCi(null); }}
            className="px-3 py-1 text-xs border border-slate-300 rounded hover:bg-slate-50"
          >
            Clear
          </button>
        </div>
      </div>

      <div className="relative h-[600px] bg-slate-50 rounded-lg border border-slate-200">
        {/* Edges */}
        {edges.map((e) => {
          const s = nodes.find((n) => n.id === e.source);
          const t = nodes.find((n) => n.id === e.target);
          if (!s || !t) return null;
          const isBlast = blast.includes(e.source) && blast.includes(e.target);
          return (
            <svg
              key={e.id}
              className="absolute w-full h-full pointer-events-none overflow-visible"
              style={{ top: 0, left: 0 }}
            >
              <line
                x1={s.x + 200}
                y1={s.y + 300}
                x2={t.x + 200}
                y2={t.y + 300}
                stroke={isBlast ? '#ef4444' : '#cbd5e1'}
                strokeWidth={isBlast ? 3 : 1.5}
                markerEnd="url(#arrow)"
              />
            </svg>
          );
        })}
        <defs>
          <marker id="arrow" markerWidth="10" markerHeight="10" refX="9" refY="3" orient="auto">
            <polygon points="0,0 10,3 0,6" fill="#94a3b8" />
          </marker>
        </defs>

        {/* Nodes */}
        {nodes.map((n) => {
          const isBlast = blast.includes(n.id);
          const isRoot = n.openAlerts > 0 && n.health === 'critical';
          const Icon = ICONS[n.ciClass] || ICONS.default;
          return (
            <div
              key={n.id}
              className="absolute flex flex-col items-center gap-1 cursor-pointer transition-all"
              style={{
                left: Math.max(0, n.x + 200),
                top: Math.max(0, n.y + 300),
              }}
              onClick={() => handleBlastRadius(n.id)}
            >
              <div
                className={`w-12 h-12 rounded-full flex items-center justify-center text-white shadow border-2 ${
                  isBlast ? 'border-red-500 scale-110' : 'border-white'
                } ${healthColor(n.health)}`}
                title={`${n.name} — ${n.health} (${n.openAlerts} alerts)`}
              >
                <Icon className="h-5 w-5" />
                <div className="absolute -bottom-2 left-1/2 -translate-x-1/2 w-px h-px bg-slate-400" />
              </div>
              <div className="text-xs font-medium text-slate-700 text-center w-16 truncate">{n.name}</div>
              <div className="text-[10px] text-slate-500">{n.openAlerts} alerts</div>
            </div>
          );
        })}
      </div>

      {selectedCi && (
        <div className="mt-4 p-4 bg-amber-50 border border-amber-200 rounded-lg">
          <h3 className="text-sm font-semibold text-amber-800 flex items-center gap-2">
            <alertCircle className="h-4 w-4" /> Blast radius from {selectedCi}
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
