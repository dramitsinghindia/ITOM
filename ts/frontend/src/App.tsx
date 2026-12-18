import { useState, useEffect } from 'react';
import { LayoutDashboard, AlertCircle, Terminal, ShieldAlert, Settings2 } from 'lucide-react';
import ServiceMap from './components/ServiceMap';
import AlertList from './components/AlertList';
import RunbookDashboard from './components/RunbookDashboard';
import OperationsPanel from './components/OperationsPanel';
import api from './services/api';

type View = 'map' | 'alerts' | 'runbooks' | 'ops';

function App() {
  const [view, setView] = useState<View>('map');
  const [tenantId, setTenantId] = useState<string>('default');
  const [refreshTick, setRefreshTick] = useState<number>(0);
  const [health, setHealth] = useState<{ pipeline: boolean; orchestrator: boolean }>({
    pipeline: false,
    orchestrator: false,
  });

  useEffect(() => {
    api.checkHealth().then(setHealth);
  }, []);

  useEffect(() => {
    if (typeof EventSource === 'undefined') return;
    const sources: EventSource[] = [];
    const onLiveEvent = () => setRefreshTick((t) => t + 1);
    try {
      const pipeStream = new EventSource(`${api.pipelineUrl}/v1/stream?tenant_id=${encodeURIComponent(tenantId)}`);
      pipeStream.addEventListener('group.updated', onLiveEvent);
      sources.push(pipeStream);
    } catch {
      // Ignore SSE errors when offline
    }
    try {
      const orchStream = new EventSource(`${api.orchestratorUrl}/v1/stream?tenant_id=${encodeURIComponent(tenantId)}`);
      orchStream.addEventListener('run.updated', onLiveEvent);
      orchStream.addEventListener('service-map.updated', onLiveEvent);
      sources.push(orchStream);
    } catch {
      // Ignore SSE errors when offline
    }
    return () => {
      for (const s of sources) s.close();
    };
  }, [tenantId]);

  const nav: { id: View; label: string; icon: React.ElementType }[] = [
    { id: 'map', label: 'Service Map', icon: LayoutDashboard },
    { id: 'alerts', label: 'Alerts', icon: AlertCircle },
    { id: 'runbooks', label: 'Runbooks', icon: Terminal },
    { id: 'ops', label: 'Operations', icon: Settings2 },
  ];

  const allUp = health.pipeline && health.orchestrator;

  return (
    <div className="min-h-screen bg-gray-50 text-slate-900">
      <nav className="border-b border-slate-200 bg-white px-6 py-4">
        <div className="max-w-7xl mx-auto flex items-center justify-between gap-6">
          <div className="flex items-center gap-2">
            <ShieldAlert className="h-8 w-8 text-blue-600" />
            <span className="font-bold text-xl tracking-tight">ITOM</span>
          </div>
          <div className="flex gap-4">
            {nav.map((item) => (
              <button
                key={item.id}
                onClick={() => setView(item.id)}
                className={`flex items-center gap-2 text-sm font-medium pb-1 transition-colors ${
                  view === item.id
                    ? 'text-blue-600 border-b-2 border-blue-600'
                    : 'text-slate-500 hover:text-slate-700'
                }`}
              >
                <item.icon className="h-5 w-5" />
                {item.label}
              </button>
            ))}
          </div>
          <div className="flex items-center gap-4">
            <label className="flex items-center gap-1.5 text-xs text-slate-500">
              <span>Tenant:</span>
              <select
                value={tenantId}
                onChange={(e) => setTenantId(e.target.value)}
                className="border border-slate-300 rounded px-2 py-1 text-xs text-slate-700 bg-white"
              >
                <option value="default">default</option>
                <option value="t1">t1</option>
                <option value="t2">t2</option>
              </select>
            </label>
            <div className="flex items-center gap-2 text-xs text-slate-500">
              <span className={`w-2 h-2 rounded-full ${allUp ? 'bg-green-500' : 'bg-amber-500'}`}></span>
              {allUp ? 'Live backends connected' : 'Demo / partial mode'}
            </div>
          </div>
        </div>
      </nav>

      <div className="max-w-7xl mx-auto p-6">
        {view === 'map' && <ServiceMap tenantId={tenantId} refreshTick={refreshTick} />}
        {view === 'alerts' && <AlertList tenantId={tenantId} refreshTick={refreshTick} />}
        {view === 'runbooks' && <RunbookDashboard tenantId={tenantId} refreshTick={refreshTick} />}
        {view === 'ops' && <OperationsPanel tenantId={tenantId} />}
      </div>
    </div>
  );
}

export default App;
