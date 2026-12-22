import { useState, useEffect, useCallback } from 'react';
import {
  LayoutDashboard,
  AlertCircle,
  Terminal,
  ShieldAlert,
  Settings2,
  Search,
  Activity,
  CheckCircle2,
  Clock,
  Command,
} from 'lucide-react';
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
  const [focusCi, setFocusCi] = useState<string | null>(null);
  const [cmdOpen, setCmdOpen] = useState(false);
  const [cmdQuery, setCmdQuery] = useState('');
  const [kpis, setKpis] = useState({ openGroups: 0, criticalGroups: 0, pendingApprovals: 0 });
  const [health, setHealth] = useState<{ pipeline: boolean; orchestrator: boolean }>({
    pipeline: false,
    orchestrator: false,
  });

  const refreshSummary = useCallback(async () => {
    const [h, groups, runs] = await Promise.all([
      api.checkHealth(),
      api.getGroups(tenantId),
      api.getRuns(tenantId),
    ]);
    setHealth(h);
    const openGroups = groups.filter((g) => g.status !== 'resolved');
    const criticalGroups = openGroups.filter((g) => (g.root_cause?.score ?? 0) >= 0.7);
    const pendingApprovals = runs.filter((r) => r.state === 'pending_approval').length;
    setKpis({
      openGroups: openGroups.length,
      criticalGroups: criticalGroups.length,
      pendingApprovals,
    });
  }, [tenantId]);

  useEffect(() => {
    void refreshSummary();
  }, [refreshSummary, refreshTick]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        setCmdOpen((v) => !v);
      } else if (e.key === 'Escape') {
        setCmdOpen(false);
      }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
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

  const jumpTo = (targetView: View, ci?: string) => {
    if (ci) setFocusCi(ci);
    setView(targetView);
    setCmdOpen(false);
    setCmdQuery('');
  };

  const nav: { id: View; label: string; icon: React.ElementType; badge?: number }[] = [
    { id: 'map', label: 'Service Map', icon: LayoutDashboard },
    { id: 'alerts', label: 'Alerts', icon: AlertCircle, badge: kpis.openGroups },
    { id: 'runbooks', label: 'Runbooks', icon: Terminal, badge: kpis.pendingApprovals },
    { id: 'ops', label: 'Operations', icon: Settings2 },
  ];

  const quickActions = [
    { label: 'Inspect Service Map & Blast Radius', action: () => jumpTo('map') },
    { label: 'Review Open Alert Groups & RCA', action: () => jumpTo('alerts') },
    { label: 'Open Runbooks & Pending Approvals', action: () => jumpTo('runbooks') },
    { label: 'Manage Maintenance Windows & Freezes', action: () => jumpTo('ops') },
    { label: 'Focus CI: db-orders on Service Map', action: () => jumpTo('map', 'db-orders') },
    { label: 'Remediate CI: db-orders in Runbooks', action: () => jumpTo('runbooks', 'db-orders') },
  ].filter((a) => !cmdQuery.trim() || a.label.toLowerCase().includes(cmdQuery.toLowerCase()));

  const allUp = health.pipeline && health.orchestrator;

  return (
    <div className="min-h-screen bg-slate-50 text-slate-900">
      <header className="sticky top-0 z-30 border-b border-slate-200 bg-white/95 backdrop-blur px-6 py-3">
        <div className="max-w-7xl mx-auto flex flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <div className="h-9 w-9 rounded-lg bg-blue-600 flex items-center justify-center text-white shadow-sm">
              <ShieldAlert className="h-5 w-5" />
            </div>
            <div>
              <span className="font-bold text-lg tracking-tight">ITOM</span>
              <span className="ml-2 text-xs text-slate-400 hidden sm:inline">Operations & AIOps Console</span>
            </div>
          </div>

          <nav className="flex items-center gap-1 bg-slate-100 p-1 rounded-lg">
            {nav.map((item) => (
              <button
                key={item.id}
                onClick={() => setView(item.id)}
                className={`flex items-center gap-2 px-3 py-1.5 rounded-md text-sm font-medium transition-all ${
                  view === item.id
                    ? 'bg-white text-blue-600 shadow-sm'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                <item.icon className="h-4 w-4" />
                <span>{item.label}</span>
                {typeof item.badge === 'number' && item.badge > 0 && (
                  <span className="px-1.5 py-0.2 rounded-full text-[10px] font-semibold bg-red-100 text-red-700">
                    {item.badge}
                  </span>
                )}
              </button>
            ))}
          </nav>

          <div className="flex items-center gap-3">
            <button
              onClick={() => setCmdOpen(true)}
              className="hidden md:flex items-center gap-2 px-2.5 py-1.5 rounded-lg border border-slate-200 bg-slate-50 text-xs text-slate-500 hover:border-slate-300"
              title="Quick jump (Ctrl+K)"
            >
              <Search className="h-3.5 w-3.5" />
              <span>Quick jump…</span>
              <kbd className="px-1 py-0.5 text-[10px] bg-white border border-slate-200 rounded">Ctrl+K</kbd>
            </button>

            <label className="flex items-center gap-1.5 text-xs text-slate-500">
              <span>Tenant:</span>
              <select
                value={tenantId}
                onChange={(e) => setTenantId(e.target.value)}
                className="border border-slate-300 rounded-md px-2 py-1 text-xs font-medium text-slate-700 bg-white"
              >
                <option value="default">default</option>
                <option value="t1">t1</option>
                <option value="t2">t2</option>
              </select>
            </label>

            <div
              className="flex items-center gap-1.5 px-2.5 py-1 rounded-full bg-slate-100 text-xs text-slate-600"
              title={`Pipeline: ${health.pipeline ? 'UP' : 'OFFLINE'} | Orchestrator: ${health.orchestrator ? 'UP' : 'OFFLINE'}`}
            >
              <span className={`w-2 h-2 rounded-full ${allUp ? 'bg-green-500' : 'bg-amber-500'}`} />
              <span>{allUp ? 'Live' : 'Partial / Demo'}</span>
            </div>
          </div>
        </div>
      </header>

      <div className="max-w-7xl mx-auto px-6 pt-5 space-y-5">
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
          <button
            onClick={() => setView('alerts')}
            className="text-left bg-white rounded-xl border border-slate-200 p-3.5 hover:border-blue-300 transition flex items-center justify-between"
          >
            <div>
              <div className="text-[11px] font-medium text-slate-500 uppercase">Open Alert Groups</div>
              <div className="text-xl font-bold mt-0.5">{kpis.openGroups}</div>
            </div>
            <Activity className={`h-5 w-5 ${kpis.openGroups > 0 ? 'text-amber-500' : 'text-slate-300'}`} />
          </button>

          <button
            onClick={() => setView('alerts')}
            className="text-left bg-white rounded-xl border border-slate-200 p-3.5 hover:border-red-300 transition flex items-center justify-between"
          >
            <div>
              <div className="text-[11px] font-medium text-slate-500 uppercase">High-Risk RCA</div>
              <div className={`text-xl font-bold mt-0.5 ${kpis.criticalGroups > 0 ? 'text-red-600' : ''}`}>
                {kpis.criticalGroups}
              </div>
            </div>
            <AlertCircle className={`h-5 w-5 ${kpis.criticalGroups > 0 ? 'text-red-500' : 'text-slate-300'}`} />
          </button>

          <button
            onClick={() => setView('runbooks')}
            className="text-left bg-white rounded-xl border border-slate-200 p-3.5 hover:border-amber-300 transition flex items-center justify-between"
          >
            <div>
              <div className="text-[11px] font-medium text-slate-500 uppercase">Pending Approvals</div>
              <div className={`text-xl font-bold mt-0.5 ${kpis.pendingApprovals > 0 ? 'text-amber-600' : ''}`}>
                {kpis.pendingApprovals}
              </div>
            </div>
            <Clock className={`h-5 w-5 ${kpis.pendingApprovals > 0 ? 'text-amber-500' : 'text-slate-300'}`} />
          </button>

          <button
            onClick={() => setView('ops')}
            className="text-left bg-white rounded-xl border border-slate-200 p-3.5 hover:border-green-300 transition flex items-center justify-between"
          >
            <div>
              <div className="text-[11px] font-medium text-slate-500 uppercase">Backend Link</div>
              <div className="text-sm font-semibold mt-1 text-slate-700">
                Pipe {health.pipeline ? '✓' : '•'} / Orch {health.orchestrator ? '✓' : '•'}
              </div>
            </div>
            <CheckCircle2 className={`h-5 w-5 ${allUp ? 'text-green-500' : 'text-slate-300'}`} />
          </button>
        </div>

        <main className="pb-8">
          {view === 'map' && (
            <ServiceMap
              tenantId={tenantId}
              refreshTick={refreshTick}
              focusCi={focusCi}
              onRemediateCi={(ci) => jumpTo('runbooks', ci)}
              onScheduleMaintenance={() => jumpTo('ops')}
            />
          )}
          {view === 'alerts' && (
            <AlertList
              tenantId={tenantId}
              refreshTick={refreshTick}
              onInspectCi={(ci) => jumpTo('map', ci)}
              onRemediateCi={(ci) => jumpTo('runbooks', ci)}
            />
          )}
          {view === 'runbooks' && (
            <RunbookDashboard
              tenantId={tenantId}
              refreshTick={refreshTick}
              initialTargetCi={focusCi}
            />
          )}
          {view === 'ops' && <OperationsPanel tenantId={tenantId} />}
        </main>
      </div>

      {cmdOpen && (
        <div
          className="fixed inset-0 z-50 bg-slate-900/40 flex items-start justify-center pt-24 px-4"
          onClick={() => setCmdOpen(false)}
        >
          <div
            className="w-full max-w-lg bg-white rounded-xl shadow-2xl border border-slate-200 overflow-hidden"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center gap-2 px-4 py-3 border-b border-slate-200">
              <Command className="h-4 w-4 text-slate-400" />
              <input
                autoFocus
                value={cmdQuery}
                onChange={(e) => setCmdQuery(e.target.value)}
                placeholder="Jump to Service Map, Alerts, Runbooks, or a CI…"
                className="w-full text-sm outline-none"
              />
            </div>
            <div className="p-2 max-h-72 overflow-y-auto">
              {quickActions.map((a) => (
                <button
                  key={a.label}
                  onClick={a.action}
                  className="w-full text-left px-3 py-2 text-sm rounded-lg hover:bg-blue-50 hover:text-blue-700 transition"
                >
                  {a.label}
                </button>
              ))}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

export default App;
