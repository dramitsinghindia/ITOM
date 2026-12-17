import { useState } from 'react';
import { LayoutDashboard, AlertCircle, Terminal, ShieldAlert, BarChart3 } from 'lucide-react';
import ServiceMap from './components/ServiceMap';
import AlertList from './components/AlertList';
import RunbookDashboard from './components/RunbookDashboard';

type View = 'map' | 'alerts' | 'runbooks';

function App() {
  const [view, setView] = useState<View>('map');

  const nav: { id: View; label: string; icon: React.ElementType }[] = [
    { id: 'map', label: 'Service Map', icon: LayoutDashboard },
    { id: 'alerts', label: 'Alerts', icon: AlertCircle },
    { id: 'runbooks', label: 'Runbooks', icon: Terminal },
  ];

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
                className={`flex items-center gap-2 text-sm font-medium transition-colors ${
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
          <div className="flex items-center gap-2 text-xs text-slate-400">
            <span className="w-2 h-2 rounded-full bg-green-500"></span>
            System operational
          </div>
        </div>
      </nav>

      <div className="max-w-7xl mx-auto p-6">
        {view === 'map' && <ServiceMap />}
        {view === 'alerts' && <AlertList />}
        {view === 'runbooks' && <RunbookDashboard />}
      </div>
    </div>
  );
}

export default App;
