import { useState } from 'react';
import { Terminal, Shield, CheckCircle, AlertTriangle } from 'lucide-react';

interface Runbook {
  id: string;
  name: string;
  risk: string;
  enabled: boolean;
}

function RunbookDashboard() {
  const [runbooks] = useState<Runbook[]>([
    { id: 'rb1', name: 'restart-deployment', risk: 'medium', enabled: true },
    { id: 'rb2', name: 'db-failover', risk: 'critical', enabled: true },
    { id: 'rb3', name: 'flush-cache', risk: 'low', enabled: true },
  ]);

  const riskColor = (risk: string) => {
    switch (risk) {
      case 'critical': return 'text-red-600 bg-red-50';
      case 'high': return 'text-orange-600 bg-orange-50';
      case 'medium': return 'text-amber-600 bg-amber-50';
      default: return 'text-green-600 bg-green-50';
    }
  };

  return (
    <div className="bg-white rounded-xl shadow border border-slate-200 p-6">
      <div className="flex items-center justify-between mb-6">
        <h2 className="text-lg font-semibold">Runbook Automation</h2>
        <div className="flex items-center gap-2">
          <Terminal className="h-5 w-5 text-blue-600" />
          <span className="text-sm font-medium text-slate-600">{runbooks.length} configured runbooks</span>
        </div>
      </div>

      <div className="grid gap-4 md:grid-cols-3 mb-6">
        {runbooks.map((rb) => (
          <div key={rb.id} className="border border-slate-200 rounded-lg p-4 flex flex-col justify-between">
            <div>
              <div className="flex items-center justify-between mb-2">
                <span className="font-mono text-sm font-semibold text-slate-800">{rb.name}</span>
                <span className={`px-2 py-0.5 text-xs font-medium rounded-full ${riskColor(rb.risk)}`}>
                  {rb.risk}
                </span>
              </div>
              <p className="text-xs text-slate-500 mb-4">ID: {rb.id} • Version 7</p>
            </div>
            <div className="flex items-center justify-between pt-3 border-t border-slate-100">
              <span className="text-xs text-green-600 flex items-center gap-1">
                <CheckCircle className="h-3 w-3" /> Enabled
              </span>
              <button className="text-xs bg-slate-900 text-white px-3 py-1 rounded hover:bg-slate-800">
                Execute Run
              </button>
            </div>
          </div>
        ))}
      </div>

      <div className="p-4 bg-blue-50 border border-blue-200 rounded-lg">
        <h3 className="text-sm font-semibold text-blue-800 flex items-center gap-2">
          <Shield className="h-4 w-4" /> Safety Guarantees
        </h3>
        <p className="text-sm text-blue-700 mt-1">
          Every runbook execution passes preflight checks (signature verification, RBAC, allow-listed actions, rate limiting, and change freeze), approval gates for high/critical risks, and automatic newest-first rollback on step failure.
        </p>
      </div>
    </div>
  );
}

export default RunbookDashboard;
