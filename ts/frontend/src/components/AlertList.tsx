import { useState, useEffect } from 'react';
import { Bell, CheckCircle2, AlertTriangle } from 'lucide-react';
import api, { AlertGroup } from '../services/api';

interface AlertListProps {
  tenantId?: string;
}

function AlertList({ tenantId = 'default' }: AlertListProps) {
  const [groups, setGroups] = useState<AlertGroup[]>([]);
  const [loading, setLoading] = useState(true);
  const [selected, setSelected] = useState<AlertGroup | null>(null);

  useEffect(() => {
    setLoading(true);
    setSelected(null);
    api.getGroups(tenantId).then((data) => {
      setGroups(data);
      setLoading(false);
    });
  }, [tenantId]);

  const sevColor = (score: number) => {
    if (score > 0.7) return 'text-red-600 bg-red-50';
    if (score > 0.4) return 'text-amber-600 bg-amber-50';
    return 'text-green-600 bg-green-50';
  };

  const hasHighRisk = groups.some((g) => (g.root_cause?.score ?? 0) > 0.7 && g.status !== 'resolved');

  return (
    <div className="bg-white rounded-xl shadow border border-slate-200 p-6">
      <div className="flex items-center justify-between mb-6">
        <h2 className="text-lg font-semibold">Alert Groups ({tenantId})</h2>
        <div className="flex items-center gap-2">
          <Bell className={`h-5 w-5 ${hasHighRisk ? 'text-red-500 animate-pulse' : 'text-slate-400'}`} />
          <span className="text-sm font-medium text-slate-600">{groups.length} groups</span>
        </div>
      </div>

      {loading ? (
        <p className="text-slate-500">Loading groups…</p>
      ) : groups.length === 0 ? (
        <p className="text-slate-500">No active alert groups for tenant {tenantId}.</p>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="border-b border-slate-200">
                <th className="pb-3 text-xs font-semibold text-slate-500 uppercase">Group</th>
                <th className="pb-3 text-xs font-semibold text-slate-500 uppercase">Tenant</th>
                <th className="pb-3 text-xs font-semibold text-slate-500 uppercase">Status</th>
                <th className="pb-3 text-xs font-semibold text-slate-500 uppercase">Root Cause</th>
                <th className="pb-3 text-xs font-semibold text-slate-500 uppercase">Score</th>
                <th className="pb-3 text-xs font-semibold text-slate-500 uppercase">Alerts</th>
                <th className="pb-3 text-xs font-semibold text-slate-500 uppercase">Opened</th>
                <th className="pb-3 text-xs font-semibold text-slate-500 uppercase">Actions</th>
              </tr>
            </thead>
            <tbody>
              {groups.map((g) => (
                <tr key={g.group_id} className="border-b border-slate-100 hover:bg-slate-50">
                  <td className="py-3 text-sm font-mono text-slate-700">{g.group_id}</td>
                  <td className="py-3 text-sm text-slate-600">{g.tenant_id}</td>
                  <td className="py-3 text-xs font-medium text-slate-600">{g.status ?? 'open'}</td>
                  <td className="py-3 text-sm text-slate-700">{g.root_cause?.ci_id ?? '—'}</td>
                  <td className="py-3 text-sm font-medium">
                    <span className={`px-2 py-0.5 rounded-full ${sevColor(g.root_cause?.score ?? 0)}`}>
                      {(g.root_cause?.score ?? 0).toFixed(2)}
                    </span>
                  </td>
                  <td className="py-3 text-sm text-slate-600">{g.alert_count}</td>
                  <td className="py-3 text-sm text-slate-600">
                    {new Date(g.opened_at).toLocaleTimeString()}
                  </td>
                  <td className="py-3">
                    <button
                      onClick={() => setSelected(selected?.group_id === g.group_id ? null : g)}
                      className="text-xs bg-blue-600 text-white px-3 py-1.5 rounded hover:bg-blue-700"
                    >
                      {selected?.group_id === g.group_id ? 'Hide' : 'View'}
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {selected && (
        <div className="mt-6 p-4 bg-slate-50 border border-slate-200 rounded-lg">
          <h3 className="text-sm font-semibold text-slate-800 mb-2">
            Group {selected.group_id} — Root Cause: {selected.root_cause?.ci_id ?? 'none'}
          </h3>
          <p className="text-xs text-slate-600 mb-2">
            Raw events compressed: {selected.raw_event_count ?? selected.alert_count} → {selected.alert_count} deduped alert(s)
          </p>
          {selected.rca_candidates && selected.rca_candidates.length > 0 && (
            <div className="text-xs text-slate-700">
              <span className="font-medium">RCA Candidates: </span>
              {selected.rca_candidates.map((c) => `${c.ci_id} (${c.score.toFixed(2)})`).join(', ')}
            </div>
          )}
        </div>
      )}

      {hasHighRisk ? (
        <div className="mt-6 p-4 bg-red-50 border border-red-200 rounded-lg">
          <h3 className="text-sm font-semibold text-red-800 flex items-center gap-2">
            <AlertTriangle className="h-4 w-4" /> High-severity incident active
          </h3>
          <p className="text-sm text-red-700 mt-1">
            Review correlated root-cause candidates and trigger approved remediation runbooks.
          </p>
        </div>
      ) : (
        <div className="mt-6 p-4 bg-green-50 border border-green-200 rounded-lg">
          <h3 className="text-sm font-semibold text-green-800 flex items-center gap-2">
            <CheckCircle2 className="h-4 w-4" /> System healthy
          </h3>
          <p className="text-sm text-green-700 mt-1">
            All correlation groups are being processed. No immediate action required.
          </p>
        </div>
      )}
    </div>
  );
}

export default AlertList;
