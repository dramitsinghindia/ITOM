import { useState, useEffect } from 'react';
import { Bell, CheckCircle2, AlertTriangle, ThumbsUp, ThumbsDown } from 'lucide-react';
import api, { AlertGroup } from '../services/api';

interface AlertListProps {
  tenantId?: string;
  refreshTick?: number;
}

function AlertList({ tenantId = 'default', refreshTick = 0 }: AlertListProps) {
  const [groups, setGroups] = useState<AlertGroup[]>([]);
  const [loading, setLoading] = useState(true);
  const [selected, setSelected] = useState<AlertGroup | null>(null);
  const [feedbackMsg, setFeedbackMsg] = useState<string | null>(null);

  useEffect(() => {
    if (refreshTick < 0) return;
    setLoading(true);
    api.getGroups(tenantId).then((data) => {
      setGroups(data);
      setLoading(false);
    });
  }, [tenantId, refreshTick]);

  const sevColor = (score: number) => {
    if (score > 0.7) return 'text-red-600 bg-red-50';
    if (score > 0.4) return 'text-amber-600 bg-amber-50';
    return 'text-green-600 bg-green-50';
  };

  const handleFeedback = async (g: AlertGroup, actualCi: string, accurate: boolean) => {
    try {
      await api.submitRCAFeedback(tenantId, g.group_id, actualCi, accurate);
      setFeedbackMsg(`RCA feedback recorded for ${g.group_id} (${accurate ? 'confirmed' : `overridden -> ${actualCi}`})`);
    } catch (e) {
      setFeedbackMsg(`Feedback error: ${(e as Error).message}`);
    }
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

      {feedbackMsg && (
        <div className="mb-4 p-3 rounded bg-blue-50 border border-blue-200 text-xs text-blue-800">{feedbackMsg}</div>
      )}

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
              {groups.map((g) => {
                const isFlapping = Object.values(g.alerts ?? {}).some((a) => a.flapping);
                return (
                  <tr key={g.group_id} className="border-b border-slate-100 hover:bg-slate-50">
                    <td className="py-3 text-sm font-mono text-slate-700">{g.group_id}</td>
                    <td className="py-3 text-sm text-slate-600">{g.tenant_id}</td>
                    <td className="py-3 text-xs font-medium text-slate-600">
                      {g.status ?? 'open'}
                      {isFlapping && (
                        <span className="ml-1.5 px-1.5 py-0.5 rounded bg-amber-100 text-amber-800 text-[10px]">
                          flapping
                        </span>
                      )}
                    </td>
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
                );
              })}
            </tbody>
          </table>
        </div>
      )}

      {selected && (
        <div className="mt-6 p-4 bg-slate-50 border border-slate-200 rounded-lg space-y-3">
          <div className="flex items-center justify-between">
            <h3 className="text-sm font-semibold text-slate-800">
              Group {selected.group_id} — Root Cause: {selected.root_cause?.ci_id ?? 'none'}
            </h3>
            {selected.root_cause && (
              <div className="flex gap-2">
                <button
                  onClick={() => handleFeedback(selected, selected.root_cause!.ci_id, true)}
                  className="flex items-center gap-1 text-xs px-2.5 py-1 rounded bg-green-600 text-white hover:bg-green-700"
                >
                  <ThumbsUp className="h-3 w-3" /> Confirm RCA
                </button>
                {selected.rca_candidates && selected.rca_candidates.length > 1 && (
                  <button
                    onClick={() => handleFeedback(selected, selected.rca_candidates![1].ci_id, false)}
                    className="flex items-center gap-1 text-xs px-2.5 py-1 rounded border border-slate-300 bg-white hover:bg-slate-100"
                  >
                    <ThumbsDown className="h-3 w-3" /> Prefer {selected.rca_candidates[1].ci_id}
                  </button>
                )}
              </div>
            )}
          </div>
          <p className="text-xs text-slate-600">
            Raw events compressed: {selected.raw_event_count ?? selected.alert_count} → {selected.alert_count} deduped alert(s)
          </p>
          {selected.rca_candidates && selected.rca_candidates.length > 0 && (
            <div className="text-xs text-slate-700">
              <span className="font-medium">RCA Candidates: </span>
              {selected.rca_candidates.map((c) => `${c.ci_id} (${c.score.toFixed(2)})`).join(', ')}
            </div>
          )}
          {selected.alerts && (
            <div className="space-y-1 pt-2 border-t border-slate-200">
              {Object.values(selected.alerts).map((a) => (
                <div key={a.alert_id} className="text-xs font-mono text-slate-600">
                  [{a.severity}] {a.ci_id} • {a.check_name} — {a.summary || a.state}
                </div>
              ))}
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
