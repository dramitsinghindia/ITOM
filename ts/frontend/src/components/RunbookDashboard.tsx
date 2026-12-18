import { useState, useEffect, useCallback } from 'react';
import { Terminal, Shield, CheckCircle } from 'lucide-react';
import api, { RunbookInfo, RunStatusInfo, AuditEntryInfo } from '../services/api';

interface RunbookDashboardProps {
  tenantId?: string;
}

function RunbookDashboard({ tenantId = 'default' }: RunbookDashboardProps) {
  const [runbooks, setRunbooks] = useState<RunbookInfo[]>([]);
  const [runs, setRuns] = useState<RunStatusInfo[]>([]);
  const [auditEntries, setAuditEntries] = useState<AuditEntryInfo[]>([]);
  const [targetEnv, setTargetEnv] = useState<'staging' | 'prod'>('staging');
  const [statusMsg, setStatusMsg] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    const [rbs, activeRuns] = await Promise.all([
      api.getRunbooks(tenantId),
      api.getRuns(tenantId),
    ]);
    setRunbooks(rbs);
    setRuns(activeRuns);
  }, [tenantId]);

  useEffect(() => {
    refresh();
  }, [refresh]);

  const handleExecute = async (rb: RunbookInfo) => {
    setStatusMsg(null);
    const defaultParams: Record<string, string> = {};
    for (const p of rb.parameters ?? []) {
      defaultParams[p.name] = p.name === 'namespace' ? 'shop' : p.name === 'deployment' ? 'cart' : 'orders-db';
    }
    try {
      const res = await api.submitRun(tenantId, {
        runbook: { id: rb.id },
        targetCi: { id: 'db-orders', environment: targetEnv },
        params: defaultParams,
        triggeredBy: { id: `alice-${tenantId}`, tenantId, roles: ['runbook:execute'] },
      });
      const id = res.run_id ?? res.runId ?? '';
      setStatusMsg(`Run ${id} -> ${res.state}`);
      await refresh();
    } catch (e) {
      setStatusMsg(`Execution error: ${(e as Error).message}`);
    }
  };

  const handleDecision = async (runId: string, approve: boolean) => {
    try {
      await api.approveRun(tenantId, runId, 'operator', approve, approve ? 'Approved via UI' : 'Denied via UI');
      setStatusMsg(`Decision sent for ${runId}`);
      setTimeout(refresh, 100);
    } catch (e) {
      setStatusMsg(`Decision error: ${(e as Error).message}`);
    }
  };

  const loadAudit = async (runId: string) => {
    const entries = await api.getAudit(tenantId, runId);
    setAuditEntries(entries);
  };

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
        <div className="flex items-center gap-4">
          <label className="text-xs text-slate-600 flex items-center gap-1.5">
            Target Env:
            <select
              value={targetEnv}
              onChange={(e) => setTargetEnv(e.target.value as 'staging' | 'prod')}
              className="border border-slate-300 rounded px-2 py-1 text-xs"
            >
              <option value="staging">staging</option>
              <option value="prod">prod (approval required)</option>
            </select>
          </label>
          <div className="flex items-center gap-2">
            <Terminal className="h-5 w-5 text-blue-600" />
            <span className="text-sm font-medium text-slate-600">{runbooks.length} configured runbooks</span>
          </div>
        </div>
      </div>

      {statusMsg && (
        <div className="mb-4 p-3 rounded bg-slate-100 text-xs font-mono text-slate-800">{statusMsg}</div>
      )}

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
              <p className="text-xs text-slate-500 mb-4">ID: {rb.id} • Version {rb.version}</p>
            </div>
            <div className="flex items-center justify-between pt-3 border-t border-slate-100">
              <span className="text-xs text-green-600 flex items-center gap-1">
                <CheckCircle className="h-3 w-3" /> {rb.enabled ? 'Enabled' : 'Disabled'}
              </span>
              <button
                onClick={() => handleExecute(rb)}
                className="text-xs bg-slate-900 text-white px-3 py-1 rounded hover:bg-slate-800"
              >
                Execute Run
              </button>
            </div>
          </div>
        ))}
      </div>

      {runs.length > 0 && (
        <div className="mb-6 border border-slate-200 rounded-lg p-4">
          <h3 className="text-sm font-semibold text-slate-800 mb-3">Recent Runs</h3>
          <div className="space-y-2">
            {runs.map((r) => {
              const id = r.run_id ?? r.runId ?? '';
              return (
                <div key={id} className="flex items-center justify-between text-xs border-b border-slate-100 pb-2">
                  <div>
                    <span className="font-mono font-semibold">{id}</span>
                    <span className="ml-2 text-slate-500">({r.runbook_id ?? r.runbookId})</span>
                    <span className="ml-2 px-2 py-0.5 rounded bg-slate-100 font-medium">{r.state}</span>
                    {r.reason && <span className="ml-2 text-slate-500">{r.reason}</span>}
                  </div>
                  <div className="flex gap-2">
                    {r.state === 'pending_approval' && (
                      <>
                        <button
                          onClick={() => handleDecision(id, true)}
                          className="px-2 py-1 bg-green-600 text-white rounded hover:bg-green-700"
                        >
                          Approve
                        </button>
                        <button
                          onClick={() => handleDecision(id, false)}
                          className="px-2 py-1 bg-red-600 text-white rounded hover:bg-red-700"
                        >
                          Deny
                        </button>
                      </>
                    )}
                    <button
                      onClick={() => loadAudit(id)}
                      className="px-2 py-1 border border-slate-300 rounded hover:bg-slate-50"
                    >
                      Audit
                    </button>
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      )}

      {auditEntries.length > 0 && (
        <div className="mb-6 p-4 bg-slate-50 border border-slate-200 rounded-lg">
          <h3 className="text-xs font-semibold text-slate-700 mb-2">Audit Trail</h3>
          <div className="space-y-1 font-mono text-[11px] text-slate-600">
            {auditEntries.map((e, idx) => (
              <div key={idx}>
                [{e.event}] actor={e.actor} run={e.run_id}
              </div>
            ))}
          </div>
        </div>
      )}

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
