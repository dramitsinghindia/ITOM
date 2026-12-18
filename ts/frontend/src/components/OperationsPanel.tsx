import { useState, useEffect, useCallback } from 'react';
import { Wrench, Snowflake, Link2, Send, Trash2 } from 'lucide-react';
import api, { UnboundAlert, MaintenanceWindowInfo } from '../services/api';

interface OperationsPanelProps {
  tenantId?: string;
}

function OperationsPanel({ tenantId = 'default' }: OperationsPanelProps) {
  const [unbound, setUnbound] = useState<UnboundAlert[]>([]);
  const [bindTargets, setBindTargets] = useState<Record<string, string>>({});
  const [windows, setWindows] = useState<MaintenanceWindowInfo[]>([]);
  const [mwCi, setMwCi] = useState('db-orders');
  const [mwReason, setMwReason] = useState('Scheduled DB patching');
  const [freezes, setFreezes] = useState<string[]>([]);
  const [freezeCi, setFreezeCi] = useState('db-orders');
  const [sourceType, setSourceType] = useState<'alertmanager' | 'datadog' | 'cloudwatch'>('alertmanager');
  const [notice, setNotice] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    const [ub, mw, fr] = await Promise.all([
      api.getUnboundAlerts(tenantId),
      api.getMaintenanceWindows(tenantId),
      api.getChangeFreezes(tenantId),
    ]);
    setUnbound(ub);
    setWindows(mw);
    setFreezes(fr);
  }, [tenantId]);

  useEffect(() => {
    refresh();
  }, [refresh]);

  const handleBind = async (alertId: string) => {
    const ciId = bindTargets[alertId] || 'db-orders';
    try {
      await api.bindUnboundAlert(tenantId, alertId, ciId);
      setNotice(`Bound alert ${alertId} to ${ciId}`);
      await refresh();
    } catch (e) {
      setNotice(`Bind failed: ${(e as Error).message}`);
    }
  };

  const handleCreateMw = async () => {
    try {
      await api.createMaintenanceWindow(tenantId, mwCi, mwReason);
      setNotice(`Maintenance window created for ${mwCi}`);
      await refresh();
    } catch (e) {
      setNotice(`Maintenance error: ${(e as Error).message}`);
    }
  };

  const handleDeleteMw = async (id: string) => {
    await api.deleteMaintenanceWindow(tenantId, id);
    await refresh();
  };

  const handleFreezeToggle = async (ci: string, frozen: boolean) => {
    await api.setChangeFreeze(tenantId, ci, frozen);
    setNotice(`${ci} ${frozen ? 'frozen' : 'unfrozen'}`);
    await refresh();
  };

  const handleSimulateWebhook = async () => {
    const payloads = {
      alertmanager: {
        alerts: [
          {
            status: 'firing',
            labels: { alertname: 'DBConnectionTimeout', severity: 'critical', node: 'db-orders', ci_id: 'db-orders' },
            annotations: { summary: 'Alertmanager simulated DB timeout' },
          },
        ],
      },
      datadog: {
        title: 'HighAPILatency',
        alert_status: 'Triggered',
        priority: 'P2',
        hostname: 'app-pay',
        ci_id: 'app-pay',
        tags: ['env:prod'],
      },
      cloudwatch: {
        AlarmName: 'OrdersDBCPUHigh',
        NewStateValue: 'ALARM',
        NewStateReason: 'CPU > 90%',
        Trigger: {
          MetricName: 'CPUUtilization',
          Namespace: 'AWS/RDS',
          Dimensions: [{ name: 'ci_id', value: 'db-orders' }],
        },
      },
    };
    try {
      await api.ingestSourcePayload(tenantId, sourceType, payloads[sourceType]);
      setNotice(`Ingested ${sourceType} sample webhook for tenant ${tenantId}`);
      await refresh();
    } catch (e) {
      setNotice(`Ingest error: ${(e as Error).message}`);
    }
  };

  return (
    <div className="space-y-6">
      {notice && (
        <div className="p-3 rounded-lg bg-blue-50 border border-blue-200 text-xs text-blue-800">{notice}</div>
      )}

      <div className="grid gap-6 md:grid-cols-2">
        <div className="bg-white rounded-xl shadow border border-slate-200 p-6">
          <h3 className="text-base font-semibold flex items-center gap-2 mb-4">
            <Wrench className="h-4 w-4 text-blue-600" /> Maintenance Windows
          </h3>
          <div className="flex gap-2 mb-4">
            <input
              value={mwCi}
              onChange={(e) => setMwCi(e.target.value)}
              placeholder="CI ID"
              className="border border-slate-300 rounded px-2.5 py-1.5 text-xs w-32"
            />
            <input
              value={mwReason}
              onChange={(e) => setMwReason(e.target.value)}
              placeholder="Reason"
              className="border border-slate-300 rounded px-2.5 py-1.5 text-xs flex-1"
            />
            <button
              onClick={handleCreateMw}
              className="px-3 py-1.5 bg-slate-900 text-white text-xs rounded hover:bg-slate-800"
            >
              Add 1h
            </button>
          </div>
          {windows.length === 0 ? (
            <p className="text-xs text-slate-500">No active maintenance windows.</p>
          ) : (
            <div className="space-y-2">
              {windows.map((w) => (
                <div key={w.window_id} className="flex items-center justify-between text-xs border-b border-slate-100 pb-2">
                  <div>
                    <span className="font-semibold">{w.ci_id}</span>
                    <span className="ml-2 text-slate-500">{w.reason}</span>
                  </div>
                  <button onClick={() => handleDeleteMw(w.window_id)} className="text-red-600 hover:text-red-700">
                    <Trash2 className="h-4 w-4" />
                  </button>
                </div>
              ))}
            </div>
          )}
        </div>

        <div className="bg-white rounded-xl shadow border border-slate-200 p-6">
          <h3 className="text-base font-semibold flex items-center gap-2 mb-4">
            <Snowflake className="h-4 w-4 text-cyan-600" /> Change Freezes
          </h3>
          <div className="flex gap-2 mb-4">
            <input
              value={freezeCi}
              onChange={(e) => setFreezeCi(e.target.value)}
              placeholder="CI ID"
              className="border border-slate-300 rounded px-2.5 py-1.5 text-xs flex-1"
            />
            <button
              onClick={() => handleFreezeToggle(freezeCi, true)}
              className="px-3 py-1.5 bg-cyan-700 text-white text-xs rounded hover:bg-cyan-800"
            >
              Freeze CI
            </button>
          </div>
          {freezes.length === 0 ? (
            <p className="text-xs text-slate-500">No CIs frozen for tenant {tenantId}.</p>
          ) : (
            <div className="flex flex-wrap gap-2">
              {freezes.map((ci) => (
                <span key={ci} className="inline-flex items-center gap-2 px-2.5 py-1 rounded-full bg-cyan-50 text-cyan-800 text-xs">
                  {ci}
                  <button onClick={() => handleFreezeToggle(ci, false)} className="underline">
                    Unfreeze
                  </button>
                </span>
              ))}
            </div>
          )}
        </div>
      </div>

      <div className="bg-white rounded-xl shadow border border-slate-200 p-6">
        <h3 className="text-base font-semibold flex items-center gap-2 mb-4">
          <Link2 className="h-4 w-4 text-amber-600" /> Unbound Alert Triage Queue ({unbound.length})
        </h3>
        {unbound.length === 0 ? (
          <p className="text-xs text-slate-500">All ingested alerts are mapped to CMDB CIs.</p>
        ) : (
          <div className="space-y-2">
            {unbound.map((a) => (
              <div key={a.alert_id} className="flex items-center justify-between text-xs border-b border-slate-100 pb-2 gap-3">
                <div>
                  <span className="font-mono font-semibold">{a.node || 'unknown'}</span>
                  <span className="ml-2 text-slate-600">{a.check_name} ({a.severity})</span>
                </div>
                <div className="flex gap-2">
                  <input
                    value={bindTargets[a.alert_id] ?? 'db-orders'}
                    onChange={(e) => setBindTargets({ ...bindTargets, [a.alert_id]: e.target.value })}
                    className="border border-slate-300 rounded px-2 py-1 text-xs w-28"
                  />
                  <button
                    onClick={() => handleBind(a.alert_id)}
                    className="px-2.5 py-1 bg-blue-600 text-white rounded hover:bg-blue-700"
                  >
                    Bind & Correlate
                  </button>
                </div>
              </div>
            ))}
          </div>
        )}
      </div>

      <div className="bg-white rounded-xl shadow border border-slate-200 p-6">
        <h3 className="text-base font-semibold flex items-center gap-2 mb-3">
          <Send className="h-4 w-4 text-indigo-600" /> Multi-Source Webhook Simulator
        </h3>
        <div className="flex items-center gap-3">
          <select
            value={sourceType}
            onChange={(e) => setSourceType(e.target.value as 'alertmanager' | 'datadog' | 'cloudwatch')}
            className="border border-slate-300 rounded px-3 py-1.5 text-xs"
          >
            <option value="alertmanager">Prometheus Alertmanager</option>
            <option value="datadog">Datadog Monitor</option>
            <option value="cloudwatch">AWS CloudWatch Alarm</option>
          </select>
          <button
            onClick={handleSimulateWebhook}
            className="px-4 py-1.5 bg-indigo-600 text-white text-xs rounded hover:bg-indigo-700"
          >
            Send Sample Alert
          </button>
        </div>
      </div>
    </div>
  );
}

export default OperationsPanel;
