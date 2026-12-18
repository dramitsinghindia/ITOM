// ts/orchestrator/executors.ts - Pluggable action executors (collector HTTP
// bridge, outbound HTTP webhooks with SSRF guards) and notification dispatcher.

import { URL } from 'url';
import { ActionCall, StepResult } from './orchestrator';
import { K8sCollector } from './k8s-collector';
import { ITSMNotifier, ITSMConfig } from './itsm';

export interface ExecutorConfig extends ITSMConfig {
  collectorUrl?: string;
  collectorApiKey?: string;
  allowPrivateWebhooks?: boolean;
  kubeApiUrl?: string;
  kubeToken?: string;
}

export function isPrivateHost(hostname: string): boolean {
  const lower = hostname.toLowerCase();
  if (lower === 'localhost' || lower === '127.0.0.1' || lower === '::1' || lower.endsWith('.local')) {
    return true;
  }
  if (/^10\./.test(lower) || /^192\.168\./.test(lower) || /^169\.254\./.test(lower)) {
    return true;
  }
  if (/^172\.(1[6-9]|2\d|3[01])\./.test(lower)) {
    return true;
  }
  return false;
}

export class ActionExecutorRegistry {
  private readonly cfg: ExecutorConfig;
  private readonly k8s: K8sCollector;
  private readonly itsm: ITSMNotifier;

  constructor(cfg: ExecutorConfig = {}) {
    this.cfg = cfg;
    this.k8s = new K8sCollector({ apiUrl: cfg.kubeApiUrl, token: cfg.kubeToken });
    this.itsm = new ITSMNotifier(cfg);
  }

  async execute(
    tenantId: string,
    runId: string,
    stepKey: string,
    call: ActionCall,
    timeoutMs: number,
  ): Promise<StepResult> {
    if (call.action === 'http.webhook') {
      return this.runWebhook(tenantId, runId, stepKey, call.args, timeoutMs);
    }

    if (call.action.startsWith('k8s.') && this.k8s.isConfigured()) {
      return this.k8s.execute(runId, stepKey, call, timeoutMs);
    }

    if (this.cfg.collectorUrl) {
      return this.dispatchToCollector(tenantId, runId, stepKey, call, timeoutMs);
    }

    // Simulated collector execution for built-in k8s/service/cache/db actions
    return { ok: true, outputRef: `out:${tenantId}:${runId}:${stepKey}` };
  }

  private async runWebhook(
    tenantId: string,
    runId: string,
    stepKey: string,
    args: Record<string, string>,
    timeoutMs: number,
  ): Promise<StepResult> {
    const targetUrl = args.url;
    if (!targetUrl) {
      return { ok: false, error: 'http.webhook requires args.url' };
    }
    let parsed: URL;
    try {
      parsed = new URL(targetUrl);
    } catch {
      return { ok: false, error: 'invalid webhook URL' };
    }
    if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
      return { ok: false, error: 'unsupported webhook protocol' };
    }
    if (!this.cfg.allowPrivateWebhooks && isPrivateHost(parsed.hostname)) {
      return { ok: false, error: 'webhook target blocked by SSRF policy' };
    }

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), Math.min(timeoutMs, 10_000));
    try {
      const res = await fetch(targetUrl, {
        method: args.method || 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Tenant-ID': tenantId,
          'X-Run-ID': runId,
          'X-Step-Key': stepKey,
        },
        body: JSON.stringify({ tenantId, runId, stepKey, args }),
        signal: controller.signal,
      });
      if (!res.ok) {
        return { ok: false, error: `webhook returned HTTP ${res.status}` };
      }
      return { ok: true, outputRef: `webhook:${res.status}:${stepKey}` };
    } catch (err) {
      return { ok: false, error: (err as Error).message };
    } finally {
      clearTimeout(timer);
    }
  }

  private async dispatchToCollector(
    tenantId: string,
    runId: string,
    stepKey: string,
    call: ActionCall,
    timeoutMs: number,
  ): Promise<StepResult> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), Math.max(1000, timeoutMs));
    try {
      const headers: Record<string, string> = {
        'Content-Type': 'application/json',
        'X-Tenant-ID': tenantId,
        'Idempotency-Key': `${runId}:${stepKey}`,
      };
      if (this.cfg.collectorApiKey) {
        headers['X-API-Key'] = this.cfg.collectorApiKey;
      }
      const res = await fetch(this.cfg.collectorUrl!, {
        method: 'POST',
        headers,
        body: JSON.stringify({ tenantId, runId, stepKey, call, timeoutMs }),
        signal: controller.signal,
      });
      const data = (await res.json().catch(() => ({}))) as { ok?: boolean; outputRef?: string; error?: string };
      if (!res.ok || data.ok === false) {
        return { ok: false, error: data.error ?? `collector HTTP ${res.status}` };
      }
      return { ok: true, outputRef: data.outputRef ?? `collector:${runId}:${stepKey}` };
    } catch (err) {
      return { ok: false, error: (err as Error).message };
    } finally {
      clearTimeout(timer);
    }
  }

  async notify(event: string, payload: Record<string, unknown>): Promise<void> {
    await this.itsm.dispatch(event, payload);
  }
}
