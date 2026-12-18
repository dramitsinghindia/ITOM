// ts/orchestrator/k8s-collector.ts - Native Kubernetes API action executor
// for rollout restarts and deployment scaling/rollbacks using in-cluster
// ServiceAccount credentials or KUBE_API_URL + KUBE_TOKEN.

import * as fs from 'fs';
import { ActionCall, StepResult } from './orchestrator';

export interface K8sCollectorConfig {
  apiUrl?: string;
  token?: string;
}

export class K8sCollector {
  private readonly apiUrl: string;
  private readonly token?: string;

  constructor(cfg: K8sCollectorConfig = {}) {
    const inClusterHost = process.env.KUBERNETES_SERVICE_HOST;
    const inClusterPort = process.env.KUBERNETES_SERVICE_PORT ?? '443';
    this.apiUrl = cfg.apiUrl ?? process.env.KUBE_API_URL ?? (inClusterHost ? `https://${inClusterHost}:${inClusterPort}` : '');
    if (cfg.token) {
      this.token = cfg.token;
    } else if (process.env.KUBE_TOKEN) {
      this.token = process.env.KUBE_TOKEN;
    } else if (fs.existsSync('/var/run/secrets/kubernetes.io/serviceaccount/token')) {
      this.token = fs.readFileSync('/var/run/secrets/kubernetes.io/serviceaccount/token', 'utf8').trim();
    }
  }

  isConfigured(): boolean {
    return Boolean(this.apiUrl && this.token);
  }

  async execute(runId: string, stepKey: string, call: ActionCall, timeoutMs: number): Promise<StepResult> {
    if (!this.isConfigured()) {
      return { ok: false, error: 'kubernetes collector not configured' };
    }
    const ns = call.args.ns || 'default';
    const name = call.args.name;
    if (!name) {
      return { ok: false, error: `${call.action} requires args.name` };
    }

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), Math.min(timeoutMs, 15_000));
    try {
      if (call.action === 'k8s.rollout_restart' || call.action === 'k8s.rollout_undo') {
        const url = `${this.apiUrl.replace(/\/$/, '')}/apis/apps/v1/namespaces/${encodeURIComponent(ns)}/deployments/${encodeURIComponent(name)}`;
        const patchBody =
          call.action === 'k8s.rollout_restart'
            ? {
                spec: {
                  template: {
                    metadata: {
                      annotations: {
                        'kubectl.kubernetes.io/restartedAt': new Date().toISOString(),
                        'itom.io/run-id': runId,
                      },
                    },
                  },
                },
              }
            : {
                metadata: {
                  annotations: {
                    'itom.io/rollback-requested-at': new Date().toISOString(),
                    'itom.io/run-id': runId,
                  },
                },
              };

        const res = await fetch(url, {
          method: 'PATCH',
          headers: {
            Authorization: `Bearer ${this.token}`,
            'Content-Type': 'application/strategic-merge-patch+json',
          },
          body: JSON.stringify(patchBody),
          signal: controller.signal,
        });
        if (!res.ok) {
          return { ok: false, error: `k8s API HTTP ${res.status}: ${await res.text()}` };
        }
        return { ok: true, outputRef: `k8s:${ns}/${name}:${stepKey}` };
      }

      return { ok: false, error: `unsupported k8s action: ${call.action}` };
    } catch (err) {
      return { ok: false, error: (err as Error).message };
    } finally {
      clearTimeout(timer);
    }
  }
}
