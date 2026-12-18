// ts/server.ts - Unified HTTP server for the TypeScript ITOM modules:
// Orchestrator API, Service Map API, and Pipeline-Orchestrator Glue.

import * as http from 'http';
import * as crypto from 'crypto';
import { URL } from 'url';
import { OrchestratorAPI } from './orchestrator/orchestrator-api';
import { Runbook, RunRequest, Decision } from './orchestrator/orchestrator';
import { signRunbook } from './orchestrator/runtime';
import { ServiceMapAPI } from './service-map/service-map-api';
import { HealthUpdate } from './service-map/topology-utils';
import { PipelineOrchestratorGlue, CorrelatedGroup } from './glue/pipeline-orchestrator-glue';

const MAX_BODY_BYTES = 1 << 20; // 1 MiB

export interface ServerConfig {
  port?: number;
  signingSecret?: string;
  apiKeys?: Record<string, string>; // key -> tenantId
  requireAuth?: boolean;
  defaultTenant?: string;
  corsOrigin?: string;
}

export interface ITOMTSApp {
  orchestrator: OrchestratorAPI;
  serviceMap: ServiceMapAPI;
  glue: PipelineOrchestratorGlue;
  handler: http.RequestListener;
  shutdown: () => void;
}

export function createITOMTSApp(cfg: ServerConfig = {}): ITOMTSApp {
  const signingSecret = cfg.signingSecret ?? process.env.RUNBOOK_SIGNING_SECRET ?? 'itom-dev-signing-secret';
  const defaultTenant = cfg.defaultTenant ?? process.env.TENANT_ID ?? 'default';
  const corsOrigin = cfg.corsOrigin ?? process.env.CORS_ORIGIN ?? '*';
  const apiKeys = cfg.apiKeys ?? parseAPIKeys(process.env.API_KEYS ?? '');
  const requireAuth = cfg.requireAuth ?? process.env.REQUIRE_AUTH === 'true';
  const internalWebhookKey = process.env.INTERNAL_WEBHOOK_KEY ?? '';

  const orchestrator = new OrchestratorAPI({
    asyncApprovals: true,
    useWallClock: true,
    signingSecret,
  });
  const serviceMap = new ServiceMapAPI();
  serviceMap.getOrCreate('checkout');

  const glue = new PipelineOrchestratorGlue(orchestrator);

  // Seed enterprise-safe default runbooks with valid HMAC signatures
  const seedRunbooks: Omit<Runbook, 'signature'>[] = [
    {
      id: 'rb1',
      name: 'restart-deployment',
      version: 7,
      risk: 'medium',
      enabled: true,
      parameters: [
        { name: 'namespace', type: 'k8s_name' },
        { name: 'deployment', type: 'k8s_name' },
      ],
      approval: {
        requiredForRisk: ['high', 'critical'],
        requiredForEnvironments: ['prod'],
        approverRoles: ['sre_lead'],
        timeoutMs: 900_000,
      },
      maxRunsPerCiPerHour: 5,
      steps: [
        {
          id: 'restart',
          action: 'k8s.rollout_restart',
          args: { ns: '{{namespace}}', name: '{{deployment}}' },
          timeoutMs: 300_000,
          rollback: { action: 'k8s.rollout_undo', args: { ns: '{{namespace}}', name: '{{deployment}}' } },
        },
        { id: 'verify', action: 'alert.wait_clear', args: {}, timeoutMs: 600_000 },
      ],
    },
    {
      id: 'rb2',
      name: 'db-failover',
      version: 3,
      risk: 'critical',
      enabled: true,
      parameters: [{ name: 'cluster', type: 'k8s_name' }],
      approval: {
        requiredForRisk: ['high', 'critical'],
        requiredForEnvironments: ['prod'],
        approverRoles: ['sre_lead'],
        timeoutMs: 900_000,
      },
      maxRunsPerCiPerHour: 2,
      steps: [
        { id: 'drain', action: 'service.drain', args: { target: '{{cluster}}' }, timeoutMs: 120_000,
          rollback: { action: 'service.undrain', args: { target: '{{cluster}}' } } },
        { id: 'failover', action: 'db.failover_verify', args: { cluster: '{{cluster}}' }, timeoutMs: 300_000 },
      ],
    },
    {
      id: 'rb3',
      name: 'flush-cache',
      version: 2,
      risk: 'low',
      enabled: true,
      parameters: [{ name: 'cache', type: 'k8s_name' }],
      approval: {
        requiredForRisk: ['high', 'critical'],
        requiredForEnvironments: ['prod'],
        approverRoles: ['sre_lead'],
        timeoutMs: 300_000,
      },
      maxRunsPerCiPerHour: 10,
      steps: [
        { id: 'flush', action: 'cache.flush', args: { cache: '{{cache}}' }, timeoutMs: 60_000 },
      ],
    },
  ];

  for (const raw of seedRunbooks) {
    const signed: Runbook = { ...raw, signature: signRunbook(raw, signingSecret) };
    orchestrator.upsertRunbook(signed);
    glue.registerRunbook(signed);
  }

  glue.registerCi('db-orders', { ciClass: 'database', environment: 'prod', defaultParams: { cluster: 'orders-db' } });
  glue.registerCi('ci-db', { ciClass: 'database', environment: 'prod', defaultParams: { cluster: 'ci-db' } });
  glue.registerCi('app-cart', { ciClass: 'service', environment: 'staging', defaultParams: { namespace: 'shop', deployment: 'cart' } });
  glue.addMapping({ ciClass: 'database', runbookId: 'rb2', environment: 'prod', minScore: 0.7, autoApprove: true });
  glue.addMapping({ ciClass: 'service', runbookId: 'rb1', environment: 'staging', minScore: 0.6, autoApprove: true });

  const resolveTenant = (req: http.IncomingMessage): string | null => {
    const hdrTenant = String(req.headers['x-tenant-id'] ?? '').trim();
    if (Object.keys(apiKeys).length > 0 || requireAuth) {
      let token = String(req.headers['x-api-key'] ?? '').trim();
      if (!token) {
        const auth = String(req.headers['authorization'] ?? '').trim();
        if (auth.toLowerCase().startsWith('bearer ')) {
          token = auth.slice(7).trim();
        }
      }
      if (!token) return null;
      if (
        internalWebhookKey &&
        token.length === internalWebhookKey.length &&
        crypto.timingSafeEqual(Buffer.from(token), Buffer.from(internalWebhookKey))
      ) {
        return hdrTenant || defaultTenant;
      }
      for (const [k, t] of Object.entries(apiKeys)) {
        if (k.length === token.length && crypto.timingSafeEqual(Buffer.from(k), Buffer.from(token))) {
          return t;
        }
      }
      return null;
    }
    return hdrTenant || defaultTenant;
  };

  const handler: http.RequestListener = async (req, res) => {
    setSecurityHeaders(res, corsOrigin);
    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }

    const parsed = new URL(req.url ?? '/', 'http://localhost');
    const path = parsed.pathname;

    try {
      // Unauthenticated liveness/readiness probes
      if (req.method === 'GET' && path === '/v1/health') {
        return sendJson(res, 200, { status: 'ok', time: Date.now() });
      }
      if (req.method === 'GET' && path === '/v1/ready') {
        return sendJson(res, 200, { status: 'ready', time: Date.now() });
      }

      const tenantId = resolveTenant(req);
      if (!tenantId) {
        return sendJson(res, 401, { error: 'unauthorized' });
      }

      // Runbooks
      if (req.method === 'GET' && path === '/v1/runbooks') {
        return sendJson(res, 200, orchestrator.listRunbooks());
      }
      if (req.method === 'POST' && path === '/v1/runbooks') {
        const body = await readJsonBody<Runbook>(req);
        if (!body.signature) {
          body.signature = signRunbook(body, signingSecret);
        }
        const saved = orchestrator.upsertRunbook(body);
        glue.registerRunbook(saved);
        return sendJson(res, 200, saved);
      }
      if (req.method === 'GET' && path.startsWith('/v1/runbooks/')) {
        const id = decodeURIComponent(path.slice('/v1/runbooks/'.length));
        const rb = orchestrator.getRunbook(id);
        if (!rb) return sendJson(res, 404, { error: 'runbook not found' });
        return sendJson(res, 200, rb);
      }

      // Runs
      if (req.method === 'GET' && path === '/v1/runs') {
        const qTenant = parsed.searchParams.get('tenant_id');
        if (qTenant && qTenant !== tenantId) {
          return sendJson(res, 403, { error: 'forbidden: tenant mismatch' });
        }
        return sendJson(res, 200, orchestrator.listRuns(tenantId));
      }
      if (req.method === 'POST' && path === '/v1/runs') {
        const body = await readJsonBody<RunRequest>(req);
        const effectiveReq: RunRequest = {
          ...body,
          tenantId, // enforce verified tenant identity
          runId: body.runId || `run-${crypto.randomUUID()}`,
        };
        const view = await orchestrator.startRun(effectiveReq);
        return sendJson(res, view.state === 'pending_approval' ? 202 : 200, toSnakeRunResult(view));
      }
      if (req.method === 'POST' && path.startsWith('/v1/runs/') && path.endsWith('/approve')) {
        const runId = decodeURIComponent(path.slice('/v1/runs/'.length, -'/approve'.length));
        const body = await readJsonBody<{ approver_id?: string; approverId?: string; approve: boolean; comment?: string }>(req);
        const decision: Decision = {
          approverId: body.approverId ?? body.approver_id ?? '',
          approve: Boolean(body.approve),
          comment: body.comment,
        };
        if (!decision.approverId) {
          return sendJson(res, 400, { error: 'approver_id is required' });
        }
        const ok = await orchestrator.decide(runId, decision, tenantId);
        if (!ok) return sendJson(res, 404, { error: 'run not found' });
        return sendJson(res, 200, { accepted: true });
      }
      if (req.method === 'GET' && path.startsWith('/v1/runs/')) {
        const runId = decodeURIComponent(path.slice('/v1/runs/'.length));
        const view = orchestrator.getRunStatus(runId, tenantId);
        if (!view) return sendJson(res, 404, { error: 'run not found' });
        return sendJson(res, 200, toSnakeRunResult(view));
      }

      // Audit
      if (req.method === 'GET' && path === '/v1/audit') {
        const qTenant = parsed.searchParams.get('tenant_id');
        if (qTenant && qTenant !== tenantId) {
          return sendJson(res, 403, { error: 'forbidden: tenant mismatch' });
        }
        const runId = parsed.searchParams.get('run_id') ?? undefined;
        const limitRaw = parsed.searchParams.get('limit');
        const limit = limitRaw ? Number(limitRaw) : undefined;
        const entries = orchestrator.getAudit(runId, tenantId, limit);
        return sendJson(res, 200, entries.map((e) => ({
          at: e.at,
          tenant_id: e.tenantId,
          run_id: e.runId,
          actor: e.actor,
          event: e.event,
          detail: e.detail,
        })));
      }

      // Service Map (supports both /v1/services/... and /api/services/... for frontend compatibility)
      const servicePrefix = path.startsWith('/v1/services')
        ? '/v1/services'
        : path.startsWith('/api/services')
          ? '/api/services'
          : null;

      if (servicePrefix) {
        if (req.method === 'GET' && path === servicePrefix) {
          return sendJson(res, 200, { services: serviceMap.listServices() });
        }
        const rest = path.slice(servicePrefix.length + 1);
        if (req.method === 'GET' && rest.endsWith('/blast-radius')) {
          const serviceId = decodeURIComponent(rest.slice(0, -'/blast-radius'.length));
          const ciId = parsed.searchParams.get('ci_id');
          if (!ciId) return sendJson(res, 400, { error: 'ci_id query parameter is required' });
          const blast = serviceMap.getBlastRadius(serviceId, ciId);
          if (!blast) return sendJson(res, 404, { error: 'service not found' });
          return sendJson(res, 200, { blast_radius: blast, blastRadius: blast });
        }
        if (req.method === 'POST' && rest.endsWith('/health')) {
          const serviceId = decodeURIComponent(rest.slice(0, -'/health'.length));
          const update = await readJsonBody<HealthUpdate>(req);
          const view = serviceMap.applyHealthUpdate(serviceId, update);
          if (!view) return sendJson(res, 404, { error: 'service not found' });
          return sendJson(res, 200, view);
        }
        if (req.method === 'GET' && rest && !rest.includes('/')) {
          const serviceId = decodeURIComponent(rest);
          const view = serviceMap.getView(serviceId);
          if (!view) return sendJson(res, 404, { error: 'service not found' });
          return sendJson(res, 200, view);
        }
      }

      // Glue endpoint: receives correlated group from Go pipeline
      if (req.method === 'POST' && path === '/v1/glue/process-group') {
        const group = await readJsonBody<CorrelatedGroup>(req);
        if (group.tenant_id && group.tenant_id !== tenantId) {
          return sendJson(res, 403, { error: 'forbidden: tenant mismatch' });
        }
        group.tenant_id = tenantId;
        if (group.root_cause) {
          serviceMap.clearRootCauses('checkout');
          serviceMap.setRootCause('checkout', group.root_cause.ci_id, group.group_id, group.root_cause.score);
          serviceMap.applyHealthUpdate('checkout', {
            ciId: group.root_cause.ci_id,
            health: group.root_cause.score >= 0.7 ? 'critical' : 'major',
            openAlerts: Object.keys(group.alerts ?? {}).length || 1,
            rootCause: { groupId: group.group_id, score: group.root_cause.score },
          });
        }
        const runIds = await glue.processGroup(group);
        return sendJson(res, 200, { submitted_runs: runIds });
      }

      return sendJson(res, 404, { error: 'not found' });
    } catch (err) {
      const msg = (err as Error).message || 'bad request';
      const status = msg.includes('too large') ? 413 : msg.includes('not found') ? 404 : 400;
      return sendJson(res, status, { error: msg });
    }
  };

  return {
    orchestrator,
    serviceMap,
    glue,
    handler,
    shutdown: () => orchestrator.shutdown(),
  };
}

function toSnakeRunResult(v: ReturnType<OrchestratorAPI['getRunStatus']> & object) {
  return {
    run_id: v.runId,
    tenant_id: v.tenantId,
    runbook_id: v.runbookId,
    target_ci: v.targetCi,
    state: v.state,
    reason: v.reason,
    approved_by: v.approvedBy,
    completed_steps: v.completedSteps,
    rolled_back_steps: v.rolledBackSteps,
  };
}

function setSecurityHeaders(res: http.ServerResponse, corsOrigin: string) {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader('Cache-Control', 'no-store');
  if (corsOrigin) {
    res.setHeader('Access-Control-Allow-Origin', corsOrigin);
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization, X-API-Key, X-Tenant-ID');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  }
}

function sendJson(res: http.ServerResponse, status: number, body: unknown) {
  const payload = JSON.stringify(body);
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(payload);
}

function readJsonBody<T>(req: http.IncomingMessage): Promise<T> {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new Error('request body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      try {
        const raw = Buffer.concat(chunks).toString('utf8');
        resolve(JSON.parse(raw) as T);
      } catch {
        reject(new Error('invalid JSON payload'));
      }
    });
    req.on('error', reject);
  });
}

function parseAPIKeys(raw: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const pair of raw.split(',')) {
    const trimmed = pair.trim();
    if (!trimmed) continue;
    const idx = trimmed.indexOf(':');
    if (idx > 0) {
      out[trimmed.slice(0, idx).trim()] = trimmed.slice(idx + 1).trim();
    }
  }
  return out;
}

if (require.main === module) {
  const port = Number(process.env.PORT ?? 8081);
  const app = createITOMTSApp({ port });
  const srv = http.createServer(app.handler);
  srv.headersTimeout = 5000;
  srv.requestTimeout = 15000;

  srv.listen(port, () => {
    console.log(`ITOM TypeScript API listening on :${port}`);
  });

  const stop = () => {
    app.shutdown();
    srv.close(() => process.exit(0));
  };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
}
