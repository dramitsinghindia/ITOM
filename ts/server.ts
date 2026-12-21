// ts/server.ts - Enterprise HTTP server for the TypeScript ITOM modules:
// Orchestrator API, Service Map API, Glue, JWT/API-Key Auth, Prometheus /metrics,
// SSE /v1/stream, Change Freezes, Principals, and Tamper-Evident Audit Verify.

import * as http from 'http';
import * as crypto from 'crypto';
import { URL } from 'url';
import { OrchestratorAPI } from './orchestrator/orchestrator-api';
import { Principal, Runbook, RunRequest, Decision } from './orchestrator/orchestrator';
import { signRunbook, signRunbookEd25519 } from './orchestrator/runtime';
import { ServiceMapAPI } from './service-map/service-map-api';
import { CiEdge, CiSummary, Health, HealthUpdate, TopologyGraph } from './service-map/topology-utils';
import { PipelineOrchestratorGlue, CorrelatedGroup, RunbookMapping, CiMetadata } from './glue/pipeline-orchestrator-glue';
import { authenticateRequest, hasScope, isWeakSecret, JWKSStore } from './auth';
import { OTLPExporter } from './otlp';

const MAX_BODY_BYTES = 1 << 20; // 1 MiB

export interface ServerConfig {
  port?: number;
  signingSecret?: string;
  ed25519PublicKey?: string;
  ed25519PrivateKey?: string;
  jwtSecret?: string;
  jwksUrl?: string;
  jwksJson?: string;
  apiKeys?: Record<string, string>; // key -> tenantId
  requireAuth?: boolean;
  defaultTenant?: string;
  corsOrigin?: string;
  dataDir?: string;
  postgresDsn?: string;
  auditSinkUrl?: string;
  collectorUrl?: string;
  notificationWebhookUrl?: string;
  allowPrivateWebhooks?: boolean;
  pipelineUrl?: string;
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
  const ed25519PublicKey = cfg.ed25519PublicKey ?? process.env.RUNBOOK_ED25519_PUBLIC_KEY;
  const ed25519PrivateKey = cfg.ed25519PrivateKey ?? process.env.RUNBOOK_ED25519_PRIVATE_KEY;
  const jwtSecret = cfg.jwtSecret ?? process.env.JWT_SECRET;
  const jwtSecretsByKid = parseSecretsJson(process.env.JWT_SECRETS_JSON);
  const jwksUrl = cfg.jwksUrl ?? process.env.OIDC_JWKS_URL;
  const jwksJson = cfg.jwksJson ?? process.env.OIDC_JWKS_JSON;
  const jwks = jwksUrl || jwksJson ? new JWKSStore({ url: jwksUrl, staticJson: jwksJson }) : undefined;
  const defaultTenant = cfg.defaultTenant ?? process.env.TENANT_ID ?? 'default';
  const corsOrigin = cfg.corsOrigin ?? process.env.CORS_ORIGIN ?? '*';
  const apiKeys = cfg.apiKeys ?? parseAPIKeys(process.env.API_KEYS ?? '');
  const requireAuth = cfg.requireAuth ?? process.env.REQUIRE_AUTH === 'true';
  const allowDevSecret = process.env.ALLOW_DEV_SECRET === 'true';
  const metricsToken = (process.env.METRICS_TOKEN ?? '').trim();
  const twoPersonCriticalProd = process.env.TWO_PERSON_CRITICAL_PROD === 'true';
  const internalWebhookKey = process.env.INTERNAL_WEBHOOK_KEY ?? '';
  const dataDir = cfg.dataDir ?? process.env.DATA_DIR;
  const postgresDsn = cfg.postgresDsn ?? process.env.POSTGRES_DSN;

  if ((requireAuth || process.env.ITOM_ENV === 'production') && !allowDevSecret) {
    if (!ed25519PublicKey && isWeakSecret(signingSecret)) {
      throw new Error('Refusing to start: RUNBOOK_SIGNING_SECRET must be at least 16 chars and not a dev default when REQUIRE_AUTH=true');
    }
    if (jwtSecret && isWeakSecret(jwtSecret)) {
      throw new Error('Refusing to start: JWT_SECRET is weak or a dev default when REQUIRE_AUTH=true');
    }
  }

  const otlpEndpoint = process.env.OTEL_EXPORTER_OTLP_ENDPOINT ?? '';
  const tracer = otlpEndpoint ? new OTLPExporter(otlpEndpoint, 'itom-orchestrator') : undefined;

  const orchestrator = new OrchestratorAPI({
    asyncApprovals: true,
    useWallClock: true,
    signingSecret,
    ed25519PublicKey,
    dataDir,
    postgresDsn,
    auditSinkUrl: cfg.auditSinkUrl ?? process.env.AUDIT_SINK_URL,
    executorConfig: {
      collectorUrl: cfg.collectorUrl ?? process.env.COLLECTOR_URL,
      collectorApiKey: process.env.COLLECTOR_API_KEY,
      notificationWebhookUrl: cfg.notificationWebhookUrl ?? process.env.NOTIFICATION_WEBHOOK_URL,
      serviceNowUrl: process.env.SERVICENOW_URL,
      serviceNowAuth: process.env.SERVICENOW_AUTH,
      slackWebhookUrl: process.env.SLACK_WEBHOOK_URL,
      pagerDutyRoutingKey: process.env.PAGERDUTY_ROUTING_KEY,
      prometheusUrl: process.env.PROMETHEUS_URL,
      allowPrivateWebhooks: cfg.allowPrivateWebhooks ?? process.env.ALLOW_PRIVATE_WEBHOOKS === 'true',
    },
  });
  const serviceMap = new ServiceMapAPI();
  const restoredGraphs = orchestrator.getRestoredServiceGraphs();
  if (restoredGraphs.length > 0) {
    serviceMap.importGraphs(restoredGraphs);
  } else {
    serviceMap.getOrCreate('checkout');
    serviceMap.getOrCreate('payments', {
      serviceId: 'payments',
      nodes: [
        { id: 'svc-payments', name: 'Payments API', ciClass: 'service', environment: 'prod', health: 'healthy', openAlerts: 0 },
        { id: 'redis-session', name: 'Session Redis', ciClass: 'database', environment: 'prod', health: 'healthy', openAlerts: 0 },
        { id: 'host-pay1', name: 'pay1.host.internal', ciClass: 'host', environment: 'prod', health: 'healthy', openAlerts: 0 },
      ],
      edges: [
        { id: 'pe1', source: 'svc-payments', target: 'redis-session', relType: 'depends_on' },
        { id: 'pe2', source: 'redis-session', target: 'host-pay1', relType: 'runs_on' },
      ],
    });
  }
  orchestrator.attachServiceGraphsProvider(() => serviceMap.exportGraphs());
  serviceMap.onChange(() => orchestrator.saveStateSnapshot());

  const pipelineSyncUrl = cfg.pipelineUrl ?? process.env.PIPELINE_URL ?? '';
  const syncTopologyToPipeline = (tenantId: string) => {
    if (!pipelineSyncUrl) return;
    const edges: Record<string, string[]> = {};
    const cis: Array<{ node: string; ci_id: string }> = [];
    for (const g of serviceMap.exportGraphs()) {
      for (const n of g.nodes) {
        cis.push({ node: n.id, ci_id: n.id });
        if (!edges[n.id]) edges[n.id] = [];
      }
      for (const e of g.edges) {
        if (!edges[e.source]) edges[e.source] = [];
        if (!edges[e.source].includes(e.target)) edges[e.source].push(e.target);
      }
    }
    const headers: Record<string, string> = { 'Content-Type': 'application/json', 'X-Tenant-ID': tenantId };
    if (internalWebhookKey) headers['X-API-Key'] = internalWebhookKey;
    fetch(`${pipelineSyncUrl.replace(/\/$/, '')}/v1/topology`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ cis, edges, replace: false }),
    }).catch(() => {});
  };

  const glue = new PipelineOrchestratorGlue(orchestrator);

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
        twoPersonCritical: twoPersonCriticalProd,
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
        twoPersonCritical: twoPersonCriticalProd,
      },
      maxRunsPerCiPerHour: 2,
      steps: [
        {
          id: 'drain',
          action: 'service.drain',
          args: { target: '{{cluster}}' },
          timeoutMs: 120_000,
          rollback: { action: 'service.undrain', args: { target: '{{cluster}}' } },
        },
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
      steps: [{ id: 'flush', action: 'cache.flush', args: { cache: '{{cache}}' }, timeoutMs: 60_000 }],
    },
  ];

  for (const raw of seedRunbooks) {
    const existing = orchestrator.getRunbook(raw.id);
    const sig = ed25519PrivateKey
      ? signRunbookEd25519(raw, ed25519PrivateKey)
      : signRunbook(raw, signingSecret);
    const signed: Runbook = existing ?? { ...raw, signature: sig };
    if (!existing) {
      orchestrator.upsertRunbook(signed);
    }
    glue.registerRunbook(signed);
  }

  glue.registerCi('db-orders', { ciClass: 'database', environment: 'prod', defaultParams: { cluster: 'orders-db' } });
  glue.registerCi('ci-db', { ciClass: 'database', environment: 'prod', defaultParams: { cluster: 'ci-db' } });
  glue.registerCi('app-cart', { ciClass: 'service', environment: 'staging', defaultParams: { namespace: 'shop', deployment: 'cart' } });
  glue.addMapping({ ciClass: 'database', runbookId: 'rb2', environment: 'prod', minScore: 0.7, autoApprove: true });
  glue.addMapping({ ciClass: 'service', runbookId: 'rb1', environment: 'staging', minScore: 0.6, autoApprove: true });

  // SSE subscribers
  const sseSubscribers = new Set<{ tenantId: string; res: http.ServerResponse }>();
  const publishSSE = (tenantId: string, event: string, payload: unknown) => {
    const frame = `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;
    for (const sub of sseSubscribers) {
      if (sub.tenantId && sub.tenantId !== tenantId) continue;
      sub.res.write(frame);
    }
  };
  orchestrator.subscribe((tenantId, event, payload) => publishSSE(tenantId, event, payload));

  const httpRequests = new Map<string, number>();

  const handler: http.RequestListener = async (req, res) => {
    const start = Date.now();
    const traceId = extractTraceId(req);
    res.setHeader('X-Trace-ID', traceId);
    setSecurityHeaders(res, corsOrigin);
    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }

    const parsed = new URL(req.url ?? '/', 'http://localhost');
    const path = parsed.pathname;

    const finishLog = (status: number) => {
      const end = Date.now();
      const norm = normalizePath(path);
      const key = `${req.method ?? 'GET'}|${norm}|${status}`;
      httpRequests.set(key, (httpRequests.get(key) ?? 0) + 1);
      if (tracer && path !== '/v1/health' && path !== '/v1/ready' && path !== '/metrics') {
        tracer.emitSpan(traceId, `${req.method ?? 'GET'} ${norm}`, start, end, {
          'http.method': req.method ?? 'GET',
          'http.target': path,
          'http.status_code': String(status),
        });
      }
      if (path !== '/v1/health' && path !== '/v1/ready' && path !== '/metrics') {
        console.log(JSON.stringify({
          level: 'info',
          msg: 'http_request',
          method: req.method,
          path,
          status,
          duration_ms: end - start,
          trace_id: traceId,
        }));
      }
    };

    try {
      // Unauthenticated probes & Prometheus metrics
      if (req.method === 'GET' && path === '/v1/health') {
        finishLog(200);
        return sendJson(res, 200, { status: 'ok', time: Date.now() });
      }
      if (req.method === 'GET' && path === '/v1/ready') {
        finishLog(200);
        return sendJson(res, 200, { status: 'ready', time: Date.now() });
      }
      if (req.method === 'GET' && path === '/metrics') {
        if (metricsToken) {
          const authHdr = String(req.headers['authorization'] ?? '').trim();
          const supplied = authHdr.toLowerCase().startsWith('bearer ')
            ? authHdr.slice(7).trim()
            : String(req.headers['x-metrics-token'] ?? '').trim();
          if (supplied !== metricsToken) {
            finishLog(401);
            return sendJson(res, 401, { error: 'unauthorized metrics scrape' });
          }
        }
        const runs = orchestrator.listRuns();
        const pending = runs.filter((r) => r.state === 'pending_approval').length;
        const chain = orchestrator.verifyAuditChain();
        const lines = [
          '# HELP itom_runs_total Total orchestrator runs.',
          '# TYPE itom_runs_total gauge',
          `itom_runs_total ${runs.length}`,
          '# HELP itom_runs_pending_approval Current runs awaiting approval.',
          '# TYPE itom_runs_pending_approval gauge',
          `itom_runs_pending_approval ${pending}`,
          '# HELP itom_audit_entries_total Total tamper-evident audit entries.',
          '# TYPE itom_audit_entries_total counter',
          `itom_audit_entries_total ${chain.checked}`,
          '# HELP itom_audit_chain_valid Audit chain integrity (1=valid, 0=broken).',
          '# TYPE itom_audit_chain_valid gauge',
          `itom_audit_chain_valid ${chain.valid ? 1 : 0}`,
        ];
        for (const [k, count] of httpRequests.entries()) {
          const [m, p, st] = k.split('|');
          lines.push(`itom_orchestrator_http_requests_total{method="${m}",path="${p}",status="${st}"} ${count}`);
        }
        if (httpRequests.size > 0) {
          lines.splice(
            lines.length - httpRequests.size,
            0,
            '# HELP itom_orchestrator_http_requests_total Total orchestrator HTTP requests.',
            '# TYPE itom_orchestrator_http_requests_total counter',
          );
        }
        res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4; charset=utf-8' });
        res.end(lines.join('\n') + '\n');
        return;
      }

      const authCtx = await authenticateRequest(req, {
        jwtSecret,
        jwtSecretsByKid,
        jwks,
        apiKeys,
        requireAuth,
        internalWebhookKey,
        defaultTenant,
      });
      if (!authCtx) {
        finishLog(401);
        return sendJson(res, 401, { error: 'unauthorized' });
      }
      const { tenantId } = authCtx;

      // SSE Stream
      if (req.method === 'GET' && path === '/v1/stream') {
        res.writeHead(200, {
          'Content-Type': 'text/event-stream',
          'Cache-Control': 'no-cache',
          Connection: 'keep-alive',
        });
        res.write(`event: connected\ndata: ${JSON.stringify({ tenant_id: tenantId })}\n\n`);
        const sub = { tenantId, res };
        sseSubscribers.add(sub);
        const timer = setInterval(() => res.write(': keepalive\n\n'), 15_000);
        req.on('close', () => {
          clearInterval(timer);
          sseSubscribers.delete(sub);
        });
        return;
      }

      if (req.method === 'GET' && path === '/v1/metrics') {
        const runs = orchestrator.listRuns(tenantId);
        const chain = orchestrator.verifyAuditChain();
        finishLog(200);
        return sendJson(res, 200, {
          runs: runs.length,
          pending_approval: runs.filter((r) => r.state === 'pending_approval').length,
          audit_entries: orchestrator.getAudit(undefined, tenantId).length,
          audit_chain_valid: chain.valid,
        });
      }

      // Runbooks
      if (req.method === 'GET' && path === '/v1/runbooks') {
        finishLog(200);
        return sendJson(res, 200, orchestrator.listRunbooks());
      }
      if (req.method === 'POST' && path === '/v1/runbooks') {
        if (!hasScope(authCtx, 'runbooks:write')) {
          finishLog(403);
          return sendJson(res, 403, { error: 'forbidden: runbooks:write scope required' });
        }
        const body = await readJsonBody<Runbook>(req);
        if (!body.signature) {
          body.signature = ed25519PrivateKey
            ? signRunbookEd25519(body, ed25519PrivateKey)
            : signRunbook(body, signingSecret);
        }
        const saved = orchestrator.upsertRunbook(body);
        glue.registerRunbook(saved);
        finishLog(200);
        return sendJson(res, 200, saved);
      }
      if (req.method === 'GET' && path.startsWith('/v1/runbooks/')) {
        const id = decodeURIComponent(path.slice('/v1/runbooks/'.length));
        const rb = orchestrator.getRunbook(id);
        if (!rb) {
          finishLog(404);
          return sendJson(res, 404, { error: 'runbook not found' });
        }
        finishLog(200);
        return sendJson(res, 200, rb);
      }

      // Runs
      if (req.method === 'GET' && path === '/v1/runs') {
        const qTenant = parsed.searchParams.get('tenant_id');
        if (qTenant && qTenant !== tenantId) {
          finishLog(403);
          return sendJson(res, 403, { error: 'forbidden: tenant mismatch' });
        }
        finishLog(200);
        return sendJson(res, 200, orchestrator.listRuns(tenantId).map(toSnakeRunResult));
      }
      if (req.method === 'POST' && path === '/v1/runs') {
        const body = await readJsonBody<RunRequest>(req);
        // When authenticated via JWT, derive triggeredBy strictly from verified token claims
        const triggeredBy = authCtx.viaJwt && authCtx.principal ? authCtx.principal : body.triggeredBy;
        if (authCtx.viaJwt && authCtx.principal) {
          orchestrator.registerPrincipal(authCtx.principal);
        }
        const effectiveReq: RunRequest = {
          ...body,
          tenantId,
          triggeredBy,
          runId: body.runId || `run-${crypto.randomUUID()}`,
        };
        const view = await orchestrator.startRun(effectiveReq);
        const code = view.state === 'pending_approval' ? 202 : 200;
        finishLog(code);
        return sendJson(res, code, toSnakeRunResult(view));
      }
      if (req.method === 'POST' && path.startsWith('/v1/runs/') && path.endsWith('/approve')) {
        const runId = decodeURIComponent(path.slice('/v1/runs/'.length, -'/approve'.length));
        const body = await readJsonBody<{ approver_id?: string; approverId?: string; approve: boolean; comment?: string }>(req);
        let approverId = body.approverId ?? body.approver_id ?? '';
        if (authCtx.viaJwt && authCtx.principal) {
          orchestrator.registerPrincipal(authCtx.principal);
          approverId = authCtx.principal.id;
        }
        if (!approverId) {
          finishLog(400);
          return sendJson(res, 400, { error: 'approver_id is required' });
        }
        const decision: Decision = {
          approverId,
          approve: Boolean(body.approve),
          comment: body.comment,
        };
        const ok = await orchestrator.decide(runId, decision, tenantId);
        if (!ok) {
          finishLog(404);
          return sendJson(res, 404, { error: 'run not found' });
        }
        finishLog(200);
        return sendJson(res, 200, { accepted: true });
      }
      if (req.method === 'GET' && path.startsWith('/v1/runs/')) {
        const runId = decodeURIComponent(path.slice('/v1/runs/'.length));
        const view = orchestrator.getRunStatus(runId, tenantId);
        if (!view) {
          finishLog(404);
          return sendJson(res, 404, { error: 'run not found' });
        }
        finishLog(200);
        return sendJson(res, 200, toSnakeRunResult(view));
      }

      // Audit + Integrity Verification
      if (req.method === 'GET' && path === '/v1/audit/verify') {
        if (!hasScope(authCtx, 'audit:read')) {
          finishLog(403);
          return sendJson(res, 403, { error: 'forbidden: audit:read scope required' });
        }
        const report = orchestrator.verifyAuditChain();
        finishLog(200);
        return sendJson(res, 200, report);
      }
      if (req.method === 'GET' && path === '/v1/audit') {
        if (!hasScope(authCtx, 'audit:read')) {
          finishLog(403);
          return sendJson(res, 403, { error: 'forbidden: audit:read scope required' });
        }
        const qTenant = parsed.searchParams.get('tenant_id');
        if (qTenant && qTenant !== tenantId) {
          finishLog(403);
          return sendJson(res, 403, { error: 'forbidden: tenant mismatch' });
        }
        const runId = parsed.searchParams.get('run_id') ?? undefined;
        const limitRaw = parsed.searchParams.get('limit');
        const limit = limitRaw ? Number(limitRaw) : undefined;
        const entries = orchestrator.getAudit(runId, tenantId, limit);
        finishLog(200);
        return sendJson(
          res,
          200,
          entries.map((e) => ({
            at: e.at,
            tenant_id: e.tenantId,
            run_id: e.runId,
            actor: e.actor,
            event: e.event,
            detail: e.detail,
            prev_hash: e.prevHash,
            hash: e.hash,
          })),
        );
      }

      // Change Freezes & Principals Governance APIs
      if (path === '/v1/change-freezes') {
        if (req.method === 'GET') {
          finishLog(200);
          return sendJson(res, 200, { tenant_id: tenantId, frozen_cis: orchestrator.listChangeFreezes(tenantId) });
        }
        if (req.method === 'POST') {
          if (!hasScope(authCtx, 'freeze:write')) {
            finishLog(403);
            return sendJson(res, 403, { error: 'forbidden: freeze:write scope required' });
          }
          const body = await readJsonBody<{ ci_id: string; frozen: boolean }>(req);
          if (!body.ci_id) return sendJson(res, 400, { error: 'ci_id is required' });
          orchestrator.setChangeFreeze(tenantId, body.ci_id, Boolean(body.frozen));
          finishLog(200);
          return sendJson(res, 200, { ci_id: body.ci_id, frozen: Boolean(body.frozen) });
        }
      }
      if (path === '/v1/principals') {
        if (req.method === 'GET') {
          finishLog(200);
          return sendJson(res, 200, orchestrator.listPrincipals(tenantId));
        }
        if (req.method === 'POST') {
          if (!hasScope(authCtx, 'audit:admin')) {
            finishLog(403);
            return sendJson(res, 403, { error: 'forbidden: admin role required to register principals' });
          }
          const body = await readJsonBody<{ id: string; roles: string[] }>(req);
          if (!body.id || !Array.isArray(body.roles)) {
            return sendJson(res, 400, { error: 'id and roles array are required' });
          }
          const principal: Principal = { id: body.id, tenantId, roles: body.roles };
          orchestrator.registerPrincipal(principal);
          finishLog(201);
          return sendJson(res, 201, principal);
        }
      }

      // Service Map
      const servicePrefix = path.startsWith('/v1/services')
        ? '/v1/services'
        : path.startsWith('/api/services')
          ? '/api/services'
          : null;

      if (servicePrefix) {
        if (req.method === 'GET' && path === servicePrefix) {
          finishLog(200);
          return sendJson(res, 200, { services: serviceMap.listServices() });
        }
        const rest = path.slice(servicePrefix.length + 1);
        if (req.method === 'GET' && rest.endsWith('/blast-radius')) {
          const serviceId = decodeURIComponent(rest.slice(0, -'/blast-radius'.length));
          const ciId = parsed.searchParams.get('ci_id');
          if (!ciId) return sendJson(res, 400, { error: 'ci_id query parameter is required' });
          const blast = serviceMap.getBlastRadius(serviceId, ciId);
          if (!blast) return sendJson(res, 404, { error: 'service not found' });
          finishLog(200);
          return sendJson(res, 200, { blast_radius: blast, blastRadius: blast });
        }
        if (req.method === 'POST' && rest.endsWith('/health')) {
          const serviceId = decodeURIComponent(rest.slice(0, -'/health'.length));
          const update = await readJsonBody<HealthUpdate>(req);
          const view = serviceMap.applyHealthUpdate(serviceId, update);
          if (!view) return sendJson(res, 404, { error: 'service not found' });
          publishSSE(tenantId, 'service-map.updated', view);
          finishLog(200);
          return sendJson(res, 200, view);
        }
        if (req.method === 'GET' && rest && !rest.includes('/')) {
          const serviceId = decodeURIComponent(rest);
          const view = serviceMap.getView(serviceId);
          if (!view) return sendJson(res, 404, { error: 'service not found' });
          finishLog(200);
          return sendJson(res, 200, view);
        }
        if (req.method === 'PUT' && rest && !rest.includes('/')) {
          const serviceId = decodeURIComponent(rest);
          const body = await readJsonBody<{ nodes?: CiSummary[]; edges?: CiEdge[] }>(req);
          const graph: TopologyGraph = {
            serviceId,
            nodes: Array.isArray(body.nodes) ? body.nodes : [],
            edges: Array.isArray(body.edges) ? body.edges : [],
          };
          const view = serviceMap.putGraph(serviceId, graph);
          syncTopologyToPipeline(tenantId);
          publishSSE(tenantId, 'service-map.updated', view);
          finishLog(200);
          return sendJson(res, 200, view);
        }
        if (req.method === 'POST' && rest.endsWith('/nodes')) {
          const serviceId = decodeURIComponent(rest.slice(0, -'/nodes'.length));
          const body = await readJsonBody<Partial<CiSummary>>(req);
          if (!body.id) return sendJson(res, 400, { error: 'node id is required' });
          const node: CiSummary = {
            id: body.id,
            name: body.name ?? body.id,
            ciClass: body.ciClass ?? 'service',
            environment: body.environment ?? 'prod',
            health: body.health ?? 'healthy',
            openAlerts: body.openAlerts ?? 0,
            rootCause: body.rootCause,
          };
          const view = serviceMap.upsertNode(serviceId, node);
          syncTopologyToPipeline(tenantId);
          publishSSE(tenantId, 'service-map.updated', view);
          finishLog(200);
          return sendJson(res, 200, view);
        }
        if (req.method === 'DELETE' && rest.includes('/nodes/')) {
          const [svcPart, ciPart] = rest.split('/nodes/');
          const view = serviceMap.removeNode(decodeURIComponent(svcPart), decodeURIComponent(ciPart));
          if (!view) return sendJson(res, 404, { error: 'node or service not found' });
          syncTopologyToPipeline(tenantId);
          publishSSE(tenantId, 'service-map.updated', view);
          finishLog(200);
          return sendJson(res, 200, view);
        }
        if (req.method === 'POST' && rest.endsWith('/edges')) {
          const serviceId = decodeURIComponent(rest.slice(0, -'/edges'.length));
          const body = await readJsonBody<Partial<CiEdge>>(req);
          if (!body.source || !body.target) return sendJson(res, 400, { error: 'source and target are required' });
          const edge: CiEdge = {
            id: body.id ?? `e-${crypto.randomBytes(4).toString('hex')}`,
            source: body.source,
            target: body.target,
            relType: body.relType ?? 'depends_on',
          };
          const view = serviceMap.addEdge(serviceId, edge);
          syncTopologyToPipeline(tenantId);
          publishSSE(tenantId, 'service-map.updated', view);
          finishLog(200);
          return sendJson(res, 200, view);
        }
        if (req.method === 'DELETE' && rest.includes('/edges/')) {
          const [svcPart, edgePart] = rest.split('/edges/');
          const view = serviceMap.removeEdge(decodeURIComponent(svcPart), decodeURIComponent(edgePart));
          if (!view) return sendJson(res, 404, { error: 'edge or service not found' });
          syncTopologyToPipeline(tenantId);
          publishSSE(tenantId, 'service-map.updated', view);
          finishLog(200);
          return sendJson(res, 200, view);
        }
      }

      // Glue Mappings & Correlation Handler
      if (path === '/v1/glue/mappings') {
        if (req.method === 'GET') {
          finishLog(200);
          return sendJson(res, 200, glue.listMappings());
        }
        if (req.method === 'POST') {
          const m = await readJsonBody<RunbookMapping>(req);
          if (!m.runbookId) return sendJson(res, 400, { error: 'runbookId is required' });
          glue.addMapping(m);
          finishLog(201);
          return sendJson(res, 201, m);
        }
      }
      if (req.method === 'POST' && path === '/v1/glue/cis') {
        const body = await readJsonBody<{ ci_id: string } & CiMetadata>(req);
        if (!body.ci_id || !body.ciClass) {
          return sendJson(res, 400, { error: 'ci_id and ciClass are required' });
        }
        glue.registerCi(body.ci_id, {
          ciClass: body.ciClass,
          environment: body.environment ?? 'prod',
          defaultParams: body.defaultParams,
        });
        finishLog(201);
        return sendJson(res, 201, body);
      }
      if (req.method === 'POST' && path === '/v1/glue/process-group') {
        const group = await readJsonBody<CorrelatedGroup>(req);
        if (group.tenant_id && group.tenant_id !== tenantId) {
          finishLog(403);
          return sendJson(res, 403, { error: 'forbidden: tenant mismatch' });
        }
        group.tenant_id = tenantId;
        if (group.root_cause) {
          // Aggregate alert counts & worst severity per alerting CI in the group
          const byCi = new Map<string, { count: number; health: Health }>();
          const sevToHealth = (sev: string): Health => {
            if (sev === 'critical') return 'critical';
            if (sev === 'major') return 'major';
            if (sev === 'minor' || sev === 'warning') return 'warning';
            return 'healthy';
          };
          const rank: Record<Health, number> = { critical: 4, major: 3, warning: 2, maintenance: 1, healthy: 0, unknown: 0 };
          for (const a of Object.values(group.alerts ?? {})) {
            if (!a || !a.ci_id || a.state === 'resolved') continue;
            const h = sevToHealth(String(a.severity ?? ''));
            const prev = byCi.get(a.ci_id);
            if (!prev) byCi.set(a.ci_id, { count: 1, health: h });
            else {
              prev.count += 1;
              if (rank[h] > rank[prev.health]) prev.health = h;
            }
          }

          let matchedAnyService = false;
          for (const svcId of serviceMap.listServices()) {
            if (!serviceMap.hasNode(svcId, group.root_cause.ci_id)) continue;
            matchedAnyService = true;
            serviceMap.clearRootCauses(svcId);
            serviceMap.setRootCause(svcId, group.root_cause.ci_id, group.group_id, group.root_cause.score);
            for (const [ciId, stats] of byCi.entries()) {
              if (!serviceMap.hasNode(svcId, ciId)) continue;
              serviceMap.applyHealthUpdate(svcId, {
                ciId,
                health: stats.health,
                openAlerts: stats.count,
                rootCause: ciId === group.root_cause.ci_id ? { groupId: group.group_id, score: group.root_cause.score } : null,
              });
            }
            if (!byCi.has(group.root_cause.ci_id)) {
              serviceMap.applyHealthUpdate(svcId, {
                ciId: group.root_cause.ci_id,
                health: group.root_cause.score >= 0.7 ? 'critical' : 'major',
                openAlerts: Object.keys(group.alerts ?? {}).length || 1,
                rootCause: { groupId: group.group_id, score: group.root_cause.score },
              });
            }
            const updatedView = serviceMap.getView(svcId);
            if (updatedView) publishSSE(tenantId, 'service-map.updated', updatedView);
          }

          // Auto-discover unknown CIs into a 'discovered' dynamic service map
          if (!matchedAnyService) {
            const rcStats = byCi.get(group.root_cause.ci_id);
            serviceMap.upsertNode('discovered', {
              id: group.root_cause.ci_id,
              name: group.root_cause.ci_id,
              ciClass: 'service',
              environment: 'prod',
              health: rcStats?.health ?? 'critical',
              openAlerts: rcStats?.count ?? 1,
              rootCause: { groupId: group.group_id, score: group.root_cause.score },
            });
            for (const [ciId, stats] of byCi.entries()) {
              if (ciId === group.root_cause.ci_id) continue;
              serviceMap.addEdge('discovered', {
                id: `auto-${ciId}-${group.root_cause.ci_id}`,
                source: ciId,
                target: group.root_cause.ci_id,
                relType: 'depends_on',
              });
              serviceMap.applyHealthUpdate('discovered', {
                ciId,
                health: stats.health,
                openAlerts: stats.count,
              });
            }
            const discView = serviceMap.getView('discovered');
            if (discView) publishSSE(tenantId, 'service-map.updated', discView);
          }
        }
        const runIds = await glue.processGroup(group);
        finishLog(200);
        return sendJson(res, 200, { submitted_runs: runIds });
      }

      finishLog(404);
      return sendJson(res, 404, { error: 'not found' });
    } catch (err) {
      const msg = (err as Error).message || 'bad request';
      const status = msg.includes('too large') ? 413 : msg.includes('not found') ? 404 : 400;
      finishLog(status);
      return sendJson(res, status, { error: msg });
    }
  };

  return {
    orchestrator,
    serviceMap,
    glue,
    handler,
    shutdown: () => {
      for (const sub of sseSubscribers) {
        sub.res.end();
      }
      sseSubscribers.clear();
      orchestrator.shutdown();
    },
  };
}

function toSnakeRunResult(v: NonNullable<ReturnType<OrchestratorAPI['getRunStatus']>>) {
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

function extractTraceId(req: http.IncomingMessage): string {
  const tp = String(req.headers['traceparent'] ?? '').trim();
  if (tp) {
    const parts = tp.split('-');
    if (parts.length >= 2 && parts[1].length === 32) return parts[1];
  }
  const x = String(req.headers['x-trace-id'] ?? '').trim();
  if (x) return x;
  return crypto.randomBytes(16).toString('hex');
}

function normalizePath(p: string): string {
  if (p.startsWith('/v1/runs/') && p.endsWith('/approve')) return '/v1/runs/:id/approve';
  if (p.startsWith('/v1/runs/')) return '/v1/runs/:id';
  if (p.startsWith('/v1/runbooks/')) return '/v1/runbooks/:id';
  if (p.startsWith('/v1/services/') && p.endsWith('/blast-radius')) return '/v1/services/:id/blast-radius';
  if (p.startsWith('/v1/services/') && p.endsWith('/health')) return '/v1/services/:id/health';
  if (p.startsWith('/v1/services/')) return '/v1/services/:id';
  return p;
}

function setSecurityHeaders(res: http.ServerResponse, corsOrigin: string) {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader('Cache-Control', 'no-store');
  if (corsOrigin) {
    res.setHeader('Access-Control-Allow-Origin', corsOrigin);
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization, X-API-Key, X-Tenant-ID, traceparent, X-Trace-ID');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS');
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

function parseSecretsJson(raw: string | undefined): Record<string, string> | undefined {
  const s = (raw ?? '').trim();
  if (!s) return undefined;
  try {
    const parsed = JSON.parse(s) as Record<string, unknown>;
    const out: Record<string, string> = {};
    for (const [k, v] of Object.entries(parsed)) {
      if (typeof v === 'string' && v.trim()) out[k] = v.trim();
    }
    return Object.keys(out).length > 0 ? out : undefined;
  } catch {
    return undefined;
  }
}

if (require.main === module) {
  const port = Number(process.env.PORT ?? 8081);
  const app = createITOMTSApp({ port });
  app.orchestrator
    .init()
    .then(() => {
      const pgGraphs = app.orchestrator.getRestoredServiceGraphs();
      if (pgGraphs.length > 0) {
        app.serviceMap.importGraphs(pgGraphs);
      }
      const srv = http.createServer(app.handler);
      srv.headersTimeout = 5000;
      srv.requestTimeout = 15000;

      srv.listen(port, () => {
        console.log(JSON.stringify({ level: 'info', msg: 'ITOM TypeScript API listening', port }));
      });

      const stop = () => {
        app.shutdown();
        srv.close(() => process.exit(0));
      };
      process.on('SIGINT', stop);
      process.on('SIGTERM', stop);
    })
    .catch((err) => {
      console.error('Orchestrator initialization failed:', err);
      process.exit(1);
    });
}
