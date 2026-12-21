// ts/server.test.ts - HTTP integration tests for the TypeScript API server,
// including JWT derived principals, change freezes, audit chain verification,
// Prometheus /metrics, and glue remediation.

import * as crypto from 'crypto';
import * as http from 'http';
import { createITOMTSApp } from './server';

function check(cond: boolean, msg: string) {
  if (!cond) throw new Error('FAIL: ' + msg);
}

function signTestJWT(claims: Record<string, unknown>, secret: string): string {
  const hdr = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');
  const pay = Buffer.from(JSON.stringify(claims)).toString('base64url');
  const sig = crypto.createHmac('sha256', secret).update(`${hdr}.${pay}`).digest('base64url');
  return `${hdr}.${pay}.${sig}`;
}

async function reqJson(
  baseUrl: string,
  method: string,
  path: string,
  headers: Record<string, string> = {},
  body?: unknown,
): Promise<{ status: number; data: any; headers: Record<string, string> }> {
  const res = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { 'Content-Type': 'application/json', ...headers },
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  let data: unknown;
  try {
    data = JSON.parse(text);
  } catch {
    data = text;
  }
  return { status: res.status, data, headers: Object.fromEntries(res.headers.entries()) };
}

async function main() {
  const jwtSecret = 'test-jwt-secret-strong-32-bytes!';
  const app = createITOMTSApp({
    apiKeys: { 'key-t1': 't1', 'key-t2': 't2' },
    jwtSecret,
    requireAuth: true,
    signingSecret: 'test-runbook-signing-key-32-bytes!',
  });
  const srv = http.createServer(app.handler);
  await new Promise<void>((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const addr = srv.address() as { port: number };
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  try {
    // 1. Health & Prometheus /metrics
    const health = await reqJson(baseUrl, 'GET', '/v1/health');
    check(health.status === 200 && health.data.status === 'ok', 'health ok');
    check(health.headers['x-content-type-options'] === 'nosniff', 'security header present');
    check(Boolean(health.headers['x-trace-id']), 'trace id header present');

    // 2. Unauthenticated fails closed
    const unauth = await reqJson(baseUrl, 'GET', '/v1/runbooks');
    check(unauth.status === 401, 'unauthenticated returns 401');

    // 3. JWT authentication derives principal roles from token (ignores spoofed body roles)
    const jwtNoExec = signTestJWT({ sub: 'bob', tenant_id: 't1', roles: ['viewer'], exp: Math.floor(Date.now() / 1000) + 3600 }, jwtSecret);
    const spoofAttempt = await reqJson(
      baseUrl,
      'POST',
      '/v1/runs',
      { Authorization: `Bearer ${jwtNoExec}` },
      {
        runId: 'spoof-1',
        runbook: { id: 'rb1' },
        targetCi: { id: 'ci-cart', environment: 'staging' },
        params: { namespace: 'shop', deployment: 'cart' },
        triggeredBy: { id: 'alice', tenantId: 't1', roles: ['runbook:execute'] },
      },
    );
    check(spoofAttempt.status === 200 && spoofAttempt.data.state === 'rejected', 'JWT roles override spoofed body roles');

    // 4. Submit runbook needing prod approval -> approve -> succeeded
    const submit = await reqJson(
      baseUrl,
      'POST',
      '/v1/runs',
      { Authorization: 'Bearer key-t1' },
      {
        runId: 'e2e-run-1',
        runbook: { id: 'rb1' },
        targetCi: { id: 'ci-cart', environment: 'prod' },
        params: { namespace: 'shop', deployment: 'cart' },
        triggeredBy: { id: 'alice', tenantId: 't1', roles: ['runbook:execute'] },
      },
    );
    check(submit.status === 202 && submit.data.state === 'pending_approval', `expected 202 pending_approval, got ${submit.status}`);

    const crossApprove = await reqJson(
      baseUrl,
      'POST',
      '/v1/runs/e2e-run-1/approve',
      { 'X-API-Key': 'key-t2' },
      { approver_id: 'mallory', approve: true },
    );
    check(crossApprove.status === 404, 'cross-tenant approval blocked');

    const approve = await reqJson(
      baseUrl,
      'POST',
      '/v1/runs/e2e-run-1/approve',
      { 'X-API-Key': 'key-t1' },
      { approver_id: 'lead', approve: true, comment: 'LGTM' },
    );
    check(approve.status === 200 && approve.data.accepted === true, 'approval accepted');

    let runState = '';
    for (let i = 0; i < 20; i++) {
      const status = await reqJson(baseUrl, 'GET', '/v1/runs/e2e-run-1', { 'X-API-Key': 'key-t1' });
      runState = status.data.state;
      if (runState === 'succeeded') break;
      await new Promise((r) => setTimeout(r, 20));
    }
    check(runState === 'succeeded', `expected run to succeed after approval, got ${runState}`);

    // 5. Audit trail & cryptographic chain verify
    const audit = await reqJson(baseUrl, 'GET', '/v1/audit?run_id=e2e-run-1', { 'X-API-Key': 'key-t1' });
    check(audit.status === 200 && audit.data.length >= 4 && Boolean(audit.data[0].hash), 'chained audit entries recorded');
    const verify = await reqJson(baseUrl, 'GET', '/v1/audit/verify', { 'X-API-Key': 'key-t1' });
    check(verify.status === 200 && verify.data.valid === true, 'audit chain verified');

    // 6. Change freeze governance blocks execution
    await reqJson(baseUrl, 'POST', '/v1/change-freezes', { 'X-API-Key': 'key-t1' }, { ci_id: 'ci-frozen', frozen: true });
    const frozenRun = await reqJson(
      baseUrl,
      'POST',
      '/v1/runs',
      { 'X-API-Key': 'key-t1' },
      {
        runId: 'frozen-run-1',
        runbook: { id: 'rb3' },
        targetCi: { id: 'ci-frozen', environment: 'staging' },
        params: { cache: 'main' },
        triggeredBy: { id: 'alice', tenantId: 't1', roles: ['runbook:execute'] },
      },
    );
    check(frozenRun.data.state === 'rejected', 'change freeze blocks run');

    // 7. Service Map + Blast Radius + Prometheus metrics
    const sm = await reqJson(baseUrl, 'GET', '/v1/services/checkout', { 'X-API-Key': 'key-t1' });
    check(sm.status === 200 && sm.data.nodes.length === 6, 'service map view returned');
    const br = await reqJson(baseUrl, 'GET', '/v1/services/checkout/blast-radius?ci_id=db-orders', { 'X-API-Key': 'key-t1' });
    check(br.status === 200 && br.data.blast_radius.includes('svc-checkout'), 'blast radius includes svc-checkout');
    const prom = await reqJson(baseUrl, 'GET', '/metrics');
    check(prom.status === 200 && String(prom.data).includes('itom_audit_chain_valid 1'), 'prometheus metrics ok');

    // 8. Dynamic Service Map CRUD (PUT graph, POST node, POST edge, DELETE) + Glue auto-discovery
    const billingPut = await reqJson(
      baseUrl,
      'PUT',
      '/v1/services/billing',
      { 'X-API-Key': 'key-t1' },
      {
        nodes: [{ id: 'svc-billing', name: 'Billing API', ciClass: 'service', health: 'healthy', openAlerts: 0 }],
        edges: [],
      },
    );
    check(billingPut.status === 200 && billingPut.data.nodes.length === 1, 'created billing map via PUT');
    await reqJson(
      baseUrl,
      'POST',
      '/v1/services/billing/nodes',
      { 'X-API-Key': 'key-t1' },
      { id: 'db-billing', name: 'Billing DB', ciClass: 'database' },
    );
    const edgeAdd = await reqJson(
      baseUrl,
      'POST',
      '/v1/services/billing/edges',
      { 'X-API-Key': 'key-t1' },
      { id: 'be1', source: 'svc-billing', target: 'db-billing', relType: 'depends_on' },
    );
    check(edgeAdd.status === 200 && edgeAdd.data.edges.length === 1, 'added edge to billing map');
    const brBilling = await reqJson(baseUrl, 'GET', '/v1/services/billing/blast-radius?ci_id=db-billing', { 'X-API-Key': 'key-t1' });
    check(brBilling.data.blast_radius.includes('svc-billing'), 'dynamic billing blast radius works');

    // Auto-discovery on glue process-group for unknown CIs
    await reqJson(
      baseUrl,
      'POST',
      '/v1/glue/process-group',
      { 'X-API-Key': 'key-t1' },
      {
        group_id: 'g-disc-1',
        tenant_id: 't1',
        status: 'open',
        opened_at: new Date().toISOString(),
        last_activity_at: new Date().toISOString(),
        root_cause: { ci_id: 'unknown-queue', score: 0.88, features: {} },
        alerts: {
          fp1: { ci_id: 'unknown-worker', severity: 'major', state: 'open' },
          fp2: { ci_id: 'unknown-queue', severity: 'critical', state: 'open' },
        },
      },
    );
    const discView = await reqJson(baseUrl, 'GET', '/v1/services/discovered', { 'X-API-Key': 'key-t1' });
    check(discView.status === 200 && discView.data.nodes.length === 2, 'auto-discovered unknown CIs into discovered map');

    // 9. Glue process-group endpoint
    const glueRes = await reqJson(
      baseUrl,
      'POST',
      '/v1/glue/process-group',
      { 'X-API-Key': 'key-t1' },
      {
        group_id: 'g-srv-1',
        tenant_id: 't1',
        status: 'open',
        opened_at: new Date().toISOString(),
        last_activity_at: new Date().toISOString(),
        root_cause: { ci_id: 'db-orders', score: 0.91, features: {} },
        alerts: {},
      },
    );
    check(glueRes.status === 200 && glueRes.data.submitted_runs.length === 1, 'glue triggered remediation run');

    console.log('all ts server integration checks passed');
  } finally {
    app.shutdown();
    await new Promise<void>((resolve) => srv.close(() => resolve()));
  }
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
